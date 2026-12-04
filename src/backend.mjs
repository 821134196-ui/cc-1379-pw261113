// In-memory stand-in for a zone group and its backends.
//
// Group semantics (deliberate, and the reason switching is legal at all):
//   * A zone group holds the upload's bytes. Any backend in the group may
//     accept a chunk write, and the write is visible group-wide.
//   * An "ack" is per-backend: it is the backend that answered. A slow backend
//     holds the request (and the window) but the bytes may already exist.
//   * "complete" and "submit" are recorded per backend as well, since the
//     business submission is addressed to one replica.
//
// This is why a chunk confirmed via backend A lets the session continue on
// backend B without re-uploading — and why switching to another *group* is a
// hard error, not a scheduling choice.

export const now = () => Date.now;

export class ZoneGroup {
  constructor(name) {
    this.name = name;
    this.files = new Map(); // uploadId -> { chunks: Map<index, record>, completion, submissions: [] }
  }

  file(uploadId) {
    let f = this.files.get(uploadId);
    if (!f) {
      f = { chunks: new Map(), completion: null, submissions: [] };
      this.files.set(uploadId, f);
    }
    return f;
  }

  // Full expected-content digest of a group file, computed from stored bytes
  // in ordinal order. The runner compares this with the source digest.
  digest(uploadId) {
    const f = this.files.get(uploadId);
    if (!f) return null;
    const bodies = orderedBodies(f.chunks);
    if (!bodies) return null;
    // Empty file is still a valid digest; distinguish "no file" (null).
    return digestOf(bodies);
  }

  storedSignatures(uploadId) {
    const f = this.files.get(uploadId);
    if (!f) return new Map();
    return new Map([...f.chunks.entries()].map(([i, r]) => [i, r.signature]));
  }
}

export function orderedBodies(chunks) {
  const out = [];
  const n = chunks.size;
  for (let i = 0; i < n; i++) {
    const r = chunks.get(i);
    if (!r) return null;
    out.push(r.body);
  }
  return out;
}

export function digestOf(bodies) {
  let h = 0x811c9dc5;
  for (const b of bodies) {
    for (let i = 0; i < b.length; i++) {
      h ^= b[i];
      h = Math.imul(h, 0x1000193) >>> 0;
    }
  }
  return (h >>> 0).toString(16).padStart(8, '0');
}

export const RETRYABLE = new Set(['throttled', 'transient', 'revoked', 'ambiguous', 'timeout']);
export const AMBIGUOUS = new Set(['revoked', 'ambiguous', 'timeout']);

export class Backend {
  /**
   * @param {object} o
   * @param {ZoneGroup} o.group
   * @param {string} o.name
   * @param {{now():number, sleep(ms):Promise, random?():number}} o.clock
   * @param {number} o.baseLatencyMs
   * @param {number} o.jitterMs
   * @param {(req) => object|null} [o.faultPolicy]
   */
  constructor({ group, name, clock, baseLatencyMs = 10, jitterMs = 0, faultPolicy = null, submitLatencyMs = null }) {
    this.group = group;
    this.name = name;
    this.clock = clock;
    this.baseLatencyMs = baseLatencyMs;
    this.jitterMs = jitterMs;
    this.faultPolicy = faultPolicy;
    // A slow replica stays slow for the business submit too; that is the
    // point of pinning one replica after `submit` starts.
    this.submitLatencyMs = submitLatencyMs ?? baseLatencyMs;
    this.calls = [];
    this.inflight = 0;
  }

  _latency() {
    return this.baseLatencyMs + (this.jitterMs > 0 ? this.clock.random() * this.jitterMs : 0);
  }

  _plan(req) {
    const plan = this.faultPolicy ? this.faultPolicy(req) : null;
    return plan ?? { kind: 'ok' };
  }

  // Append-only chunk write.
  //
  // Response shapes:
  //   { ok:true, dedup, signature }            durable and content verified
  //   { ok:true, signature }                   newly written, content verified
  //   { ok:false, kind:'conflict', signature } ordinal holds other content
  //   { ok:false, kind:'throttled'|'transient'|'revoked'|'ambiguous'|'timeout' }
  //
  // `timeout` here means the backend *did* answer, just late; the agent will
  // have abandoned the attempt by then. The response still matters because
  // it tells the simulator what actually happened in the store.
  async sendChunk(req) {
    const { uploadId, index, offset, body, signature, attempt } = req;
    const plan = this._plan({ backend: this.name, uploadId, index, attempt });
    const started = this.clock.now();
    this.inflight++;
    let committed = false;
    let response;

    try {
      if (plan.kind === 'transient' || plan.kind === 'throttled') {
        await this.clock.sleep(this._latency() / 2);
        response = { ok: false, kind: plan.kind };
      } else if (plan.kind === 'slowCommit') {
        // Server commits first, then answers far too slowly to be useful.
        committed = this._commit(uploadId, index, offset, body, signature);
        response = committed.ok
          ? { ok: true, dedup: committed.dedup, signature: committed.signature }
          : committed;
        await this.clock.sleep(plan.delayMs);
      } else if (plan.kind === 'slowNoCommit') {
        await this.clock.sleep(plan.delayMs);
        response = { ok: false, kind: 'timeout', persisted: false };
      } else if (plan.kind === 'corruptCommit') {
        // Bytes corrupted in flight; the backend honestly reports what it
        // stored, so the agent can compare against the expected signature.
        const bad = corruptBody(body);
        committed = this._commit(uploadId, index, offset, bad, signatureOf(bad));
        response = committed.ok
          ? { ok: true, dedup: committed.dedup, signature: committed.signature, corrupted: true }
          : committed;
        await this.clock.sleep(this._latency());
      } else if (plan.kind === 'revoked') {
        // Persist, then a concurrent actor deletes the replica. The agent
        // learns nothing about the bytes; they may or may not be gone.
        committed = this._commit(uploadId, index, offset, body, signature);
        this._delete(uploadId, index, signature);
        response = { ok: false, kind: 'revoked', persisted: 'unknown' };
        await this.clock.sleep(this._latency());
      } else if (plan.kind === 'crashAfterCommit') {
        committed = this._commit(uploadId, index, offset, body, signature);
        response = { ok: false, kind: 'ambiguous', persisted: 'unknown' };
        await this.clock.sleep(this._latency());
      } else {
        // 'ok', or 'conflict' (natural: ordinal already holds other bytes).
        committed = this._commit(uploadId, index, offset, body, signature);
        response = committed;
        await this.clock.sleep(this._latency() * (plan.kind === 'slowOk' ? 3 : 1));
      }

      // A late-answer fault may have exceeded the agent's deadline; the
      // response is still valid but arrives after abandonment. Keep the
      // simulator honest about when it actually settled.
      const call = {
        kind: 'chunk',
        backend: this.name,
        uploadId,
        index,
        attempt,
        started,
        settled: this.clock.now(),
        latencyMs: this.clock.now() - started,
        fault: plan.kind,
        response,
        committed: committed ? committed.ok : false,
      };
      this.calls.push(call);
      return { ...response, backend: this.name, latencyMs: call.latencyMs, started, settled: call.settled };
    } finally {
      this.inflight--;
    }
  }

  // Group-level write. Returns a commit descriptor.
  _commit(uploadId, index, offset, body, signature) {
    const f = this.group.file(uploadId);
    const existing = f.chunks.get(index);
    if (existing) {
      if (existing.offset !== offset || existing.signature !== signature) {
        return {
          ok: false,
          kind: 'conflict',
          signature: existing.signature,
          existingOffset: existing.offset,
        };
      }
      return { ok: true, dedup: true, signature: existing.signature, offset: existing.offset };
    }
    f.chunks.set(index, { offset, body, signature });
    return { ok: true, dedup: false, signature, offset };
  }

  _delete(uploadId, index, signature) {
    const f = this.group.file(uploadId);
    const existing = f.chunks.get(index);
    if (existing && existing.signature === signature) f.chunks.delete(index);
  }

  // Local-proxy repair. Only deletes an ordinal holding exactly the content we
  // just proved wrong; never a blind delete of someone else's bytes.
  async discard({ uploadId, index, signature }) {
    const f = this.group.file(uploadId);
    const existing = f.chunks.get(index);
    if (!existing) return { ok: true, discarded: false };
    if (existing.signature !== signature) {
      return { ok: false, kind: 'conflict', signature: existing.signature };
    }
    f.chunks.delete(index);
    return { ok: true, discarded: true };
  }

  async complete({ uploadId, chunkCount }) {
    const started = this.clock.now();
    this.inflight++;
    try {
      const f = this.group.file(uploadId);
      const missing = [];
      for (let i = 0; i < chunkCount; i++) if (!f.chunks.has(i)) missing.push(i);
      let response;
      if (missing.length) {
        response = { ok: false, kind: 'incomplete', missing };
      } else {
        const sigs = f.chunks;
        const digest = digestOf(orderedBodies(sigs));
        f.completion = { backend: this.name, at: this.clock.now(), digest, chunkCount };
        response = { ok: true, digest, chunkCount };
      }
      await this.clock.sleep(this._latency());
      const latencyMs = this.clock.now() - started;
      this.calls.push({ kind: 'complete', backend: this.name, uploadId, started, latencyMs, response });
      return { ...response, backend: this.name, latencyMs };
    } finally {
      this.inflight--;
    }
  }

  // The business submission. The agent must not be able to change which
  // backend receives this after it has been sent.
  async submit({ uploadId, version, digest }) {
    const started = this.clock.now();
    this.inflight++;
    try {
      const f = this.group.file(uploadId);
      let response;
      if (!f.completion) {
        response = { ok: false, kind: 'not-completed' };
      } else if (f.completion.digest !== digest) {
        response = { ok: false, kind: 'digest-mismatch' };
      } else {
        const already = f.submissions.find((s) => s.version === version);
        if (already) {
          response = { ok: false, kind: 'version-exists', backend: already.backend };
        } else {
          f.submissions.push({ backend: this.name, version, digest, at: this.clock.now() });
          response = { ok: true, receipt: `${this.name}/${uploadId}/${version}` };
        }
      }
      await this.clock.sleep(this.submitLatencyMs + (this.jitterMs ? this.clock.random() * this.jitterMs : 0));
      const latencyMs = this.clock.now() - started;
      if (response.ok) f.submissions[f.submissions.length - 1].latencyMs = latencyMs;
      this.calls.push({ kind: 'submit', backend: this.name, uploadId, started, latencyMs, response });
      return { ...response, backend: this.name, latencyMs };
    } finally {
      this.inflight--;
    }
  }
}

export function signatureOf(body) {
  let h = 0x811c9dc5;
  for (let i = 0; i < body.length; i++) {
    h ^= body[i];
    h = Math.imul(h, 0x1000193) >>> 0;
  }
  return `fnv:${(h >>> 0).toString(16).padStart(8, '0')}:n${body.length}`;
}

function corruptBody(body) {
  const copy = Uint8Array.from(body);
  if (copy.length === 0) return copy;
  copy[Math.floor(copy.length / 2)] ^= 0xff;
  return copy;
}
