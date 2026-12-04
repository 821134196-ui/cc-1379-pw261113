// Local upload proxy core: chunk scheduling, window accounting, retries,
// content checks and the submit lock.
//
// Invariants implemented here:
//   1. A chunk is marked confirmed only when the backend answered 2xx AND the
//      signature it reports equals the signature of the bytes we meant to
//      send. Everything else is "unconfirmed", never "absent".
//   2. An unconfirmed chunk is never dropped. An ambiguous attempt (timeout,
//      abort, revoked, crash-after-commit) is retried; the retry is safe
//      because the write is keyed by (uploadId, ordinal) and content-checked.
//      If a sibling in the group holds different bytes at that ordinal, the
//      proxy removes exactly those bytes (`discard` with its signature) and
//      rewrites.
//   3. Backends may only be switched within the session's zone group. Once
//      `submit` is issued, no selection is possible any more.
//   4. Upload is strictly in ordinal order, so the offset for chunk i is the
//      sum of the canonical lengths of chunks 0..i-1. That is the offset
//      asked of any backend.
//
// Window policies:
//   * 'perRequest' — one lease per send attempt, held from start until the
//     attempt settles or is abandoned at its deadline. A slow backend spends
//     quota while it stalls, but the slot returns at the deadline, so the
//     queue keeps moving even though the chunk stays unconfirmed.
//   * 'progress' — one lease per chunk, held across every attempt until the
//     chunk is confirmed durable. Ambiguous chunks keep their quota, so a
//     slow backend ties up capacity until its outcome resolves. This is the
//     "quota by confirmation progress" variant.

import { signatureOf, digestOf } from './backend.mjs';
import { Clock } from './clock.mjs';

const NEVER = new Promise(() => {});

export class GroupViolationError extends Error {
  constructor(message) {
    super(message);
    this.name = 'GroupViolationError';
  }
}

export class SubmitLockedError extends Error {
  constructor(message) {
    super(message);
    this.name = 'SubmitLockedError';
  }
}

export class UploadFailedError extends Error {
  constructor(message, session) {
    super(message);
    this.name = 'UploadFailedError';
    this.session = session;
  }
}

const ABANDON = Symbol('abandon');

export class UploadAgent {
  /**
   * @param {object} o
   * @param {import('./backend.mjs').Backend[]} o.backends backends in ONE zone group
   * @param {{now():number, sleep(ms):Promise}} o.clock
   * @param {import('./window.mjs').Window} o.window shared counting window
   * @param {'perRequest'|'progress'} [o.windowPolicy='perRequest']
   * @param {'sticky'|'rotate'} [o.selection='rotate']
   * @param {object} [o.retry]
   * @param {number} [o.deadlineMs=40]
   */
  constructor({
    backends,
    clock,
    window,
    windowPolicy = 'perRequest',
    selection = 'rotate',
    retry = {},
    finalBackendSelector = null,
  }) {
    if (!backends?.length) throw new TypeError('backends required');
    const group = backends[0].group;
    for (const b of backends) {
      if (b.group !== group) throw new GroupViolationError(`backends span groups: ${b.name}`);
    }
    this.backends = [...backends];
    this.group = group;
    this.clock = clock;
    this.window = window;
    this.windowPolicy = windowPolicy;
    this.selection = selection;
    this.maxAttempts = retry.maxAttempts ?? 6;
    this.deadlineMs = retry.deadlineMs ?? 40;
    this.backoff = retry.backoff ?? [0, 10, 25, 60, 120, 200];
    // Called once, at the start of the completing phase — the last moment
    // selection is legal. Returning null keeps the current backend.
    this.finalBackendSelector = finalBackendSelector;
    this.sessions = new Map();
    this.metrics = {
      attempts: 0,
      abandoned: 0,
      retries: 0,
      ambiguous: 0,
      repairs: 0,
      conflicts: 0,
      confirmed: 0,
      failures: 0,
    };
  }

  /**
   * @param {object} o
   * @param {string} o.uploadId
   * @param {Uint8Array[]} o.chunks
   * @param {string} [o.backendName] initial backend
   */
  start({ uploadId, chunks, backendName }) {
    if (this.sessions.has(uploadId)) throw new Error(`session exists: ${uploadId}`);
    const signatures = chunks.map((b) => signatureOf(b));
    const offsets = [];
    let off = 0;
    for (const b of chunks) {
      offsets.push(off);
      off += b.length;
    }
    const session = {
      uploadId,
      chunks,
      signatures,
      offsets,
      totalBytes: off,
      expectedDigest: digestOf(chunks),
      chunkCount: chunks.length,
      phase: 'uploading', // uploading -> completing -> submitting -> committed | failed
      confirmed: new Map(), // index -> {signature, backend, attemptAt, dedup}
      attemptsByIndex: new Map(),
      ambiguous: [], // {index, kind, backend, attempt}
      repairs: [],
      chosenBackend: backendName ?? this.backends[0].name,
      submitBackend: null,
      startedAt: this.clock.now(),
      finishedAt: null,
      submitLockedAt: null,
      result: null,
      error: null,
    };
    this.sessions.set(uploadId, session);
    return session;
  }

  // Selection is legal only while uploading. `completing` still allows the
  // choice of which replica finalizes (same group); `submitting` and later
  // pin it.
  selectBackend(session, name) {
    this._assertSelectable(session);
    const b = this._backend(name);
    session.chosenBackend = b.name;
    return b;
  }

  _assertSelectable(session) {
    if (session.phase === 'submitting' || session.phase === 'committed') {
      throw new SubmitLockedError(
        `backend selection closed in phase '${session.phase}' for ${session.uploadId}`,
      );
    }
  }

  _backend(name) {
    const b = this.backends.find((x) => x.name === name);
    if (!b) throw new GroupViolationError(`unknown backend ${name} (group ${this.group.name})`);
    return b;
  }

  _nextBackend(session, from) {
    const i = this.backends.findIndex((b) => b.name === from);
    return this.backends[(i + 1) % this.backends.length];
  }

  async run(session) {
    try {
      await this._uploadAll(session);
      await this._complete(session);
      await this._submit(session);
      session.finishedAt = this.clock.now();
      session.result = {
        uploadId: session.uploadId,
        digest: session.expectedDigest,
        backend: session.submitBackend,
        bytes: session.totalBytes,
        chunks: session.chunkCount,
        attempts: [...session.attemptsByIndex.values()].reduce((a, b) => a + b, 0),
        ambiguous: session.ambiguous.length,
        repairs: session.repairs.length,
        durationMs: session.finishedAt - session.startedAt,
      };
      return session.result;
    } catch (err) {
      session.phase = 'failed';
      session.error = err;
      this.metrics.failures++;
      throw err;
    }
  }

  async _uploadAll(session) {
    for (let index = 0; index < session.chunkCount; index++) {
      await this._uploadChunk(session, index);
    }
  }

  async _uploadChunk(session, index) {
    const body = session.chunks[index];
    const signature = session.signatures[index];
    const offset = session.offsets[index];
    let backend = this._backend(session.chosenBackend);
    let progressLease = null;
    if (this.windowPolicy === 'progress') {
      progressLease = await this.window.acquire(`${session.uploadId}#${index}`);
    }

    let attempt = 0;
    const reasons = [];
    try {
      for (;;) {
        attempt++;
        if (attempt > this.maxAttempts) {
          // The chunk is NOT dropped: it stays unconfirmed, the session
          // fails, and the caller can resume from the unconfirmed set.
          throw new UploadFailedError(
            `chunk ${index} of ${session.uploadId} still unconfirmed after ${this.maxAttempts} attempts (${reasons.join(',')}); it must be resumed, not skipped`,
            session,
          );
        }
        session.attemptsByIndex.set(index, attempt);
        this.metrics.attempts++;

        await this._sleepIf(this.backoff[Math.min(attempt - 1, this.backoff.length - 1)]);

        let lease = progressLease;
        if (this.windowPolicy === 'perRequest') {
          lease = await this.window.acquire(`${session.uploadId}#${index}`);
        }
        const startedAt = this.clock.now();
        let outcome;
        try {
          outcome = await this._attempt({
            backend,
            uploadId: session.uploadId,
            index,
            offset,
            body,
            signature,
            attempt,
          });
        } finally {
          // Record occupancy *before* returning the lease: this is the
          // moment the stalled send was still holding its window slot.
          if (outcome?.kind === 'ambiguous' && outcome.reason === 'deadline') {
            this.window.observeStall(backend.name);
            this.window.endStall();
          }
          if (this.windowPolicy === 'perRequest') lease.release();
        }

        if (outcome.kind === 'ok') {
          session.confirmed.set(index, {
            signature: outcome.signature,
            backend: backend.name,
            attemptAt: startedAt,
            dedup: !!outcome.dedup,
          });
          this.metrics.confirmed++;
          return;
        }

        if (outcome.kind === 'conflict') {
          this.metrics.conflicts++;
          reasons.push('conflict');
          if (outcome.signature && outcome.signature !== signature) {
            // Recovery: remove exactly the bytes we proved wrong, then redo.
            const disc = await backend.discard({
              uploadId: session.uploadId,
              index,
              signature: outcome.signature,
            });
            if (disc.ok && disc.discarded) {
              this.metrics.repairs++;
              session.repairs.push({ index, signature: outcome.signature, backend: backend.name });
            }
          }
        } else if (outcome.kind === 'ambiguous') {
          this.metrics.ambiguous++;
          session.ambiguous.push({ index, kind: outcome.reason, backend: backend.name, attempt });
          reasons.push(outcome.reason);
        } else {
          reasons.push(outcome.kind);
        }
        this.metrics.retries++;

        // 'progress': keep the lease — an unconfirmed chunk holds its quota.
        if (this.selection === 'rotate') {
          backend = this._nextBackend(session, backend.name);
        }
        await this.clock.sleep(0);
      }
    } finally {
      if (progressLease) progressLease.release();
    }
  }

  // One send attempt with a hard deadline. The backend may answer after the
  // deadline (slowCommit). We abandon the answer, but the chunk is NOT
  // considered not-persisted — it is marked ambiguous and retried.
  async _attempt(req) {
    const send = req.backend.sendChunk(req).then(
      (r) => ({ kind: 'answer', r }),
      (e) => ({ kind: 'error', e }),
    );
    const timer = this.clock.timeout(this.deadlineMs);
    const first = await Promise.race([send, timer.promise.then((v) => (v === Clock.CANCELLED ? NEVER : { kind: 'deadline' }))]);
    timer.cancel(); // no leak: the loser of the race is removed from the clock
    if (first.kind === 'deadline') {
      this.metrics.abandoned++;
      // The answer may still arrive later; it is ambiguous, never "absent".
      send.catch(() => {});
      return { kind: 'ambiguous', reason: 'deadline' };
    }
    if (first.kind === 'error') return { kind: 'transient' };
    const r = first.r;
    if (r.ok) {
      if (r.signature !== req.signature) {
        return { kind: 'conflict', signature: r.signature };
      }
      return { kind: 'ok', dedup: r.dedup, signature: r.signature };
    }
    switch (r.kind) {
      case 'conflict':
        return { kind: 'conflict', signature: r.signature };
      case 'throttled':
      case 'transient':
        return { kind: r.kind };
      case 'revoked':
      case 'ambiguous':
      case 'timeout':
        return { kind: 'ambiguous', reason: r.kind };
      default:
        return { kind: 'transient' };
    }
  }

  async _complete(session) {
    session.phase = 'completing'; // selectBackend is still legal here
    if (this.finalBackendSelector) {
      const choice = this.finalBackendSelector(session, this.backends);
      if (choice) this.selectBackend(session, choice.name ?? choice);
    }
    const backend = this._backend(session.chosenBackend);
    let attempt = 0;
    for (;;) {
      attempt++;
      if (attempt > this.maxAttempts) {
        throw new UploadFailedError(`complete exhausted attempts for ${session.uploadId}`, session);
      }
      const resp = await backend.complete({
        uploadId: session.uploadId,
        chunkCount: session.chunkCount,
      });
      if (resp.ok && resp.digest === session.expectedDigest) {
        session.verifiedDigest = resp.digest;
        session.completedBy = backend.name;
        return;
      }
      if (resp.ok) {
        // The group digest disagrees with what we meant to upload. Do not
        // trust it and do not submit; the chunk-level checks should have
        // prevented this.
        throw new UploadFailedError(
          `complete digest mismatch for ${session.uploadId}: ${resp.digest} != ${session.expectedDigest}`,
          session,
        );
      }
      await this._sleepIf(this.backoff[Math.min(attempt - 1, this.backoff.length - 1)]);
      if (this.selection === 'rotate') {
        session.chosenBackend = this._nextBackend(session, backend.name).name;
      }
    }
  }

  async _submit(session) {
    // Pin before the request leaves; from here on selectBackend throws.
    session.phase = 'submitting';
    session.submitLockedAt = this.clock.now();
    const backend = this._backend(session.chosenBackend);
    session.submitBackend = backend.name;
    const resp = await backend.submit({
      uploadId: session.uploadId,
      version: 1,
      digest: session.verifiedDigest,
    });
    if (!resp.ok) throw new UploadFailedError(`submit failed for ${session.uploadId}: ${resp.kind}`, session);
    session.phase = 'committed';
    session.submitReceipt = resp.receipt;
  }

  async _sleepIf(ms) {
    if (ms > 0) await this.clock.sleep(ms);
  }
}
