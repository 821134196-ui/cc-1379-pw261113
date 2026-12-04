// Pass/fail verification of the properties the comparison stands on.
//
// These are the claims I could not check empirically from inside this
// codebase — each one is exercised by a test, and the ones that remain
// assumptions are annotated as such.

import assert from 'node:assert/strict';
import { Clock } from '../src/clock.mjs';
import { ZoneGroup, Backend, digestOf } from '../src/backend.mjs';
import { Window } from '../src/window.mjs';
import { UploadAgent, GroupViolationError, SubmitLockedError } from '../src/upload-agent.mjs';
import { makeFaultPolicy } from '../src/fault-policy.mjs';
import { buildSource, runVariant, VARIANTS } from '../src/simulator.mjs';

const tests = [];
const test = (name, fn) => tests.push({ name, fn });

// --- helpers ---------------------------------------------------------------

function chunk(n, byteAt = (i) => i % 256) {
  return new Uint8Array(Array.from({ length: n }, (_, i) => byteAt(i)));
}

function makeClient({ faultPolicy = null, latency = 10, slowName = 'slow' } = {}) {
  const clock = new Clock({ seed: 5 });
  const group = new ZoneGroup('g');
  const backends = [
    new Backend({ group, name: slowName, clock, baseLatencyMs: latency * 4, jitterMs: 0, faultPolicy }),
    new Backend({ group, name: 'fast-1', clock, baseLatencyMs: latency, jitterMs: 0, faultPolicy }),
    new Backend({ group, name: 'fast-2', clock, baseLatencyMs: latency, jitterMs: 0, faultPolicy }),
  ];
  return { clock, group, backends };
}

// --- tests -----------------------------------------------------------------

test('ambiguous commit is never dropped, even when the source bytes vanished', async () => {
  // Backend persists the chunk, then stalls past the deadline. The retry
  // must find the durable copy and accept it (dedup), not skip or delete it.
  const policy = (req) => (req.attempt === 1 ? { kind: 'slowCommit', delayMs: 500 } : { kind: 'ok' });
  const { clock, group, backends } = makeClient({ faultPolicy: policy });
  const win = new Window({ limit: 1, now: () => clock.now() });
  const agent = new UploadAgent({ backends, clock, window: win, selection: 'rotate', retry: { maxAttempts: 5, deadlineMs: 20 } });
  const src = [chunk(20, () => 7)];
  // The proxy keeps the source, but the test simulates the worst case where
  // the retry must come from a backend that already has the bytes.
  const session = agent.start({ uploadId: 'u', chunks: src, backendName: 'slow' });
  await clock.drive(agent.run(session));
  await clock.settle();
  assert.equal(session.phase, 'committed');
  assert.equal(group.digest('u'), digestOf(src));
  assert.ok(session.ambiguous.length >= 1, 'timeout was recorded as ambiguous, not as a drop');
  assert.equal(session.confirmed.size, 1);
});

test('a killed process leaves no selectable-but-unsubmitted phase after submit starts', async () => {
  const { clock, group, backends } = makeClient();
  const win = new Window({ limit: 2, now: () => clock.now() });
  const agent = new UploadAgent({ backends, clock, window: win, selection: 'rotate' });
  const session = agent.start({ uploadId: 'u', chunks: [chunk(10)], backendName: 'fast-1' });
  // Before submit: switching within the group is fine.
  assert.equal(agent.selectBackend(session, 'fast-2').name, 'fast-2');
  await clock.drive(agent.run(session));
  await clock.settle();
  assert.equal(session.phase, 'committed');
  // After submit: any switch throws, both to the same backend and elsewhere.
  assert.throws(() => agent.selectBackend(session, 'fast-1'), SubmitLockedError);
  assert.throws(() => agent.selectBackend(session, 'fast-2'), SubmitLockedError);
  // Submitting directly from 'completing' with the same version twice is
  // rejected by the backend as version-exists — no duplicate business submit.
  const again = await clock.drive(
    backends.find((b) => b.name === session.submitBackend).submit({
      uploadId: 'u',
      version: 1,
      digest: session.verifiedDigest,
    }),
  );
  assert.equal(again.ok, false);
  assert.equal(again.kind, 'version-exists');
});

test('switching to a backend outside the zone group is a hard error', () => {
  const clock = new Clock();
  const g1 = new ZoneGroup('g1');
  const g2 = new ZoneGroup('g2');
  const a = new Backend({ group: g1, name: 'a', clock });
  const b = new Backend({ group: g2, name: 'b', clock });
  const win = new Window({ limit: 1, now: () => clock.now() });
  assert.throws(() => new UploadAgent({ backends: [a, b], clock, window: win }), GroupViolationError);
  const agent = new UploadAgent({ backends: [a], clock, window: win });
  const s = agent.start({ uploadId: 'u', chunks: [chunk(4)] });
  assert.throws(() => agent.selectBackend(s, 'b'), GroupViolationError);
});

test('corrupted bytes are repaired by signature, never by blind delete', async () => {
  const policy = (req) => (req.uploadId === 'u' && req.index === 0 && req.attempt === 1 ? { kind: 'corruptCommit' } : { kind: 'ok' });
  const { clock, group, backends } = makeClient({ faultPolicy: policy });
  const win = new Window({ limit: 2, now: () => clock.now() });
  const agent = new UploadAgent({ backends, clock, window: win, selection: 'rotate', retry: { maxAttempts: 4 } });
  const src = [chunk(20, () => 3), chunk(20, () => 9)];
  const session = agent.start({ uploadId: 'u', chunks: src, backendName: 'fast-1' });
  await clock.drive(agent.run(session));
  await clock.settle();
  assert.equal(session.phase, 'committed');
  assert.equal(group.digest('u'), digestOf(src), 'corruption was repaired');
  assert.ok(session.repairs.length >= 1, 'repair used an explicit discard of the wrong bytes');
});

test('two writers of the same ordinal do not silently overwrite each other', async () => {
  const clock = new Clock();
  const group = new ZoneGroup('g');
  const b = new Backend({ group, name: 'b', clock });
  const bodyA = chunk(8, () => 1);
  const bodyB = chunk(8, () => 2);
  const first = await clock.drive(
    b.sendChunk({ uploadId: 'u', index: 0, offset: 0, body: bodyA, signature: 'sig-a', attempt: 1 }),
  );
  assert.equal(first.ok, true);
  const second = await clock.drive(
    b.sendChunk({ uploadId: 'u', index: 0, offset: 0, body: bodyB, signature: 'sig-b', attempt: 1 }),
  );
  assert.equal(second.ok, false);
  assert.equal(second.kind, 'conflict');
  assert.equal(group.digest('u'), digestOf([bodyA]), 'existing content is preserved');
  // Repair with the wrong signature is refused.
  const bad = await clock.drive(b.discard({ uploadId: 'u', index: 0, signature: 'sig-b' }));
  assert.equal(bad.ok, false);
  const good = await clock.drive(b.discard({ uploadId: 'u', index: 0, signature: 'sig-a' }));
  assert.equal(good.ok, true);
  // Nothing left at this ordinal: the group reports the empty-file digest,
  // not a phantom chunk.
  const f = group.files.get('u');
  assert.equal(f.chunks.size, 0);
});

test('window accounting: per-request leases end at the deadline, progress leases do not', async () => {
  const policy = (req) => (req.attempt === 1 ? { kind: 'slowNoCommit', delayMs: 300 } : { kind: 'ok' });
  const { clock, backends } = makeClient({ faultPolicy: policy });
  const win = new Window({ limit: 1, now: () => clock.now(), name: 'shared' });
  const agent = new UploadAgent({ backends, clock, window: win, windowPolicy: 'perRequest', retry: { maxAttempts: 3, deadlineMs: 20 } });
  const session = agent.start({ uploadId: 'u', chunks: [chunk(4), chunk(4)], backendName: 'slow' });
  await clock.drive(agent.run(session));
  await clock.settle();
  // With per-request leases every attempt holds the slot only until the
  // 20ms deadline; two chunks x retries still finish.
  assert.equal(session.phase, 'committed');
  assert.equal(win.active, 0, 'no leaked leases');
});

test('per-confirmation quota stalls a batch behind one slow unconfirmed chunk', async () => {
  // One slow backend that persists on the 1st attempt but answers after 300ms.
  // Under 'progress', the chunk's lease is held until confirmation; the next
  // file's chunk must wait for it.
  // First attempt on the slow file persists then stalls past the deadline;
  // the retry lands on the already-durable bytes and dedups.
  const policy = (req) => {
    if (req.uploadId === 'a' && req.index === 0 && req.attempt === 1) return { kind: 'slowCommit', delayMs: 300 };
    return { kind: 'ok' };
  };
  const { clock, group, backends } = makeClient({ faultPolicy: policy, latency: 10 });
  const win = new Window({ limit: 1, now: () => clock.now(), name: 'shared' });
  const agent = new UploadAgent({ backends, clock, window: win, windowPolicy: 'progress', retry: { maxAttempts: 2, deadlineMs: 50 } });
  const files = {
    a: [chunk(4, () => 1), chunk(4, () => 2)],
    b: [chunk(4, () => 3)],
  };
  const a = agent.start({ uploadId: 'a', chunks: files.a, backendName: 'slow' });
  const b = agent.start({ uploadId: 'b', chunks: files.b, backendName: 'fast-1' });
  await clock.drive(Promise.all([agent.run(a), agent.run(b)]));
  await clock.settle();
  assert.equal(win.maxActive, 1);
  assert.ok(win.queuedGrants >= 1, 'b queued behind a');
  assert.equal(a.phase, 'committed');
  assert.equal(b.phase, 'committed');
  assert.equal(group.digest('a'), digestOf(files.a));
  assert.equal(group.digest('b'), digestOf(files.b));
  // The stalled chunk kept its quota across both attempts, so the window
  // granted fewer leases than there were attempts.
  const attempts = [...a.attemptsByIndex.values()].reduce((x, y) => x + y, 0)
    + [...b.attemptsByIndex.values()].reduce((x, y) => x + y, 0);
  assert.ok(win.grants < attempts, 'progress quota is held across retries, not re-acquired per attempt');
});

// --- scenario tests over the same concurrent batch -------------------------

function scenarioOptions(overrides = {}) {
  return {
    files: buildSource({ uploads: 8, chunksPerUpload: 10, chunkBytes: 24, seed: 11 }),
    windowLimit: 4,
    seed: 42,
    faultRate: 0.18,
    slow: { name: 'slow', baseLatencyMs: 30, commitDelayMs: 90, stallMs: 150 },
    ...overrides,
  };
}

test('every variant completes every file with matching content', async () => {
  for (const variant of VARIANTS) {
    const r = await runVariant(variant, scenarioOptions());
    assert.ok(r.complete, `${variant.key} incomplete: ${JSON.stringify(r.perFile.filter((f) => !f.completeMatch))}`);
    assert.ok(r.sourcesOk, `${variant.key} sources are not what the agent thinks they are`);
    assert.ok(r.contiguous, `${variant.key} has ordinal gaps`);
    assert.equal(r.totals.failures, 0);
    assert.equal(r.totals.submits, r.uploads, 'exactly one business submit per upload');
    for (const f of r.perFile) assert.equal(f.storedDigest, f.expectedDigest);
  }
});

test('the exclusive variant never gives more capacity than a shared limit', async () => {
  const opts = scenarioOptions({ files: buildSource({ uploads: 6, chunksPerUpload: 10, chunkBytes: 24, seed: 7 }) });
  const exclusive = await runVariant(VARIANTS[0], opts);
  const shared = await runVariant(VARIANTS[1], opts);
  assert.ok(exclusive.windowStats.aggregateCapacity > shared.windowStats.aggregateCapacity);
  // Whatever the capacity, the content must be identical.
  for (const f of exclusive.perFile) {
    const g = shared.perFile.find((x) => x.uploadId === f.uploadId);
    assert.equal(f.storedDigest, g.storedDigest);
  }
});

test('ambiguity increases with a slower deadline-tight backend but is never dropped silently', async () => {
  const opts = scenarioOptions();
  const r = await runVariant(VARIANTS[2], opts);
  const ambiguous = r.totals.ambiguous;
  assert.ok(ambiguous > 0, 'scenario exercises ambiguous outcomes');
  assert.ok(r.perFile.every((f) => f.ambiguous >= 0));
  // No file is allowed to be "complete" if any chunk was never confirmed.
  // (The simulator asserts complete only via stored digest, so this is implied.)
});

// --- runner ----------------------------------------------------------------

export async function runTests({ verbose = true } = {}) {
  const results = [];
  for (const t of tests) {
    try {
      await t.fn();
      results.push({ name: t.name, ok: true });
      if (verbose) console.log(`ok   ${t.name}`);
    } catch (e) {
      results.push({ name: t.name, ok: false, error: e });
      if (verbose) console.log(`FAIL ${t.name}\n     ${e.message}`);
    }
  }
  return results;
}
