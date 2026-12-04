// The batch comparator: run the same concurrent upload set under every
// scheduling variant and compare (a) content completeness, (b) wait
// distribution, (c) how many send windows it took.

import { Clock } from './clock.mjs';
import { ZoneGroup, Backend, digestOf } from './backend.mjs';
import { Window } from './window.mjs';
import { UploadAgent } from './upload-agent.mjs';
import { makeFaultPolicy } from './fault-policy.mjs';

export const VARIANTS = [
  {
    key: 'exclusive-perRequest',
    label: 'exclusive: 1 window per upload',
    windowPolicy: 'perRequest',
    perSessionWindow: true,
  },
  {
    key: 'shared-perRequest',
    label: 'shared window: 1 lease per request',
    windowPolicy: 'perRequest',
    perSessionWindow: false,
  },
  {
    key: 'shared-progress',
    label: 'shared window: quota by confirmation',
    windowPolicy: 'progress',
    perSessionWindow: false,
  },
];

export function buildSource({ uploads, chunksPerUpload, chunkBytes, seed }) {
  // Deterministic, per-file content. Different uploads must share no bytes so
  // a cross-file mix-up would be caught by the digest.
  let s = seed >>> 0 || 0x9e3779b9;
  const rnd = () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 0x100000000;
  };
  const out = [];
  for (let u = 0; u < uploads; u++) {
    const chunks = [];
    for (let c = 0; c < chunksPerUpload; c++) {
      const body = new Uint8Array(chunkBytes);
      for (let i = 0; i < chunkBytes; i++) body[i] = Math.floor(rnd() * 256);
      chunks.push(body);
    }
    out.push({ uploadId: `file-${u + 1}`, chunks });
  }
  return out;
}

/**
 * One run of the whole concurrent batch under one variant.
 * Each variant gets a fresh group/backends/window so state never leaks.
 */
export async function runVariant(variant, opts) {
  const {
    files,
    windowLimit,
    seed,
    faultRate,
    slow,
    selection = 'rotate',
    retry = {},
    deadlineMs = 40,
    baseLatencyMs = 8,
  } = opts;

  const clock = new Clock({ seed });
  const group = new ZoneGroup('zone-g1');
  const policy = makeFaultPolicy({
    seed,
    faultRate,
    slow: { name: slow.name, commitDelayMs: slow.commitDelayMs, stallMs: slow.stallMs },
  });
  // `slow` names one backend in the group; the other two are comparable.
  const others = ['zone-a', 'zone-b'].filter((n) => n !== slow.name);
  const named = [
    new Backend({
      group,
      name: slow.name,
      clock,
      baseLatencyMs: slow.baseLatencyMs,
      jitterMs: 3,
      faultPolicy: policy,
      submitLatencyMs: slow.submitLatencyMs,
    }),
    ...others.map((n) => new Backend({ group, name: n, clock, baseLatencyMs, jitterMs: 3, faultPolicy: policy })),
  ];
  const sharedWindow = new Window({ limit: windowLimit, now: () => clock.now(), name: 'shared' });
  const windows = [];

  const agents = [];
  const runs = [];
  for (const f of files) {
    const perWindow = variant.perSessionWindow
      ? new Window({ limit: windowLimit, now: () => clock.now(), name: `${f.uploadId}-win` })
      : sharedWindow;
    if (variant.perSessionWindow) windows.push(perWindow);
    const agent = new UploadAgent({
      backends: named,
      clock,
      window: perWindow,
      windowPolicy: variant.windowPolicy,
      selection,
      retry: { maxAttempts: 10, deadlineMs, ...retry },
      // Last legal selection: prefer the replica that confirmed the most
      // chunks. Ties go to the earlier name, so the choice is deterministic.
      finalBackendSelector: (session) => {
        const counts = new Map(named.map((b) => [b.name, 0]));
        for (const c of session.confirmed.values()) counts.set(c.backend, counts.get(c.backend) + 1);
        return [...counts.entries()]
          .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
          .map(([name]) => name)[0];
      },
    });
    agents.push(agent);
    // Spread initial placement so some uploads start on the slow replica:
    // that file then either rotates away on retry or, if it stays, pays the
    // slow replica's submit latency for the pinned business submission.
    const startIdx = files.indexOf(f) % named.length;
    const session = agent.start({ uploadId: f.uploadId, chunks: f.chunks, backendName: named[startIdx].name });
    runs.push({ agent, session, uploadId: f.uploadId, promise: agent.run(session) });
  }

  const batch = Promise.all(runs.map((r) => r.promise));
  await clock.drive(batch);
  const settled = await batch;
  await clock.settle();

  // ---- verification -------------------------------------------------------
  const perFile = [];
  let complete = true;
  for (const r of runs) {
    const expected = r.agent.sessions.get(r.uploadId).expectedDigest;
    const stored = group.digest(r.uploadId);
    const file = group.files.get(r.uploadId);
    const submission = file?.submissions?.at(-1) ?? null;
    const ok = stored === expected && file?.completion?.digest === expected && !!submission;
    if (!ok) complete = false;
    perFile.push({
      uploadId: r.uploadId,
      status: r.session.phase,
      expectedDigest: expected,
      storedDigest: stored,
      submittedBy: submission?.backend ?? null,
      submitLatencyMs: submission ? submitLatency(submission) : null,
      completeMatch: file?.completion?.digest === expected,
      bytes: r.session.totalBytes,
      chunks: r.session.chunkCount,
      attempts: [...r.session.attemptsByIndex.values()].reduce((a, b) => a + b, 0),
      ambiguous: r.session.ambiguous.length,
      repairs: r.session.repairs.length,
      durationMs: r.session.finishedAt != null ? r.session.finishedAt - r.session.startedAt : null,
      error: r.session.error ? r.session.error.message : null,
    });
  }

  const wstats = variant.perSessionWindow ? windows.map((w) => w.stats()) : [sharedWindow.stats()];
  const windowStats = {
    windows: wstats.length,
    limitPerWindow: windowLimit,
    aggregateCapacity: windowLimit * wstats.length,
    grants: sum(wstats, 'grants'),
    queuedGrants: sum(wstats, 'queuedGrants'),
    maxActivePerWindow: max(wstats, 'maxActive'),
    // Per-window references (median of each window's own p50/p90/max).
    waitP50: median(wstats.map((w) => w.waitP50)),
    waitP90: median(wstats.map((w) => w.waitP90)),
    waitMax: max(wstats, 'waitMax'),
    // All queued-grant samples across windows, pooled — the distribution
    // the batch actually experienced.
    pooled: poolWaits(variant.perSessionWindow ? windows : [sharedWindow]),
    // Peak leases held while a send sat past its deadline. A value near the
    // limit means stalled requests did occupy the window.
    maxStallOverlap: wstats.reduce((a, w) => Math.max(a, w.maxStallOverlap ?? 0), 0),
  };

  const sourcesOk = files.every((f) => {
    const ag = agents.find((a) => a.sessions.has(f.uploadId));
    return ag.sessions.get(f.uploadId).expectedDigest === digestOf(f.chunks);
  });

  const totals = {
    attempts: sumAgents(agents, 'attempts'),
    retries: sumAgents(agents, 'retries'),
    abandoned: sumAgents(agents, 'abandoned'),
    ambiguous: sumAgents(agents, 'ambiguous'),
    repairs: sumAgents(agents, 'repairs'),
    failures: settled.filter((s) => s.status === 'rejected').length,
    sendsCompleted: named.reduce((a, b) => a + b.calls.filter((c) => c.kind !== 'complete' && c.kind !== 'submit').length, 0),
    completes: named.reduce((a, b) => a + b.calls.filter((c) => c.kind === 'complete').length, 0),
    submits: named.reduce((a, b) => a + b.calls.filter((c) => c.kind === 'submit').length, 0),
    wallMs: clock.now(),
  };

  return {
    variant: variant.key,
    label: variant.label,
    uploads: files.length,
    complete,
    perFile,
    windowStats,
    totals,
    backends: named.map((b) => ({ name: b.name, calls: b.calls.length })),
    contiguous: [...group.files.keys()].every((id) => {
      const sigs = group.files.get(id).chunks;
      for (let i = 0; i < sigs.size; i++) if (!sigs.has(i)) return false;
      return true;
    }),
    sourcesOk,
  };
}

function submitLatency(submission) {
  return submission.latencyMs ?? null;
}

function sum(list, key) {
  return list.reduce((a, w) => a + w[key], 0);
}

function max(list, key) {
  return list.reduce((a, w) => Math.max(a, w[key]), 0);
}

function sumAgents(agents, key) {
  return agents.reduce((a, ag) => a + (ag.metrics[key] ?? 0), 0);
}

function median(arr) {
  if (!arr.length) return 0;
  const s = [...arr].sort((a, b) => a - b);
  return s[Math.floor((s.length - 1) / 2)];
}

function poolWaits(windows) {
  const samples = windows.flatMap((w) => w.waitSamples);
  samples.sort((a, b) => a - b);
  const at = (p) => (samples.length ? samples[Math.min(samples.length - 1, Math.floor((samples.length - 1) * p))] : 0);
  return {
    grants: windows.reduce((a, w) => a + w.grants, 0),
    queuedGrants: windows.reduce((a, w) => a + w.queuedGrants, 0),
    samples: samples.length,
    waitP50: at(0.5),
    waitP90: at(0.9),
    waitMax: samples.length ? samples[samples.length - 1] : 0,
    waitMean: samples.length ? samples.reduce((a, b) => a + b, 0) / samples.length : 0,
  };
}
