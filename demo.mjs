// Demo + comparison CLI.
//
//   node demo.mjs                         same batch under all variants
//   node demo.mjs --uploads 12 --chunks 20 --bytes 64 --window 4
//   node demo.mjs --seed 99 --fault-rate 0.25 --json
//
// The exclusive variant gives each upload its own window of the same size,
// so the batch is allowed far more concurrent sends. The two shared variants
// cap the whole batch at the same `--window` number of leases; the difference
// between them is only what counts as a lease.

import { runVariant, buildSource, VARIANTS } from './src/simulator.mjs';
import { formatTable, formatDetails, formatPlacement } from './src/report.mjs';
import { runTests } from './test/verify.mjs';

function fmtMs(x) {
  return `${(x || 0).toFixed(1)}ms`;
}

function argVariants() {
  const extra = [];
  const idx = process.argv.indexOf('--variants');
  if (idx !== -1 && process.argv[idx + 1]) extra.push(...process.argv[idx + 1].split(','));
  return extra;
}

function arg(name, def) {
  const i = process.argv.indexOf(`--${name}`);
  if (i === -1) return def;
  const v = process.argv[i + 1];
  return v && !v.startsWith('--') ? v : true;
}

const uploads = Number(arg('uploads', 10));
const chunks = Number(arg('chunks', 12));
const bytes = Number(arg('bytes', 48));
const windowLimit = Number(arg('window', 4));
const seed = Number(arg('seed', 42));
const faultRate = Number(arg('fault', 0.18));
const json = !!arg('json', false);
const tests = !!arg('tests', false);
const slow = {
  name: 'slow',
  baseLatencyMs: Number(arg('slow-latency', 30)),
  commitDelayMs: Number(arg('slow-commit', 90)),
  stallMs: Number(arg('slow-stall', 160)),
  submitLatencyMs: Number(arg('slow-submit', 120)),
};

const opts = {
  files: buildSource({ uploads, chunksPerUpload: chunks, chunkBytes: bytes, seed }),
  windowLimit,
  seed,
  faultRate,
  slow,
  selection: arg('selection', 'rotate'),
  retry: { maxAttempts: 10, deadlineMs: Number(arg('deadline', 40)) },
};

if (tests) {
  const results = await runTests();
  const failed = results.filter((r) => !r.ok);
  if (failed.length) {
    console.error(`\n${failed.length} verification test(s) failed`);
    process.exit(1);
  }
  console.log('');
}

const wanted = argVariants();
const chosen = wanted.length ? VARIANTS.filter((v) => wanted.includes(v.key)) : VARIANTS;
if (!chosen.length) {
  console.error(`no variants matched ${wanted.join(',')}; known: ${VARIANTS.map((v) => v.key).join(', ')}`);
  process.exit(1);
}
const runs = [];
for (const variant of chosen) runs.push(await runVariant(variant, opts));

if (json) {
  console.log(JSON.stringify({ options: { uploads, chunks, bytes, windowLimit, seed, faultRate, slow }, runs }, null, 2));
  process.exit(0);
}

console.log(
  `batch: ${uploads} uploads x ${chunks} chunks x ${bytes}B (${(uploads * chunks * bytes / 1024).toFixed(1)} KiB), ` +
    `fault rate ${faultRate}, slow backend '${slow.name}' ~${slow.commitDelayMs}ms to ack\n`,
);
console.log(formatTable(runs));
console.log('');
console.log(formatDetails(runs));
const allComplete = runs.every((r) => r.complete);
console.log(formatPlacement(runs, slow.name, fmtMs));
console.log('\nSwitching a replica after submit is not offered: the phase is pinned and `selectBackend` throws.');
console.log(`content completeness across all variants: ${allComplete ? 'PASS' : 'FAIL'}`);
process.exit(allComplete ? 0 : 1);
