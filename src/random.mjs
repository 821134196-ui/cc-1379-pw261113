// Deterministic LCG so fault plans and batch composition are reproducible.

export function makeRandom(seed) {
  let s = seed >>> 0;
  return function next() {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return s / 0x100000000;
  };
}

// Stable per-request draw: same (backend, upload, chunk, attempt) always maps
// to the same number, independent of scheduling order.
export function drawFor(seed, ...parts) {
  let h = 0x811c9dc5;
  const key = `${seed}|${parts.join('|')}`;
  for (let i = 0; i < key.length; i++) {
    h ^= key.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h / 0x100000000;
}
