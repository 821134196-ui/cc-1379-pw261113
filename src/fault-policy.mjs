// Deterministic fault plans for the simulator.
//
// Each backend gets a faultPolicy(req) that maps (backend, uploadId, ordinal,
// attempt) to a plan. Draws are hash-based, so the same seed produces the same
// faults regardless of scheduling.
//
// Plan kinds understood by Backend.sendChunk:
//   ok              normal write + normal latency
//   slowOk          normal write, 5x latency  (consumes window, resolves)
//   transient       5xx, definitely not persisted
//   throttled       429, definitely not persisted
//   slowCommit      persist first, then answer after an absurd delay
//   slowNoCommit    stall past the deadline, nothing persisted
//   corruptCommit   persist the wrong bytes
//   revoked         persist, then removed by a concurrent actor (409)
//   crashAfterCommit persist, then connection dies (ambiguous)
//
// "Definitely not persisted" faults are the only ones safe to treat as
// not-durable. Everything that may have written before the failure is
// ambiguous and must be retried, not dropped.

import { drawFor } from './random.mjs';

const FAST_FAULTS = ['transient', 'throttled'];
const AMBIGUOUS_FAULTS = ['slowCommit', 'slowNoCommit', 'revoked', 'crashAfterCommit', 'corruptCommit'];

/**
 * Layered policy so several kinds of trouble are visible in the same run:
 *   - every backend: small chance of fast, clean failure
 *   - slow backends: high chance of persisting-then-stalling
 *   - one designated "flaky" backend: occasional corruption / revocation
 */
export function makeFaultPolicy({ seed, faultRate = 0.12, slowRate = 0.5, corruptRate = 0.04, slow = {} }) {
  return (req) => {
    const { backend, uploadId, index, attempt } = req;
    // First attempt only occasionally fails; retries are mostly clean so the
    // batch actually converges.
    const baseRate = attempt === 1 ? faultRate : faultRate / 3;
    const roll = drawFor(seed, backend, uploadId, index, attempt, 'fault');
    if (roll >= baseRate) return { kind: 'ok' };

    const pick = drawFor(seed, backend, uploadId, index, attempt, 'pick');
    const isSlow = backend === slow.name;
    if (isSlow) {
      const r = drawFor(seed, backend, uploadId, index, attempt, 'slowpick');
      if (r < slowRate) {
        return r < slowRate / 2
          ? { kind: 'slowCommit', delayMs: slow.commitDelayMs }
          : { kind: 'slowNoCommit', delayMs: slow.stallMs };
      }
    }
    const cr = drawFor(seed, backend, uploadId, index, attempt, 'corrupt');
    if (cr < corruptRate) {
      return cr < corruptRate / 2
        ? { kind: 'corruptCommit' }
        : { kind: 'revoked' };
    }
    if (pick < 0.4) return { kind: FAST_FAULTS[Math.floor(pick * FAST_FAULTS.length / 0.4)] ?? 'transient' };
    if (pick < 0.6) return { kind: 'crashAfterCommit' };
    if (pick < 0.8) return { kind: 'slowNoCommit', delayMs: slow.stallMs ?? 120 };
    return { kind: 'throttled' };
  };
}
