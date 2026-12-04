# local-upload-proxy

A local upload proxy that splits a file into chunks, uploads them concurrently
through a shared send window, survives slow/unreliable zone-group backends,
and submits the business upload only after every chunk is acknowledged. It is
a simulator plus a comparison harness: the same concurrent batch of uploads
runs under three window policies and the output checks content completeness
and the wait distribution.

Zero dependencies. Node >= 18.

## Run

```bash
node demo.mjs            # same batch under all variants + pass/fail
node demo.mjs --tests    # verification suite first, then the comparison
node demo.mjs --uploads 12 --chunks 20 --bytes 64 --window 4 --fault 0.3
node demo.mjs --seed 99 --json
```

`demo.mjs` exits non-zero unless every variant produces byte-identical
content (per-file digest == source digest, ordinals contiguous, exactly one
business submit per upload).

## What the invariants are

The interesting cases are all about the difference between *"the backend said
yes"*, *"the backend definitely did not persist"*, and *"we do not know"*.

1. **A chunk is confirmed only on a 2xx ack with a matching content signature.**
   The signature is the proxy's own hash of the bytes it meant to send, not
   something the backend derives. An ack that reports different bytes is a
   conflict, not a success.

2. **Unconfirmed is never "absent".** A timeout, an abandoned request, a
   connection drop after commit or a 409 revoke are *ambiguous*: the bytes may
   exist. They are retried from the same ordinal with the same content. The
   retry is idempotent because the write is keyed by `(uploadId, ordinal)` and
   the backend rejects a different body at the same ordinal instead of
   overwriting it.

3. **Repair deletes by signature, never blind.** If a sibling in the group
   already holds different bytes at that ordinal (a selection switch raced a
   late ack), the proxy removes exactly those bytes via `discard(signature)`
   and rewrites. It will refuse to remove bytes it did not prove wrong.

4. **Switching is only within one zone group.** All backends in a session
   share a `ZoneGroup`. Constructing an agent from mixed groups throws
   `GroupViolationError`.

5. **Selection closes at submission.** The session phases are
   `uploading -> completing -> submitting -> committed`. `selectBackend()` is
   legal while uploading and at the start of completing (via an optional
   `finalBackendSelector`, the last moment the proxy may move the pinned
   replica). From `submitting` on it throws `SubmitLockedError`. The business
   submission carries a version; a second submit for the same version is
   rejected as `version-exists`, and a timed-out-but-landed submit is accepted
   as already committed rather than duplicated.

## Window policies compared

All variants run the same files, same seed, same fault stream, same deadline,
and one slow backend. Only lease accounting differs.

| variant | lease | capacity |
|---|---|---|
| `exclusive-perRequest` | one per attempt, released at deadline/settle | `windowLimit` **per upload** (N uploads × limit) |
| `shared-perRequest` | one per attempt, shared by the whole batch | `windowLimit` **total** |
| `shared-progress` | one per *chunk*, held across retries until that chunk is acknowledged | `windowLimit` **total** |

The point of the two shared variants: a slow backend consumes window time
either way. What differs is whether an unconfirmed chunk keeps its slot.

- `perRequest` returns the slot at the deadline, so the queue keeps moving even
  though the chunk is still unconfirmed. Ambiguity is paid for on the retry
  path, not in window occupancy.
- `progress` keeps the slot until confirmation. That is the conservative
  accounting — capacity tracks chunks actually made durable — but one stalled
  chunk pins a slot and everyone behind it waits. The `shared-progress` run
  shows fewer grants for the same attempts, higher p50/p90/max queue wait, and
  a longer wall clock; content is still identical.

The `stall` column is the peak number of leases held at the moment a send
exceeded its deadline. It is near the limit when stalled requests really were
occupying the window, and 1 under the per-upload variant (one window per file
is weakly contended).

### Reading the output

```
variant                                        files   ok  sends retries ambig repairs  ok?  wall ms maxAct stall  waitP50  waitP90  waitMax
exclusive: 1 window per upload [10w x4]           10  yes    148      28    11       1  yes    605.6      1     1        0        0        0
shared window: 1 lease per request [1w x4]        10  yes    148      28    11       1  yes    836.6      4     4   20.9ms   30.7ms   39.0ms
shared window: quota by confirmation [1w x4]      10  yes    148      28    11       1  yes    915.9      4     4   31.6ms   44.7ms   55.0ms
```

Same `sends`/`retries`/`ambig` across variants means the fault stream was
identical; differences are purely scheduling. `wait*` is the pooled
queue-wait distribution over all grants that had to queue.

## Layout

| file | role |
|---|---|
| `src/upload-agent.mjs` | session phases, ordinal-ordered scheduling, retries, signature checks, submit lock |
| `src/window.mjs` | FIFO counting window + lease types |
| `src/backend.mjs` | `ZoneGroup`, append-only replica with conflict detection, `complete`/`submit` |
| `src/clock.mjs` | deterministic virtual clock with cancellable deadlines |
| `src/fault-policy.mjs` | hash-based fault plans (see below) |
| `src/simulator.mjs` | the batch runner and variant list |
| `src/report.mjs` | tables |
| `demo.mjs` | CLI |
| `test/verify.mjs` | property tests |

## Faults exercised

Per `(backend, upload, ordinal, attempt)` draw:

- `transient` / `throttled` — definitely not persisted; safe to retry.
- `slowCommit` — persist, then answer after the deadline. The proxy abandons
  the answer but **must not treat the chunk as absent**; the next attempt
  dedups against the durable copy.
- `slowNoCommit` — stall past the deadline, nothing persisted.
- `crashAfterCommit` — persist, then the connection dies. Ambiguous.
- `revoked` — persist, then a concurrent actor removes the replica (409).
  Ambiguous.
- `corruptCommit` — persist the wrong bytes; caught by signature compare and
  repaired with a signature-scoped discard.

## Bugs found while building this

- `Clock.timeout().cancel()` after the timer had already fired did
  `splice(indexOf(rec), 1)` with `indexOf === -1`, which removes the **last**
  array element — silently cancelling another request's in-flight sleep and
  stalling the whole batch. Fixed by only splicing when still queued.
- The deadline race originally left a fired timer per attempt in the clock,
  so `settle()` grew unboundedly. Replaced with cancellable timers.

## Verification

`node demo.mjs --tests` runs:

1. ambiguous commit is retried and dedups against durable bytes;
2. no backend switch after `submit`; duplicate submit is `version-exists`;
3. mixed-group agent construction throws;
4. corruption is repaired by signature, not blind delete;
5. conflicting writers at one ordinal do not overwrite;
6. per-request leases never leak (active == 0 at the end);
7. progress quota is held across retries and stalls a second upload behind a
   slow chunk;
8. all variants complete all files with matching digests and contiguous
   ordinals, one submit each;
9. exclusive capacity > shared capacity but identical content;
10. the scenario actually produces ambiguous outcomes.

## Assumptions I could not verify

- A zone group really is strongly consistent for append-at-ordinal writes:
  a 2xx ack from one replica is visible as already-present to another replica
  in the group. The simulator models this; a real backend that shards writes
  per replica would need a group-level coordinator instead.
- The business submission is idempotent per `version` across replicas. The
  simulator enforces it; the real API contract needs confirming.
