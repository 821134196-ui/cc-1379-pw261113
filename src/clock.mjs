// Virtual clock so large concurrent batches run deterministically and fast.
// Timers fire in (dueTime, insertionOrder) order; ties broken deterministically.

const CANCELLED = Symbol('cancelled');

export class Clock {
  #now = 0;
  #seq = 0;
  #timers = [];
  #seed;

  constructor({ seed = 0x2545f491 } = {}) {
    this.#seed = seed >>> 0;
  }

  now() {
    return this.#now;
  }

  random() {
    // xorshift32 — deterministic, good enough for schedule jitter.
    let x = this.#seed;
    x ^= x << 13;
    x >>>= 0;
    x ^= x >> 17;
    x ^= x << 5;
    x >>>= 0;
    this.#seed = x;
    return x / 0x100000000;
  }

  sleep(ms) {
    if (!(ms > 0)) return Promise.resolve();
    return new Promise((resolve) => {
      this.#timers.push({ due: this.#now + ms, seq: this.#seq++, resolve });
    });
  }

  // Cancellable timer, for deadlines that must not linger after an early
  // answer. Resolves with CANCELLED if cancelled.
  timeout(ms) {
    const rec = { due: this.#now + ms, seq: this.#seq++, cancelled: false, resolve: null };
    const promise = new Promise((resolve) => {
      rec.resolve = resolve;
    });
    this.#timers.push(rec);
    return {
      promise,
      cancel: () => {
        if (rec.cancelled) return;
        rec.cancelled = true;
        // Only splice while it is still queued. If it already fired, indexOf
        // is -1 and splice(-1, 1) would silently delete the *last* timer —
        // some other request's in-flight sleep — stalling the batch.
        const i = this.#timers.indexOf(rec);
        if (i !== -1) this.#timers.splice(i, 1);
        rec.resolve(CANCELLED);
      },
    };
  }

  static get CANCELLED() {
    return CANCELLED;
  }

  _fire(timer) {
    if (timer.due > this.#now) this.#now = timer.due;
    timer.resolve();
  }

  // Drive the clock until `promise` settles: fire due timers, then yield so
  // the woken continuations can run and schedule more timers. Throws if the
  // promise is still pending with nothing left to fire (a hung request).
  async drive(promise, { maxSteps = 1e7 } = {}) {
    let settled = false;
    let failure = null;
    promise.then(
      () => {
        settled = true;
      },
      (e) => {
        settled = true;
        failure = e;
      },
    );
    // A pending task may need several microtask/IO turns to schedule its
    // next timer, especially with a whole batch in flight. Give idle turns
    // a bounded budget before calling it a stall.
    let idleTurns = 0;
    for (let steps = 0; !settled; steps++) {
      if (steps > maxSteps) throw new Error('clock drive exceeded max steps');
      if (this.#timers.length) {
        idleTurns = 0;
        this.#timers.sort((a, b) => a.due - b.due || a.seq - b.seq);
        this._fire(this.#timers.shift());
      } else if (++idleTurns > 64) {
        // Nothing left to fire and the batch still has an unresolved send:
        // report it rather than spin forever. The stalled request is the
        // real failure, not the clock.
        throw new Error(
          `clock stalled at t=${this.#now}: a pending task scheduled no timer (unresolved send)`,
        );
      }
      await new Promise((r) => setImmediate(r));
    }
    if (failure) throw failure;
    return promise;
  }

  // Fire every outstanding timer (late backend answers included) after a
  // batch has settled, so the store is quiescent before it is inspected.
  async settle() {
    for (let steps = 0; this.#timers.length; steps++) {
      if (steps > 1e6) throw new Error('clock settle exceeded max steps');
      this.#timers.sort((a, b) => a.due - b.due || a.seq - b.seq);
      this._fire(this.#timers.shift());
      await new Promise((r) => setImmediate(r));
    }
    await new Promise((r) => setImmediate(r));
    return this.#now;
  }
}
