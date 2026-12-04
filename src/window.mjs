// Fair FIFO counting window.
//
// Two accounting styles are built on it:
//   * per-request  — every send attempt takes a lease for its own lifetime.
//   * 'perConfirmation' — a lease is taken once per chunk and held across all
//     retries until that chunk is acknowledged. Slow backends therefore pin
//     quota longer, which is the whole point of the comparison.

export class Lease {
  #released = false;
  constructor(window, waitedMs, label = '', heldAtGrant = 0) {
    this.window = window;
    this.waitedMs = waitedMs;
    this.label = label;
    this.heldAtGrant = heldAtGrant;
  }
  get held() {
    return !this.#released;
  }
  release() {
    if (this.#released) return;
    this.#released = true;
    this.window._returnSlot();
  }
}

export class Window {
  #now;
  constructor({ limit, now = () => Date.now(), name = 'window' }) {
    if (!Number.isInteger(limit) || limit < 1) throw new RangeError('limit must be >= 1');
    this.name = name;
    this.limit = limit;
    this.#now = now;
    this.active = 0;
    this.maxActive = 0;
    this.queue = [];
    this.grants = 0;
    this.queuedGrants = 0;
    this.waitSamples = []; // ms spent queued, one per queued grant
    this.overlaps = []; // how full this window was when a backend stalled
    this.stallDepth = 0;
    this.maxStallOverlap = 0;
  }

  // Called by the agent while a slow send is in flight: records how many
  // other leases were held at the same moment. This is what "a slow backend
  // consumes the window" means numerically.
  observeStall(backendName) {
    this.stallDepth++;
    this.overlaps.push({ at: this.#now(), held: this.active, backend: backendName });
    this.maxStallOverlap = Math.max(this.maxStallOverlap, this.active);
  }

  endStall() {
    this.stallDepth--;
  }

  get available() {
    return this.limit - this.active;
  }

  acquire(label = '') {
    this.grants++;
    if (this.active < this.limit) {
      this.active++;
      this.maxActive = Math.max(this.maxActive, this.active);
      return Promise.resolve(new Lease(this, 0, label, this.active));
    }
    this.queuedGrants++;
    return new Promise((resolve) => {
      this.queue.push({ label, t0: this.#now(), resolve });
    });
  }

  _returnSlot() {
    const next = this.queue.shift();
    if (next) {
      // Hand the slot straight over; occupancy does not change.
      const waitedMs = this.#now() - next.t0;
      this.waitSamples.push(waitedMs);
      this.maxActive = Math.max(this.maxActive, this.active);
      next.resolve(new Lease(this, waitedMs, next.label, this.active));
      return;
    }
    this.active--;
  }

  stats() {
    const s = [...this.waitSamples].sort((a, b) => a - b);
    const at = (p) => (s.length ? s[Math.min(s.length - 1, Math.floor((s.length - 1) * p))] : 0);
    return {
      name: this.name,
      limit: this.limit,
      active: this.active,
      maxActive: this.maxActive,
      queued: this.queue.length,
      grants: this.grants,
      queuedGrants: this.queuedGrants,
      waitP50: at(0.5),
      waitP90: at(0.9),
      waitMax: s.length ? s[s.length - 1] : 0,
      waitTotal: s.reduce((a, b) => a + b, 0),
      maxStallOverlap: this.maxStallOverlap,
      stalls: this.overlaps.length,
    };
  }
}
