export type Usage = Readonly<{ events: number; bytes: number }>;

/** Workspace-wide decoded payload accounting. Sharing a view across an await
 * pins its reservation, not another copy. This does not estimate JS heap size. */
export class HistoryBudget {
  private total: Usage = { events: 0, bytes: 0 };
  private holds = new Map<Usage, number>();
  constructor(
    private readonly limit: Usage = {
      events: 100_000,
      bytes: 64 * 1024 * 1024,
    },
  ) {
    if (
      ![limit.events, limit.bytes].every(
        (n) => Number.isSafeInteger(n) && n > 0,
      )
    )
      throw Error("Invalid history capacity");
  }
  get usage() {
    return this.total;
  }
  /** Swap only after checking capacity. A pinned old page stays charged until
   * its final user releases it, even after its channel or session is removed. */
  reserve(next: Usage, previous?: Usage) {
    const freed =
      previous && this.holds.get(previous) === 1 ? previous : undefined;
    const events = this.total.events - (freed?.events ?? 0) + next.events;
    const bytes = this.total.bytes - (freed?.bytes ?? 0) + next.bytes;
    if (events > this.limit.events || bytes > this.limit.bytes)
      throw Error("Workspace history capacity");
    this.release(previous);
    const reservation = { ...next };
    this.holds.set(reservation, 1);
    this.total = { events, bytes };
    return reservation;
  }
  pin(view?: Usage) {
    if (view) {
      const count = this.holds.get(view);
      if (!count) throw Error("Unknown history reservation");
      this.holds.set(view, count + 1);
    }
    return view;
  }
  release(view?: Usage) {
    if (!view) return;
    const count = this.holds.get(view);
    if (!count) throw Error("Unknown history reservation");
    if (count > 1) this.holds.set(view, count - 1);
    else {
      this.holds.delete(view);
      this.total = {
        events: this.total.events - view.events,
        bytes: this.total.bytes - view.bytes,
      };
    }
  }
}
