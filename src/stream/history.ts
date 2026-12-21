import { BoilStreamSnapshotConsumer } from "boilstream-consumer/live";
import { createLiveHistoryCoverage, type LiveConsumerOptions, type LiveCursor, type ReplayCursor, type SnapshotConsumerOptions, type SubscriptionOptions } from "boilstream-consumer";
import type { Table, ExtractionOptions } from "@uwdata/flechette";
import { sameValue } from "../chat/validation";

// The SDK scatters the first retry and respects server hints. Continuous
// readers must declare a budget so the recovery wrapper can distinguish them.
export function streamRetry() {
  return { maxRetries: 8, retryMinMs: 500 };
}

export type ConsumerFactory = (
  url: string,
  options: SubscriptionOptions & { onTransportExhausted?: () => void },
) => {
  run(): Promise<void>;
  close(): void;
  compareCoverage?(
    history: ReplayCursor,
    live: readonly LiveCursor[],
  ): Promise<boolean[]>;
};
export type BoundReader = NonNullable<LiveConsumerOptions["getBinding"]>;
export type Access =
  | Pick<SnapshotConsumerOptions, "fetch" | "getToken" | "ownerRouting">
  | {
      getBinding: BoundReader;
      getToken?: never;
      ownerRouting: { allowedOrigins: readonly string[] };
    };

/** Live and history have distinct cursors. Raw coverage requires exact events;
 * governed coverage replaces the old policy view. Failed staging never replaces UI.
 */
export interface HistoryProjection<E, I, S> {
  fork(): S;
  clear(): void;
  apply(events: readonly E[]): readonly I[];
  applyBatches(batches: Iterable<readonly E[]>): readonly I[];
  hasEvent(event: E): boolean;
}
/** Pure installation preparation for a complete snapshot. Coverage is already
 * resolved by the SDK; this function grants no authority and performs no I/O.
 * Retain original batch markers/payloads, but fold their event references once.
 * Failure leaves the snapshot and current view unchanged. Limited history pages
 * need their own verified source-key coverage before using this whole-view seam.
 */
function reconcileSnapshot<E, I, S extends HistoryProjection<E, I, S>>(
  snapshot: S,
  overlays: ReadonlyMap<LiveCursor, readonly E[]>,
  included: (cursor: LiveCursor, events: readonly E[]) => boolean,
  eventBytes: (event: E) => number,
) {
  const remaining = new Map<LiveCursor, readonly E[]>();
  let count = 0,
    bytes = 0;
  for (const [cursor, events] of overlays) {
    if (included(cursor, events)) continue;
    remaining.set(cursor, events);
    count += events.length;
    for (const event of events) {
      bytes += eventBytes(event);
    }
  }
  const active = snapshot.fork();
  if (count) active.applyBatches(remaining.values());
  return { active, remaining, events: count, bytes };
}
export type OverlayBounds = { events: number; bytes: number };
export class SnapshotHistory<E, I, S extends HistoryProjection<E, I, S>> {
  private base: S;
  protected active: S;
  private overlays = new Map<LiveCursor, readonly E[]>();
  private overlayEvents = 0;
  private overlayBytes = 0;
  private readonly bounds: OverlayBounds;
  private history?: AbortController;
  private generation = 0;
  cursor?: LiveCursor;
  historyCursor?: ReplayCursor;
  pendingHistory = false;
  historyFailed = false;
  constructor(
    base: S,
    private readonly decode: (table: Table) => readonly E[],
    private readonly extraction: ExtractionOptions,
    private readonly eventBytes: (event: E) => number,
    bounds: Partial<OverlayBounds> = {},
  ) {
    this.bounds = { events: 50000, bytes: 32 * 1024 * 1024, ...bounds };
    if (
      Object.values(this.bounds).some((n) => !Number.isSafeInteger(n) || n < 1)
    )
      throw Error("Invalid overlay bound");
    this.base = base;
    this.active = base.fork();
  }
  private clearOverlays() {
    this.overlays.clear();
    this.overlayEvents = 0;
    this.overlayBytes = 0;
  }
  discard() {
    this.history?.abort();
    this.history = undefined;
    this.pendingHistory = false;
  }
  invalidate() {
    this.discard();
    this.cursor = undefined;
    this.historyCursor = undefined;
  }
  clear() {
    this.generation++;
    this.invalidate();
    this.active.clear();
    this.base.clear();
    this.clearOverlays();
    this.historyFailed = false;
  }
  subscribe(
    liveUrl: string,
    access: Access,
    signal: AbortSignal,
    changed: (incoming: readonly I[]) => void,
    failed: (error: unknown) => void,
    factory: ConsumerFactory = (url, options) =>
      new BoilStreamSnapshotConsumer(url, options),
    liveOnly = false,
    retainDisplay = false,
  ): LiveConsumerOptions & { mode: "live"; onTransportExhausted(): void } {
    if (!liveOnly && !access.getToken)
      throw Error("History requires account access");
    this.discard();
    const generation = ++this.generation;
    let governedLive = false;
    const current = () => !signal.aborted && generation === this.generation;
    signal.addEventListener(
      "abort",
      () => {
        if (generation === this.generation) this.discard();
      },
      { once: true },
    );
    const startHistory = async (
      attempt: AbortController,
      markSnapshotApplied?: () => void,
    ) => {
      // The same lifetime covers the queued start, staged rows and comparison.
      // Cancellation before this microtask runs must not open a new request.
      const valid = () => current() && !attempt.signal.aborted;
      if (!valid() || !access.getToken) return;
      let staged: S | undefined;
      try {
        const url = new URL(liveUrl);
        if (url.pathname !== "/stream/v3")
          throw Error("Typed live endpoint required");
        url.pathname = "/stream/snapshot";
        const consumer = factory(url.href, {
          ...access,
          onTransportLost: undefined, // Independent history cannot retire a live writer.
          mode: "snapshot",
          format: "binary",
          arrowOptions: this.extraction,
          maxRetries: 3,
          ioTimeoutMs: 60000,
          onSnapshotStart: (context) => {
            if (!valid()) return;
            if ((context.governed === true) !== governedLive)
              throw Error("History and live admission modes differ");
            staged = this.base.fork();
            if (governedLive) staged.clear();
          },
          onSnapshot: (table) => {
            if (!valid()) return;
            if (!staged) throw Error("No typed snapshot");
            staged.apply(this.decode(table));
          },
          onSnapshotComplete: (cursor, context) => {
            if (!valid()) return;
            if (!staged || !context.liveIdentity)
              throw Error("Missing typed history coverage");
            if ((context.governed === true) !== governedLive)
              throw Error("History and live admission modes differ");
            const candidate = staged;
            const install = (
              privateCoverage?: ReadonlyMap<LiveCursor, boolean>,
            ) => {
              // Live delivery and login changes may occur while finite coverage awaits.
              if (!valid() || staged !== candidate) return;
              const covered = privateCoverage
                ? undefined
                : createLiveHistoryCoverage(cursor, context.liveIdentity!);
              const reconciled = reconcileSnapshot(
                candidate,
                this.overlays,
                (liveCursor, events) => {
                  // Missing entries arrived after comparison started and survive.
                  if (privateCoverage)
                    return privateCoverage.get(liveCursor) === true;
                  let included = false,
                    differentIncarnation = false;
                  try {
                    included = covered!(liveCursor);
                  } catch {
                    differentIncarnation = true;
                  }
                  const exact = events.every((event) =>
                    candidate.hasEvent(event),
                  );
                  if (included && !exact)
                    throw Error("History coverage omitted accepted events");
                  return included || (differentIncarnation && exact);
                },
                this.eventBytes,
              );
              this.base = candidate;
              this.active = reconciled.active;
              this.overlays = reconciled.remaining;
              this.overlayEvents = reconciled.events;
              this.overlayBytes = reconciled.bytes;
              this.historyCursor = cursor;
              this.pendingHistory = false;
              this.historyFailed = false;
              staged = undefined;
              this.discard();
              changed([]);
              if (current()) markSnapshotApplied?.();
            };
            if (!governedLive) return install();
            if (!consumer.compareCoverage)
              throw Error("Governed coverage transport unavailable");
            const markers = [...this.overlays.keys()];
            return consumer.compareCoverage(cursor, markers).then((covered) => {
              if (
                covered.length !== markers.length ||
                covered.some((value) => typeof value !== "boolean")
              )
                throw Error("Invalid private coverage result");
              install(
                new Map(
                  markers.map((marker, index) => [marker, covered[index]]),
                ),
              );
            });
          },
          onSnapshotDiscard: () => {
            staged = undefined;
          },
          onRefreshRequired: () => {
            if (!valid()) return;
            this.historyFailed = true;
            this.historyCursor = undefined;
            this.discard();
            changed([]);
          },
        });
        attempt.signal.addEventListener(
          "abort",
          () => {
            staged = undefined;
            consumer.close();
          },
          { once: true },
        );
        await consumer.run();
      } catch (error) {
        if (valid()) {
          this.historyFailed = true;
          failed(error);
        }
      } finally {
        if (valid()) {
          this.discard();
          this.historyFailed = true;
          changed([]);
        }
      }
    };
    return {
      ...access,
      mode: "live",
      format: "binary",
      arrowOptions: this.extraction,
      cursor: liveOnly ? undefined : this.cursor,
      ...streamRetry(),
      ioTimeoutMs: 60000,
      onTransportExhausted: () => {
        if (!current()) return;
        this.invalidate();
        if (liveOnly || governedLive) {
          governedLive = false;
          this.base.clear();
          if (!retainDisplay) this.active.clear();
          this.clearOverlays();
        }
        this.pendingHistory = true;
        changed([]);
      },
      onLiveStart: (context) => {
        if (!current()) return;
        this.discard();
        const nextGoverned = context.cursor.startsWith("g1i.");
        if (liveOnly || governedLive || nextGoverned) {
          // Opaque identities cannot prove unchanged admission across connections.
          // Always drop authority. A local chat pane can retain rendered rows.
          this.base.clear();
          if (!retainDisplay) this.active.clear();
          this.clearOverlays();
          this.cursor = undefined;
          this.historyCursor = undefined;
        }
        governedLive = nextGoverned;
        // A live-only reader never opens a snapshot for chat history.
        if (liveOnly) {
          governedLive = nextGoverned && !context.historyIncluded;
          this.historyFailed = !governedLive;
          changed([]);
          if (!governedLive) throw Error("Governed live admission required");
          return;
        }
        const attempt = new AbortController();
        this.history = attempt;
        this.pendingHistory = true;
        this.historyFailed = false;
        changed([]);
        // Never await a history request inside the SDK's live readiness callback.
        queueMicrotask(() => {
          void startHistory(attempt, context.markSnapshotApplied);
        });
      },
      onBatch: (table, cursor) => {
        if (!current()) return;
        if (liveOnly && !governedLive) throw Error("Missing live admission");
        const events = this.decode(table);
        const previous = this.overlays.get(cursor);
        if (previous && !sameValue(previous, events))
          throw Error("Conflicting live batch");
        const extraEvents = previous ? 0 : events.length;
        const extraBytes = previous
          ? 0
          : events.reduce((n, event) => n + this.eventBytes(event), 0);
        if (
          (!previous && this.overlays.size >= 2048) ||
          this.overlayEvents + extraEvents > this.bounds.events ||
          this.overlayBytes + extraBytes > this.bounds.bytes
        )
          throw Error("Live overlay limit; refresh history");
        const next = this.active.fork();
        const incoming = next.apply(events);
        this.active = next;
        this.overlays.set(cursor, events);
        this.overlayEvents += extraEvents;
        this.overlayBytes += extraBytes;
        this.cursor = cursor;
        changed(incoming);
      },
      onRefreshRequired: () => {
        if (!current()) return;
        this.invalidate();
        if (governedLive) {
          if (liveOnly) governedLive = false;
          this.base.clear();
          if (!retainDisplay) this.active.clear();
          this.clearOverlays();
          changed([]);
        }
        this.historyFailed = true;
        failed(Error("historyRefresh"));
      },
    };
  }
}
