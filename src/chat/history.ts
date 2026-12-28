import { attachmentLimits } from "./attachment-limits";
import { HistoryBudget, type Usage } from "./history-budget";
import type { Message, Person } from "../model";
import { chatExtractionOptions, decodeChatTable } from "./codec";
import { TypedConversation, residentLimit } from "./conversation";
import type { Attachment, ChatEvent, TopicScope } from "./schema";
import { eventPayloadBytes, sameValue } from "./validation";
import { SnapshotHistory, streamRetry } from "../stream/history";
import type { LiveConsumerOptions, SnapshotConsumerOptions } from "boilstream-consumer";
import { AccountError, type NativeStreamReference } from "../account/api";
import { decodeHistoryPage, type HistoryKey, type HistoryReceipt, type HistoryPayload } from "./page";
export type PageOptions = {
  signal: AbortSignal;
  limit: 20 | typeof residentLimit;
};
export type HistoryPageReader = (
  stream: NativeStreamReference,
  before: HistoryKey | undefined,
  signal: AbortSignal,
  after?: HistoryKey,
  limit?: PageOptions["limit"],
  localView?: string,
  preview?: (bytes: Uint8Array) => void,
) => Promise<HistoryPayload>;
export type HistoryStore = {
  preview?(): Promise<Uint8Array | undefined>;
  browser?: boolean;
  readonly savedOwner?: string;
  reference(
    response: Response,
    writeFailed?: () => void,
    request?: RequestInit,
  ): NativeStreamReference | undefined;
  resume(signal: AbortSignal): Promise<string | undefined>;
  read: HistoryPageReader;
  uploadAttachment?(
    stream: NativeStreamReference,
    catalog: string,
    file: File,
  ): Promise<string>;
  saveAttachment?(
    stream: NativeStreamReference,
    file: Attachment,
  ): Promise<void>;
  append(
    stream: NativeStreamReference,
    bytes: Uint8Array,
    cursor: string,
  ): Promise<void>;
};
type HistoryAccess = Pick<
  SnapshotConsumerOptions,
  "fetch" | "getToken" | "ownerRouting"
>;

/** Chat projection over the shared SDK snapshot/live reconciliation. */
export class TypedHistory extends SnapshotHistory<
  ChatEvent,
  Message,
  TypedConversation
> {
  get widgetRows(){return this.active.snapshotRows();}
  private resident?: Usage;
  // A live echo alone does not establish that DuckDB has saved a message.
  private pageIds?: Set<string>;
  pageContains(id: string) { return this.pageIds?.has(id) === true; }
  isDeleted(id: string) {
    return this.active.isDeleted(id);
  }
  hasReceivedCreation(message: string, event: string, actor: string) {
    // The portable projection only proves creations retained in this view.
    // A page containing the same message ID alone is insufficient.
    return this.active.hasCreation(message, event, actor);
  }
  hasMessageEvidence(id: string) {
    return this.active.hasMessageEvidence(id);
  }
  private install(next: TypedConversation, events?: readonly ChatEvent[]) {
    if (this.persistent) {
      // Count a shared live row once. A tail kept outside the current scroll
      // window must still fit in the workspace budget.
      const usage = next.usage;
      const tail = events ? this.remember(events) : this.live;
      for (const [id, event] of tail) {
        if (next.containsId(id)) continue;
        usage.events++;
        usage.bytes += eventPayloadBytes(event);
      }
      this.resident = this.budget.reserve(usage, this.resident);
      this.live = tail;
    }
    this.active = next;
  }
  private pageEpoch = 0;
  private persistent = false;
  get localOnly() {
    return this.pageSource?.signal.aborted === true;
  }
  get pendingAdmission() {
    return this.persistent && (!this.pageSource || this.localOnly);
  }
  private nativeView?: string;
  private previewView?: string;
  // Only ids are held across a same-owner replacement. The old projection
  // stays visible, but is never a source of rows for the next policy view.
  private previousIds?: Set<string>;
  private get canPage() {
    return (
      !!this.pageSource &&
      !this.previousIds &&
      (!this.localOnly || (!this.pageSource.browser && !!this.nativeView))
    );
  }

  private pageSource?: {
    read: HistoryPageReader;
    browser?: boolean;
    uploadAttachment?: HistoryStore["uploadAttachment"];
    saveAttachment?: HistoryStore["saveAttachment"];
    stream: NativeStreamReference;
    signal: AbortSignal;
  };
  get canUploadAttachments() {
    return (
      !!this.pageSource?.uploadAttachment && !this.pageSource.signal.aborted
    );
  }
  async uploadAttachments(files: readonly File[]): Promise<Attachment[]> {
    const source = this.pageSource;
    if (
      !source?.uploadAttachment ||
      files.length > attachmentLimits.count ||
      files.some((f) => !f.size || f.size > attachmentLimits.fileBytes) ||
      files.reduce((total, file) => total + file.size, 0) >
        attachmentLimits.totalBytes
    )
      throw Error("attachmentUnavailable");
    const result: Attachment[] = [];
    for (const file of files) {
      source.signal.throwIfAborted();
      const id = await source.uploadAttachment(
        source.stream,
        this.scope.workspaceId,
        file,
      );
      if (source !== this.pageSource || source.signal.aborted)
        throw Error("attachmentUnavailable");
      result.push({
        attachment_id: id,
        storage_ref: "asset:" + id,
        name: file.name,
        mime_type: file.type || "application/octet-stream",
        size_bytes: BigInt(file.size),
        duration_ms: null,
        width: null,
        height: null,
        thumbnail_ref: null,
      });
    }
    return result;
  }
  async saveAttachment(message: string, event: string, asset: string) {
    const source = this.pageSource;
    const current = this.list().find((m) => m.message_id === message)?.source;
    const file = current?.attachments.find((a) => a.attachment_id === asset);
    if (
      !source?.saveAttachment ||
      source.signal.aborted ||
      this.previousIds?.has(event) ||
      current?.event_id !== event ||
      !file ||
      file.storage_ref !== "asset:" + asset ||
      file.size_bytes < 1n ||
      file.size_bytes > BigInt(attachmentLimits.fileBytes)
    )
      throw Error("attachmentUnavailable");
    return source.saveAttachment(source.stream, file);
  }
  get canLoadOlder() {
    return this.canPage && !!this.active.window?.older;
  }
  get canLoadNewer() {
    return this.canPage && !!this.active.window?.newer;
  }
  loadOlder(options?: PageOptions) {
    return this.navigate("older", options);
  }
  loadNewer(options?: PageOptions) {
    return this.navigate("newer", options);
  }
  loadLatest() {
    return this.navigate("latest");
  }
  private async navigate(
    direction: "older" | "newer" | "latest",
    options?: PageOptions,
  ) {
    const source = this.pageSource;
    const window = this.active.window;
    if (
      !source ||
      !this.canPage ||
      !window ||
      this.pendingHistory ||
      !(direction === "older" ? window.older : window.newer)
    )
      return false;
    const key =
      direction === "older"
        ? window.first
        : direction === "newer"
          ? window.last
          : undefined;
    const boundary = key && {
      micros: key.occurred_at.toString(),
      message: key.message_id!,
    };
    if (direction !== "latest" && !boundary) return false;
    const local = this.localOnly;
    const lifetime = local ? undefined : source.signal;
    await this.loadPage(
      source.read,
      source.stream,
      AbortSignal.any([
        ...(lifetime ? [lifetime] : []),
        ...(options ? [options.signal] : []),
      ]),
      direction === "older" ? boundary : undefined,
      direction === "newer" ? boundary : undefined,
      options?.limit ??
        (source.browser && direction === "latest" ? residentLimit : undefined),
      local ? this.nativeView : undefined,
    );
    return true;
  }
  private nativeStop?: AbortController;
  private pageRequest?: {
    key: string;
    forward: boolean;
    controller: AbortController;
    promise: Promise<HistoryReceipt>;
  };
  constructor(
    readonly scope: TopicScope,
    profile?: (id: string) => Person | undefined,
    private readonly budget = new HistoryBudget(),
  ) {
    super(
      new TypedConversation(scope, {}, profile),
      (table) => decodeChatTable(table, scope),
      chatExtractionOptions,
      eventPayloadBytes,
    );
  }
  restorePreview(bytes: Uint8Array) {
    if (this.active.usage.events || this.nativeView || this.historyFailed ||
        (this.pageSource && !this.pendingHistory)) return false;
    this.persistent = true;
    this.foldPage(bytes,true,true);
    return true;
  }
  get rows() {
    return this.active.rows;
  }
  get truncated() {
    return this.active.truncated;
  }
  get missingContext() {
    return this.active.missingContext;
  }
  snapshotRows() {
    return this.active.snapshotRows();
  }
  list() {
    return this.active.list();
  }
  reactions() {
    return this.active.reactions();
  }
  get logicalClock() {
    return this.active.logicalClock;
  }
  clockFor(messageId: string) {
    return this.active.clockFor(messageId);
  }
  // V3 never issues a durable replay cut. The bounded Quack page is the
  // only source of verified history. Keep recent live events across page
  // replacements so a slower read cannot erase an intervening edit or post.
  private live = new Map<string, ChatEvent>();
  private remember(events: readonly ChatEvent[]) {
    const tail = new Map(this.live);
    for (const event of events) {
      const previous = tail.get(event.event_id);
      if (previous && !sameValue(previous, event))
        throw Error("Conflicting live event");
      tail.set(event.event_id, event);
    }
    while (tail.size > 2048) tail.delete(tail.keys().next().value!);
    return tail;
  }

  persistentSubscription(
    store: HistoryStore,
    liveUrl: string,
    access: HistoryAccess,
    signal: AbortSignal,
    changed: (incoming: readonly Message[], latestPage?: boolean) => void,
    failed: (error: unknown) => void,
  ): { url: string; options: LiveConsumerOptions & { mode: "live" } } {
    if (new URL(liveUrl).pathname !== "/stream/v3")
      throw Error("Typed live endpoint required");
    this.detach();
    this.persistent = true;
    let epoch = this.pageEpoch;
    let selected: NativeStreamReference | undefined;
    let connection: AbortSignal | undefined;
    let persist: ((bytes: Uint8Array, marker: string) => void) | undefined;
    const current = () => !signal.aborted && epoch === this.pageEpoch;
    signal.addEventListener(
      "abort",
      () => {
        if (epoch === this.pageEpoch) this.clear();
      },
      { once: true },
    );
    // Begin a read of the already authorized conversation independently
    // of SDK discovery, live setup and the serialized remote page queue.
    // liveUrl is a discovery seed. The disk page belongs to the authorized
    // account and channel, not to whichever server handled discovery.
    let allowPreview = true;
    if (store.preview && !store.browser && !this.active.usage.events) {
      const preview = store.preview();
      void preview
        .then((bytes) => {
          if (
            !bytes ||
            !current() ||
            this.previousIds ||
            !allowPreview ||
            (this.pageSource && !this.pendingHistory)
          )
            return;
          this.foldPage(bytes, true, true);
          changed([]);
        })
        .catch(() => {
          /* An optional local miss never delays live setup. */
        });
    }
    const fetcher = access.fetch ?? globalThis.fetch;
    return {
      url: liveUrl,
      options: {
        ...access,
        mode: "live",
        format: "binary",
        arrowOptions: chatExtractionOptions,
        ...streamRetry(),
        ioTimeoutMs: 60000,
        fetch: async (input, init) => {
          const requested = new URL(
            input instanceof Request ? input.url : String(input),
          );
          if (requested.pathname === "/stream/snapshot")
            throw Error("Unexpected chat snapshot");
          if (requested.pathname !== "/stream/v3") return fetcher(input, init);
          if (!current())
            throw new DOMException("Channel retired", "AbortError");
          // A route change retires the transport, not the locally admitted
          // audience. Only a new policy view or explicit denial can retire it.
          this.detach();
          epoch = this.pageEpoch;
          selected = undefined;
          persist = undefined;
          const stop = new AbortController();
          this.nativeStop = stop;
          const lifetime = AbortSignal.any([
            signal,
            stop.signal,
            ...(init?.signal ? [init.signal] : []),
          ]);
          connection = lifetime;
          changed([]);
          const response = await fetcher(input, { ...init, signal: lifetime });
          lifetime.throwIfAborted();
          if (response.status === 200) {
            selected = store.reference(
              response,
              () => {
                if (current() && connection === lifetime && !lifetime.aborted)
                  failed(Error("history-cache-write-failed"));
              },
              init,
            );

            lifetime.addEventListener(
              "abort",
              () => {
                if (this.nativeStop !== stop || !current()) return;
                this.detach();
                epoch = this.pageEpoch;
                changed([]);
              },
              { once: true },
            );
          }
          return response;
        },
        onLiveStart: (context) => {
          if (!current() || context.signal.aborted) return;
          const stream = selected,
            lifetime = connection;
          if (
            !stream ||
            !lifetime ||
            lifetime.aborted ||
            context.historyIncluded ||
            !context.cursor.startsWith("g1i.")
          )
            throw Error("Governed live admission required");
          this.previousIds = this.active.usage.events
            ? new Set(
                Array.from(this.active.retainedEvents(), (e) => e.event_id),
              )
            : undefined;
          this.live.clear();
          this.historyFailed = false;
          this.pageSource = {
            read: store.read,
            browser: store.browser,
            saveAttachment: store.saveAttachment,
            uploadAttachment: store.uploadAttachment,
            stream,
            signal: lifetime,
          };
          const valid = () =>
            current() && connection === lifetime && !lifetime.aborted;
          // Native DuckDB can only append after the new stream has its own
          // admitted cache view. Hold validated frames until that first page.
          // The SDK callback never waits for disk or the remote refill.
          const waiting: [Uint8Array, string][] = [];
          let held = 0;
          const write = (bytes: Uint8Array, marker: string) => {
            if (!valid()) return;
            void store.append(stream, bytes, marker).catch((error) => {
              if (valid()) failed(error);
            });
          };
          if (!store.browser) {
            persist = (bytes, marker) => {
              if (
                waiting.length >= 128 ||
                held + bytes.buffer.byteLength > 16 * 1024 * 1024
              ) {
                failed(Error("history-cache-backpressure"));
                return;
              }
              waiting.push([bytes, marker]);
              held += bytes.buffer.byteLength;
            };
            lifetime.addEventListener(
              "abort",
              () => {
                waiting.length = 0;
              },
              { once: true },
            );
          }
          // Do not return this promise to the SDK. It must keep draining V3
          // while credentials, DuckDB and the network page are outstanding.
          this.pendingHistory = true;
          changed([]);
          queueMicrotask(() => {
            if (!valid()) return;
            void this.loadPage(
              store.read,
              stream,
              lifetime,
              undefined,
              undefined,
              20,
              undefined,
              true,
              store.browser
                ? undefined
                : () => {
                    if (valid()) changed([]);
                  },
            ).then(
              () => {
                if (!valid()) return;
                if (!store.browser) {
                  persist = write;
                  for (const [bytes, marker] of waiting) write(bytes, marker);
                  waiting.length = 0;
                }
                changed([], true);
              },
              (error) => {
                if (!valid()) return;
                persist = undefined;
                waiting.length = 0;
                if (
                  error instanceof AccountError &&
                  (error.status === 401 ||
                    error.status === 403 ||
                    error.code === "history-access-denied" ||
                    error.code === "history-view-changed")
                ) {
                  // A rejected history grant cannot leave the former page
                  // visible. Independently admitted live rows remain usable.
                  const next = this.active.fork();
                  next.clear();
                  next.applyBatches([this.currentLive()], {
                    kind: "live",
                    pinOldest: false,
                  });
                  this.install(next);
                  this.previousIds = undefined;
                  this.previewView = this.nativeView = undefined;
                  this.pageIds = undefined;
                  allowPreview = false;
                }
                this.historyFailed = true;
                changed([]);
                failed(error);
              },
            );
          });
        },
        onBatch: (table, cursor, context) => {
          if (!current() || context.signal.aborted || connection?.aborted)
            return;
          if (
            !selected ||
            this.pageSource?.stream !== selected ||
            !cursor.startsWith("g1l.")
          )
            throw Error("Missing governed live admission");
          const events = decodeChatTable(table, this.scope);
          const next = this.active.fork();
          const incoming = next.applyBatches([events], {
            kind: "live",
            pinOldest: !!this.pageRequest && !this.pageRequest.forward,
          });
          const unseen =
            persist &&
            context.arrowIPC &&
            events.some((event) => !this.live.has(event.event_id));
          this.install(next, events);
          if (unseen) persist!(context.arrowIPC!, cursor);
          if (this.previousIds)
            for (const event of events) this.previousIds.delete(event.event_id);
          changed(incoming);
        },
        onRefreshRequired: () => {
          if (!current()) return;
          // A cursor reset is not a permission revocation. Cancel the stale
          // page, keep its projection and wait for fresh admission.
          this.detach();
          epoch = this.pageEpoch;
          selected = undefined;
          persist = undefined;
          changed([]);
          failed(Error("historyRefresh"));
        },
      },
    };
  }

  private currentLive() {
    return Array.from(this.active.retainedEvents()).filter(
      (event) => !this.previousIds?.has(event.event_id),
    );
  }

  private foldPage(
    bytes: HistoryPayload,
    provisional: boolean,
    replace: boolean,
    before?: HistoryKey,
    after?: HistoryKey,
  ) {
    const page = decodeHistoryPage(bytes, this.scope, before, after);
    if (
      !replace &&
      this.nativeView !== undefined &&
      this.nativeView !== page.receipt.view
    ) {
      // A newly masked view cannot merge with old rows, including rows outside
      // this page. The coordinator restarts from the current initial page.
      this.clear();
      throw Error("History view changed");
    }
    // An empty catch-up can race an acknowledged live row. Within the
    // identical policy view it carries no deletions. A new mask, explicit
    // tombstones and access failures still take effect immediately.
    if (replace && !provisional && !page.events.length &&
        this.active.usage.events && page.receipt.view === (this.nativeView ?? this.previewView)) {
      this.nativeView = page.receipt.view;
      this.previewView = undefined;
      this.previousIds = undefined;
      this.historyFailed = false;
      return page.receipt;
    }
    const next = this.active.fork();
    if (replace) next.clear();
    if (this.persistent) {
      next.applyBatches(
        [page.events],
        after
          ? { kind: "newer", atLatest: page.receipt.atLatest! }
          : {
              kind: before ? "older" : "latest",
              exhausted: page.receipt.exhausted,
            },
      );
    } else {
      next.apply(page.events);
      if (next.truncated) throw Error("History resident window full");
    }
    if (this.persistent && this.live.size) {
      // The live tail may rotate during a slow first page. Include all
      // still resident events received under this admission.
      const live = replace
        ? this.currentLive()
        : Array.from(this.live.values());
      next.applyBatches([live], {
        kind: "live",
        pinOldest: !!before,
      });
    }
    this.install(next);
    this.pageIds = new Set(page.events.flatMap(e => e.message_id ? [e.message_id] : []));
    if (provisional) {
      this.previewView = page.receipt.view;
      // Only this stream's live events may survive the authoritative swap.
      this.previousIds = new Set(
        page.events
          .filter((e) => !this.live.has(e.event_id))
          .map((e) => e.event_id),
      );
      return page.receipt;
    }
    this.previousIds = undefined;
    this.previewView = undefined;
    this.nativeView = page.receipt.view;
    this.historyFailed = false;
    return page.receipt;
  }

  /** Local Store and Quack misses have one page/fold path. Decode and projection
   * finish before installation; arrivals during the await remain in active state. */
  loadPage(
    read: HistoryPageReader,
    stream: NativeStreamReference,
    signal: AbortSignal,
    before?: HistoryKey,
    after?: HistoryKey,
    limit: PageOptions["limit"] = 20,
    localView?: string,
    replace = false,
    paint?: () => void,
  ): Promise<HistoryReceipt> {
    signal.throwIfAborted();
    const key = JSON.stringify([
      stream.session,
      stream.sequence,
      before ?? null,
      after ?? null,
      limit,
    ]);
    if (this.pageRequest) {
      return this.pageRequest.key === key
        ? this.pageRequest.promise
        : Promise.reject(Error("History page busy"));
    }
    const controller = new AbortController();
    const lifetime = AbortSignal.any([signal, controller.signal]);
    const epoch = this.pageEpoch;
    this.pendingHistory = true;
    let settled = false;
    const preview =
      paint && replace && !before && !after && !this.previousIds
        ? (bytes: Uint8Array) => {
            if (
              settled ||
              lifetime.aborted ||
              epoch !== this.pageEpoch ||
              this.previousIds
            )
              return;
            try {
              this.foldPage(bytes, true, true);
              paint();
            } catch {
              // A damaged or over-budget local page must not prevent a refill.
            }
          }
        : undefined;
    const promise = (async () => {
      try {
        const bytes = await read(
          stream,
          before,
          lifetime,
          after,
          limit,
          localView,
          preview,
        );
        lifetime.throwIfAborted();
        if (epoch !== this.pageEpoch)
          throw new DOMException("History replaced", "AbortError");
        return this.foldPage(bytes, false, replace, before, after);
      } finally {
        settled = true;
      }
    })()
      .catch((error) => {
        if (epoch === this.pageEpoch && !lifetime.aborted)
          this.historyFailed = true;
        throw error;
      })
      .finally(() => {
        if (this.pageRequest?.controller === controller) {
          this.pageRequest = undefined;
          this.pendingHistory = false;
        }
      });
    this.pageRequest = { key, forward: !before, controller, promise };
    return promise;
  }
  private cancelPage() {
    this.pageRequest?.controller.abort();
    this.pageRequest = undefined;
    this.pendingHistory = false;
  }
  // Retire live operations immediately. Only the installed projection and
  // local page selector survive transient transport loss.
  detach() {
    this.pageEpoch++;
    const stop = this.nativeStop;
    this.nativeStop = undefined;
    stop?.abort();
    this.cancelPage();
  }
  override clear() {
    this.pageIds = undefined;
    this.detach();
    this.budget.release(this.resident);
    this.resident = undefined;
    this.live.clear();
    this.previousIds = undefined;
    this.previewView = undefined;
    this.nativeView = undefined;
    this.pageSource = undefined;
    super.clear();
  }
}

export { HistoryBudget } from "./history-budget";
