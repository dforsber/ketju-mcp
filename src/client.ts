import { activateCasts, attachSpell, castKey, markLiveSpell, spellOf, type CastAction, type Spell } from "./chat/spells";
import { BoilStreamSnapshotConsumer } from "boilstream-consumer/live";
import { AccountError } from "./account/api";
import { mentionsFor, alertsMe } from "./chat/mentions";
import { BoilStreamSubscriptions, type SubscriptionOptions, type LiveServerTimingSample } from "boilstream-consumer";
import { ChannelHistory, type Message, type Channel, type Person } from "./model";
import { threadsFor } from "./threads";
import { forwardedBody } from "./reactions";
import { maxSubscriptions } from "./stream/transport";
import type { Connection } from "./transport";
import { TypedHistory, HistoryBudget, type PageOptions } from "./chat/history";
import { residentLimit } from "./chat/conversation";
import { eventDraft } from "./chat/schema";
import { mutationDeadline } from "./chat/mutation";
import { nextLogicalClock } from "./chat/validation";
export type Status =
  "idle" | "connecting" | "live" | "offline" | "error" | "paused";
export type ChannelView = {
  historyTruncated?: boolean;
  hasOlderHistory?: boolean;
  hasNewerHistory?: boolean;
  historyLoading?: boolean;
  channel: Channel;
  messages: Message[];
  status: Status;
  notice: string;
  unread: number;
  mentioned?: boolean;
  firstUnread?: string;
  unreadAnchor?: string;
  // Keep the count for the open conversation after clearing its sidebar badge.
  unreadAtOpen?: number;
  unreadReplies?: ReadonlySet<string>;
  jumpTo?: { id: string; request: number };
  joined: boolean;
  draft: string;
  threadDrafts: Record<string, string>;
  reply?: Message;
  sending: boolean;
  sendStartedAt?: number;
  /** Composer for the last unconfirmed send. Empty string means channel. */
  uncertainDraft?: string;
  acceptedMs?: number;
  visibleMs?: number;
  serverMs?: number;
};
export type State = {
  active: string;
  /** Explicit navigation, including opening the same DM from Agents. */
  openRequest?: number;
  channels: Record<string, ChannelView>;
  reactions?: import("./reactions").ReactionSnapshot;
  workspace?: import("./workspace").WorkspaceSnapshot;
};
type Factory = (
  url: string,
  options: SubscriptionOptions,
) => { run(): Promise<void>; close(): void };
export class ChatClient {
  widgetHistory(id: string): {
    widgetRows: TypedHistory["widgetRows"];
    unavailableWidgetRoots?: ReadonlySet<string>;
  } | undefined {
    const history = this.histories.get(id);
    return history instanceof TypedHistory ? history : undefined;
  }
  readonly sessionId = crypto.randomUUID();
  private state: State;
  private listeners = new Set<() => void>();
  private arrivals = new Set<
    (row: Message, visible: boolean, mentioned: boolean) => void
  >();
  private deliveryListeners = new Set<(accepted: boolean) => void>();
  onDelivery(listener: (accepted: boolean) => void) {
    this.deliveryListeners.add(listener);
    return () => { this.deliveryListeners.delete(listener); };
  }
  onArrival(
    listener: (row: Message, visible: boolean, mentioned: boolean) => void,
  ) {
    this.arrivals.add(listener);
    return () => {
      this.arrivals.delete(listener);
    };
  }
  private readonly historyBudget = new HistoryBudget();
  private histories = new Map<string, ChannelHistory | TypedHistory>();
  private manager: BoilStreamSubscriptions;
  private closed = false;
  private offline = false;
  private visible: string | null;
  private activeUntil = 0;
  noteActivity() {
    this.activeUntil = performance.now() + 300000;
  }
  // Display only. Never use cached people for permissions or mention resolution.
  private roster?: { source: Person[]; saved?: Person[]; result: Person[] };
  displayProfiles(workspace: State["workspace"]) {
    const { profiles: saved, person } = this.connection;
    const source =
      workspace?.profilesPending && saved?.length
        ? saved
        : (workspace?.people ?? saved);
    if (!source) return [person];
    if (this.roster?.source === source && this.roster.saved === saved)
      return this.roster.result;
    let result = source;
    const self = source.find((p) => p.id === person.id);
    // A partial profile snapshot or a stopped subscription may contain
    // only the sign-in email. Keep the last known workspace display name.
    if (self && (self.name === self.id || self.name.includes("@"))) {
      const known = [this.roster?.result, saved, [person]]
        .map((list) => list?.find((p) => p.id === person.id))
        .find((p) => p && p.name !== p.id && !p.name.includes("@"));
      if (known)
        result = source.map((p) =>
          p === self ? { ...p, name: known.name, initials: known.initials } : p,
        );
    }
    this.roster = { source, saved, result };
    return result;
  }
  mentions(body: string, channel: Channel) {
    return mentionsFor(
      body,
      this.state.workspace?.people ?? this.connection.profiles ?? [],
      channel.kind === "direct",
    );
  }
  private initialized = new Set<string>();
  private stopReactions?: () => void;
  private stopWorkspace?: () => void;
  private sends = new AbortController();
  // Last-send telemetry is separate from delivery. Each message owns its
  // request and receipt, including parallel replies to the same thread.
  private inFlight = new Map<string, Set<string>>();
  private pending = new Map<
    string,
    { id: string; start: number; visible?: boolean }
  >();
  constructor(
    readonly connection: Connection,
    createConsumer?: Factory,
  ) {
    this.offline = !!connection.draftOnly;
    this.visible = connection.channels[0]?.id || null;
    this.state = {
      active: connection.channels[0]?.id || "",
      workspace: connection.initialWorkspace,
      reactions: connection.initialReactions,
      channels: Object.fromEntries(
        connection.channels.map((channel) => {
          this.histories.set(channel.id, this.createHistory(channel));
          return [
            channel.id,
            {
              channel,
              messages: [],
              status: connection.draftOnly ? "offline" : "idle",
              notice: connection.draftOnly ? "cachedHistory" : "",
              unread: 0,
              mentioned: false,
              joined: !!connection.draftOnly,
              draft: "",
              threadDrafts: {},
              sending: false,
            },
          ];
        }),
      ),
    };
    if (!connection.draftOnly)
      for (const id of Object.keys(this.state.channels)) this.loadOutgoing(id);
    this.manager = new BoilStreamSubscriptions({
      maxSubscriptions,
      ...(createConsumer
        ? { createConsumer }
        : connection.typed
          ? {
              createConsumer: (url, options) =>
                new BoilStreamSnapshotConsumer(url, options),
            }
          : {}),
      subscription: (id, context) => {
        const history = this.histories.get(id)!,
          { url, options } = connection.stream(this.state.channels[id].channel);
        this.patch(id, { status: "connecting", notice: "" });
        if (history instanceof TypedHistory) {
          const changed = (
            incoming: readonly Message[],
            latestPage = false,
          ) => {
            if (context.isCurrent() && this.state.channels[id]?.joined)
              this.publish(id, undefined, incoming, latestPage);
          };
          const failed = () => {
            if (!context.isCurrent()) return;
            this.patch(id, { notice: "historyRefresh" });
          };
          const store = connection.typed?.history?.(
            this.state.channels[id].channel,
          );
          if (store || connection.typed?.liveOnly) {
            // Disconnect transport work without retiring the projection.
            context.signal.addEventListener(
              "abort",
              () => {
                if (this.closed || this.histories.get(id) !== history) return;
                history.detach();
                this.patch(id, { historyLoading: false });
              },
              { once: true },
            );
          }
          if (store) {
            if (!options.getToken)
              throw Error("History requires account access");
            return history.persistentSubscription(
              store,
              url,
              options,
              context.signal,
              changed,
              failed,
            );
          }
          return {
            url,
            options: history.subscribe(
              url,
              options,
              context.signal,
              changed,
              failed,
              createConsumer,
              connection.typed?.liveOnly,
              !!connection.workspace,
            ),
          };
        }
        if (!options.getToken) throw Error("Expected account access");
        const access = options;
        const current = () =>
          context.isCurrent() && this.histories.get(id) === history;
        return {
          url,
          options: {
            ...access,
            mode: "live",
            format: "sse",
            cursor: history.cursor,
            serverTiming: true,
            maxRetries: 8,
            ioTimeoutMs: 60000,
            onLiveStart: ({ signal, markSnapshotApplied }) => {
              if (!current()) return;
              const snapshotUrl = new URL("/stream/snapshot", url).href;
              const valid = () => current() && !signal.aborted;
              const load =
                createConsumer ??
                ((url, options) =>
                  new BoilStreamSnapshotConsumer(url, options));
              const snapshot = load(snapshotUrl, {
                ...access,
                mode: "snapshot",
                format: "sse",
                maxRetries: 0,
                onSnapshotStart() {},
                onSnapshot: (table) => {
                  if (valid()) history.snapshot(table);
                },
                onSnapshotComplete: () => {
                  if (!valid()) return;
                  history.complete();
                  markSnapshotApplied?.();
                  this.publish(id);
                },
                onSnapshotDiscard: () => {
                  if (valid()) history.discard();
                },
                onRefreshRequired: () => {
                  if (valid()) history.discard();
                },
              });
              history.begin();
              const stop = () => snapshot.close();
              signal.addEventListener("abort", stop, { once: true });
              void snapshot
                .run()
                .catch(() => {
                  if (valid()) {
                    history.discard();
                    this.patch(id, { notice: "historyRefresh" });
                  }
                })
                .finally(() => signal.removeEventListener("abort", stop));
              this.patch(id, { status: "live", notice: "" });
            },
            onBatch: (table, cursor, context) => {
              if (!current()) return;
              this.publish(
                id,
                context.serverTiming,
                history.batch(table, cursor),
              );
            },
            onRefreshRequired: () => {
              history.invalidate();
              this.patch(id, { status: "error", notice: "historyRefresh" });
            },
          },
        };
      },
      onError: (id, error) => {
        const code =
          error && typeof error === "object" && "code" in error
            ? error.code
            : "";
        const history = this.histories.get(id);
        const notice = ["authentication_failed", "http_refused"].includes(
          String(code),
        )
          ? "connectionRefused"
          : code === "application_failed"
            ? "dataFailed"
            : "connectionInterrupted";
        if (notice === "connectionRefused" && history) {
          // A terminal refusal ends this admission. Give any later subscription
          // a fresh history so late send completions fail the identity check.
          history.clear();
          this.histories.set(
            id,
            this.createHistory(this.state.channels[id].channel),
          );
          this.revokeAccess(id);
        }
        this.patch(id, { status: "error", notice });
      },
    });
    this.stopReactions = connection.actions?.subscribe((snapshot) =>
      this.applyReactions(snapshot),
    );
    this.stopWorkspace = connection.workspace?.subscribe((snapshot) =>
      this.applyWorkspace(snapshot),
    );
  }
  private createHistory(channel: Channel) {
    return this.connection.typed
      ? new TypedHistory(
          this.connection.typed.scope(channel),
          (id) =>
            this.connection.profiles?.find((p) => p.id === id) ??
            (this.connection.person.id === id
              ? this.connection.person
              : undefined),
          this.historyBudget,
        )
      : new ChannelHistory(channel.id);
  }
  applyWorkspace(snapshot: import("./workspace").WorkspaceSnapshot) {
    if (
      this.closed ||
      snapshot === this.state.workspace ||
      snapshot.revision < (this.state.workspace?.revision ?? -1)
    )
      return;
    if (
      !snapshot.readmitting &&
      snapshot.channels === this.state.workspace?.channels &&
      snapshot.directory === this.state.workspace.directory &&
      snapshot.people !== this.state.workspace.people
    ) {
      this.state = { ...this.state, workspace: snapshot };
      this.emit();
      return;
    }
    const channels: Record<string, ChannelView> = {};
    if (
      snapshot.readmitting &&
      !snapshot.channels.length &&
      !snapshot.headless
    ) {
      // A pending directory has no membership verdict. Keep the actual panes,
      // their local data, selection and drafts. Only pause affected readers.
      this.state = { ...this.state, workspace: snapshot };
      if (!snapshot.directoryOnly) {
        this.manager.set(null);
        for (const [id, view] of Object.entries(this.state.channels))
          if (view.joined) this.patch(id, { status: "connecting", notice: "" });
      }
      this.emit();
      return;
    }
    for (const channel of snapshot.channels) {
      const old = this.state.channels[channel.id];
      channels[channel.id] = old
        ? { ...old, channel }
        : {
            channel,
            messages: [],
            status: "idle",
            notice: "",
            unread: 0,
            mentioned: false,
            joined: true,
            draft: "",
            threadDrafts: {},
            sending: false,
          };
      if (!this.histories.has(channel.id)) {
        this.histories.set(channel.id, this.createHistory(channel));
        this.loadOutgoing(channel.id);
      }
    }
    for (const id of Object.keys(this.state.channels))
      if (!channels[id]) {
        this.histories.get(id)?.clear();
        this.histories.delete(id);
        this.initialized.delete(id);
        this.inFlight.delete(id);
        this.pending.delete(id);
      }
    this.connection.channels = snapshot.channels;
    const active = channels[this.state.active]
      ? this.state.active
      : snapshot.channels[0]?.id || "";
    this.state = {
      ...this.state,
      active,
      channels,
      workspace: snapshot,
      reactions: this.state.reactions
        ? {
            ...this.state.reactions,
            items: this.state.reactions.items.filter(
              (r) => channels[r.channelId],
            ),
          }
        : undefined,
    };
    void this.connection.actions
      ?.snapshot()
      .then((snapshot) => this.applyReactions(snapshot))
      .catch(() => {});
    if (this.visible && !channels[this.visible]) this.visible = active;
    this.reconcile();
    this.emit();
  }
  private applyReactions(snapshot: import("./reactions").ReactionSnapshot) {
    if (
      this.closed ||
      snapshot.revision < (this.state.reactions?.revision ?? -1)
    )
      return;
    this.state = {
      ...this.state,
      reactions: {
        ...snapshot,
        items: snapshot.items.filter((r) => this.state.channels[r.channelId]),
      },
    };
    this.emit();
  }
  async saveAttachment(row: Message, asset: string) {
    const history = this.histories.get(row.channel_id);
    if (
      this.closed ||
      !row.source ||
      this.getSnapshot().channels[row.channel_id]?.status !== "live" ||
      !(history instanceof TypedHistory)
    )
      throw Error("attachmentUnavailable");
    return history.saveAttachment(row.message_id, row.source.event_id, asset);
  }
  async forward(source: Message, target: string, note = "") {
    const destination = this.getSnapshot().channels[target],
      original = this.getSnapshot().channels[source.channel_id]?.messages.find(
        (row) => row.message_id === source.message_id,
      );
    if (
      this.closed ||
      this.state.workspace?.readmitting ||
      !original ||
      !destination ||
      destination.channel.role === "reader" ||
      destination.status !== "live"
    )
      throw Error("accessDenied");
    const body = forwardedBody(original, note);
    if (body.length > 4000) throw Error("forwardTooLong");
    const messageId = crypto.randomUUID();
    if (this.connection.actions)
      return this.messageAction({
        type: "forward",
        channelId: source.channel_id,
        messageId: source.message_id,
        targetChannel: target,
        newMessageId: messageId,
        note,
      });
    const person = this.connection.person;
    const accepted = await this.connection.send(
      destination.channel,
      {
        message_id: messageId,
        channel_id: target,
        mentions: this.mentions(note ?? "", destination.channel),
        reply_to: "",
        body,
        sender_id: person.id,
        sender_name: person.name,
        sender_kind: person.kind,
        sent_at: new Date().toISOString(),
      },
      AbortSignal.any([this.sends.signal, AbortSignal.timeout(20000)]),
    );
    if (!accepted) throw Error("uncertainDelivery");
  }
  async messageAction(
    action: import("./reactions").MessageAction | CastAction,
  ) {
    if (this.state.workspace?.readmitting) throw Error("accessDenied");
    if (
      action.type === "cast" &&
      (!spellOf(action.spell) || !this.connection.typed)
    )
      throw Error("reactionsUnavailable");
    if (
      this.connection.typed &&
      (action.type === "reaction" || action.type === "cast")
    ) {
      const channel = this.getSnapshot().channels[action.channelId],
        history = this.histories.get(action.channelId);
      const original = channel?.messages.find(
        (m) => m.message_id === action.messageId,
      )?.source;
      if (
        this.closed ||
        !channel ||
        channel.status !== "live" ||
        channel.channel.role === "reader" ||
        !original ||
        !(history instanceof TypedHistory)
      )
        throw Error("accessDenied");
      const event = eventDraft({
        workspace_id: original.workspace_id,
        channel_id: original.channel_id,
        message_id: original.message_id,
        source_actor_id: original.source_actor_id,
        source_occurred_at: original.source_occurred_at,
        thread_root_id: original.thread_root_id,
        reply_to_id: original.reply_to_id,
        event_id: crypto.randomUUID(),
        event_type: "reaction.set",
        actor_id: this.connection.person.id,
        occurred_at: BigInt(Date.now()) * 1000n,
        logical_clock: nextLogicalClock(history.clockFor(action.messageId)),
        ...(action.type === "cast"
          ? {
              emoji: castKey,
              reaction_active: false,
              attributes: attachSpell(new Map(), action.spell),
            }
          : { emoji: action.emoji, reaction_active: action.active }),
      });
      const accepted = await this.connection.typed.sendEvent(
        channel.channel,
        event,
        AbortSignal.any([this.sends.signal, AbortSignal.timeout(20000)]),
      );
      if (!accepted) throw Error("uncertainDelivery");
      return;
    }
    if (action.type === "cast" || !this.connection.actions || this.closed)
      throw Error("reactionsUnavailable");
    const result = await this.connection.actions.perform(
      action,
      AbortSignal.any([this.sends.signal, AbortSignal.timeout(20000)]),
    );
    this.applyReactions(result);
  }
  async editMessage(channelId: string, messageId: string, body: string) {
    if (!body.trim() || body.length > 4000) throw Error("Invalid message");
    return this.mutateMessage(channelId, messageId, "message.edited", body);
  }
  async deleteMessage(channelId: string, messageId: string) {
    return this.mutateMessage(channelId, messageId, "message.deleted");
  }
  private async mutateMessage(
    channelId: string,
    messageId: string,
    kind: "message.edited" | "message.deleted",
    body?: string,
  ) {
    const channel = this.getSnapshot().channels[channelId],
      history = this.histories.get(channelId);
    const original = channel?.messages.find(
      (m) => m.message_id === messageId,
    )?.source;
    if (
      this.closed ||
      !this.connection.typed ||
      this.state.workspace?.readmitting ||
      !channel ||
      channel.status !== "live" ||
      channel.channel.role === "reader" ||
      !original ||
      Date.now() >= mutationDeadline(this.connection, original) ||
      !(history instanceof TypedHistory)
    )
      throw Error("accessDenied");
    const event = eventDraft({
      ...original,
      event_id: crypto.randomUUID(),
      event_type: kind,
      occurred_at: BigInt(Date.now()) * 1000n,
      logical_clock: nextLogicalClock(history.clockFor(messageId)),
      ...(body !== undefined
        ? {
            body,
            mentions: this.mentions(body, channel.channel),
            body_format: "markdown-v1",
            content_json: null,
            content_version: null,
          }
        : {
            body: null,
            body_format: null,
            content_json: null,
            content_version: null,
            attachments: [],
            mentions: [],
            url: null,
            label: null,
          }),
    });
    const accepted = await this.connection.typed.sendEvent(
      channel.channel,
      event,
      AbortSignal.any([this.sends.signal, AbortSignal.timeout(20000)]),
    );
    if (!accepted) throw Error("uncertainDelivery");
  }
  snapshotRows(id: string) {
    const history = this.histories.get(id);
    return !this.closed && this.state.channels[id]?.joined && history instanceof TypedHistory
      ? history.snapshotRows() : undefined;
  }
  loadOlder(id: string) {
    return this.navigateHistory(id, "older");
  }
  loadNewer(id: string) {
    return this.navigateHistory(id, "newer");
  }
  loadLatest(id: string) {
    return this.navigateHistory(id, "latest");
  }
  searchHistory(id: string, direction: "older" | "newer", signal: AbortSignal) {
    return this.navigateHistory(id, direction, {
      signal,
      limit: residentLimit,
    });
  }
  private async navigateHistory(
    id: string,
    direction: "older" | "newer" | "latest",
    options?: PageOptions,
  ) {
    const history = this.histories.get(id);
    if (
      this.closed ||
      this.state.workspace?.readmitting ||
      !(history instanceof TypedHistory) ||
      !(direction === "older" ? history.canLoadOlder : history.canLoadNewer) ||
      history.pendingHistory
    )
      return false;
    const stillCurrent = () =>
      this.histories.get(id) === history && !this.closed;
    const pending =
      direction === "older"
        ? history.loadOlder(options)
        : direction === "newer"
          ? history.loadNewer(options)
          : history.loadLatest();
    this.publish(id, undefined, []);
    try {
      const loaded = await pending;
      if (!stillCurrent()) return false;
      this.publish(id, undefined, []);
      return loaded;
    } catch (error) {
      if (!stillCurrent()) return false;
      if (options?.signal.aborted) {
        // Navigation can be cancelled by a switch or a new search. Do not
        // republish a retired view or clear a newer connection notice.
        const view = this.state.channels[id];
        if (view?.historyLoading && !history.pendingHistory) {
          this.patch(id, {
            historyLoading: false,
            ...(view.notice === "historyLoading" ? { notice: "" } : {}),
          });
        }
      } else if (!(
        error instanceof DOMException && error.name === "AbortError"
      )) {
        if (
          error instanceof AccountError &&
          (error.status === 401 ||
            error.status === 403 ||
            error.code === "history-access-denied" ||
            error.code === "history-view-changed")
        ) {
          history.clear();
          this.revokeAccess(id);
          this.patch(id, {
            notice: "connectionRefused",
            status: "error",
          });
        } else {
          this.publish(id, undefined, []);
          this.patch(id, {
            notice:
              error instanceof AccountError &&
              error.code === "history-local-miss"
                ? "cachedBoundary"
                : "historyRefresh",
          });
        }
      }
      return false;
    }
  }
  async manage(action: import("./workspace").WorkspaceAction) {
    if (!this.connection.workspace) throw Error("accessDenied");
    this.applyWorkspace(await this.connection.workspace.perform(action));
  }
  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };
  getSnapshot = () => this.state;
  hasReceivedCreation(channel: string, message: string, event: string, actor: string) {
    const history = this.histories.get(channel);
    return history instanceof TypedHistory && history.hasReceivedCreation(message, event, actor);
  }
  hasMessageEvidence(channel: string, message: string) {
    const history = this.histories.get(channel);
    return history instanceof TypedHistory && history.hasMessageEvidence(message);
  }
  private emit() {
    for (const listener of this.listeners) listener();
  }
  private revokeAccess(id: string) {
    this.pending.delete(id);
    this.inFlight.delete(id);
    if (this.state.reactions) {
      this.state = {
        ...this.state,
        reactions: {
          ...this.state.reactions,
          items: this.state.reactions.items.filter((r) => r.channelId !== id),
        },
      };
    }
    this.patch(id, {
      messages: [],
      unreadReplies: undefined,
      reply: undefined,
      historyLoading: false,
      historyTruncated: false,
      hasOlderHistory: false,
      hasNewerHistory: false,
      draft: "",
      threadDrafts: {},
      sending: false,
      uncertainDraft: undefined,
      unread: 0,
      mentioned: false,
      firstUnread: undefined,
      unreadAnchor: undefined,
      unreadAtOpen: undefined,
    });
  }
  private patch(id: string, patch: Partial<ChannelView>) {
    if (this.closed || !this.state.channels[id]) return;
    const previous = this.state.channels[id];
    const next = { ...previous, ...patch };
    // Connection and history faults take precedence. Ordinary live traffic
    // and readmission cannot confirm a lost intake acknowledgement.
    const key = next.uncertainDraft;
    if (key !== undefined && patch.uncertainDraft === undefined) {
      const changed = key
        ? next.threadDrafts[key] !== previous.threadDrafts[key]
        : next.draft !== previous.draft;
      if (changed) {
        next.uncertainDraft = undefined;
        if (next.notice === "uncertainDelivery") next.notice = "";
      } else if (!next.notice) next.notice = "uncertainDelivery";
    }
    this.state = {
      ...this.state,
      channels: { ...this.state.channels, [id]: next },
    };
    this.emit();
  }
  private publish(
    id: string,
    timing?: LiveServerTimingSample[],
    incoming?: readonly Message[],
    latestPage = false,
  ) {
    if (!this.state.channels[id] || !this.histories.has(id)) return;
    const messages = this.histories.get(id)!.list(),
      old = this.state.channels[id];
    const positions = this.connection.readPositions;
    const missed =
      latestPage && positions && id !== this.visible
        ? positions.catchUp(id, messages, this.connection.person.id)
        : [];
    if (positions && id === this.visible && (latestPage || incoming?.length))
      positions.mark(id, messages.at(-1));
    const oldIds = new Set(old.messages.map((row) => row.message_id));
    const received = (incoming ?? messages).filter(
      (row) =>
        row.sender_id !== this.connection.person.id &&
        !oldIds.has(row.message_id),
    );
    const retained = new Set(messages.map((row) => row.message_id));
    // Channel visibility does not imply the reply drawer is open.
    const unreadReplies = new Set(old.unreadReplies);
    if (incoming && this.initialized.has(id))
      for (const row of received)
        if (
          row.reply_to &&
          (!row.source ||
            row.source.event_type === "message.created" ||
            row.source.event_type === "link.shared")
        )
          unreadReplies.add(row.message_id);
    for (const row of missed)
      if (row.reply_to) unreadReplies.add(row.message_id);
    for (const key of unreadReplies)
      if (!retained.has(key)) unreadReplies.delete(key);
    for (const row of messages)
      if (row.deleted) unreadReplies.delete(row.message_id);
    const rebase = (
      anchor: string | undefined,
      additions: readonly Message[] = [],
    ) => {
      if (anchor && retained.has(anchor)) return anchor;
      const index = old.messages.findIndex((row) => row.message_id === anchor);
      const eligible = new Set([
        ...(index >= 0
          ? old.messages.slice(index).map((row) => row.message_id)
          : []),
        ...additions.map((row) => row.message_id),
      ]);
      return messages.find((row) => eligible.has(row.message_id))?.message_id;
    };
    const arrivals =
      incoming && this.initialized.has(id)
        ? received.filter(
            (row) =>
              !row.deleted &&
              row.source?.event_type === "message.created" &&
              retained.has(row.message_id),
          )
        : [];
    if (
      incoming &&
      this.initialized.has(id) &&
      this.visible === id &&
      !latestPage
    ) {
      activateCasts(incoming, retained);
      for (const row of incoming)
        if (
          row.spell &&
          row.source?.event_type === "message.created" &&
          retained.has(row.message_id) &&
          (!oldIds.has(row.message_id) ||
            old.messages.some(
              (m) => m.message_id === row.message_id && m.delivery,
            ))
        )
          markLiveSpell(row);
    }
    const mentioned = (row: Message) =>
      alertsMe(
        row.source!.mentions,
        this.connection.person.id,
        old.channel.kind === "direct",
        typeof document !== "undefined" &&
          document.visibilityState === "visible" &&
          document.hasFocus() &&
          performance.now() < this.activeUntil,
      );
    const unreadAnchor = rebase(old.unreadAnchor);
    const patch: Partial<ChannelView> = {
      messages: this.mergeOutgoing(id, messages, old.messages),
      reply: old.reply
        ? messages.find(
            (m) => m.message_id === old.reply!.message_id && !m.deleted,
          )
        : undefined,
      historyTruncated: this.histories.get(id)!.truncated,
      status: "live",
      notice: "",
      firstUnread:
        id === this.visible
          ? undefined
          : (missed[0]?.message_id ??
            rebase(old.firstUnread, this.initialized.has(id) ? received : [])),
      unreadAnchor,
      unreadAtOpen: unreadAnchor ? old.unreadAtOpen : undefined,
      unreadReplies,
      // Snapshot installs and history paging pass no incoming rows. A replay,
      // an edit or a duplicate must never page someone a second time.
      mentioned:
        id !== this.visible &&
        (!!old.mentioned ||
          arrivals.some(mentioned) ||
          missed.some((row) => !!row.source && mentioned(row))),
      unread:
        id === this.visible
          ? 0
          : Math.max(
              missed.length,
              old.unread + (this.initialized.has(id) ? received.length : 0),
            ),
    };
    this.initialized.add(id);
    const history = this.histories.get(id)!;
    if (history instanceof TypedHistory) {
      if (history.pendingAdmission)
        patch.status = this.offline
          ? "offline"
          : old.status === "error"
            ? "error"
            : "connecting";
      patch.hasOlderHistory = history.canLoadOlder;
      patch.hasNewerHistory = history.canLoadNewer;
      patch.historyLoading = history.pendingHistory;
      patch.notice =
        history.historyFailed || history.missingContext.length
          ? "historyRefresh"
          : history.pendingHistory
            ? "historyLoading"
            : "";
      if (history.localOnly)
        patch.notice = old.status === "error" ? old.notice : "cachedHistory";
      this.state = {
        ...this.state,
        reactions: {
          revision: (this.state.reactions?.revision ?? 0) + 1,
          items: [...this.histories.values()].flatMap((h) =>
            h instanceof TypedHistory ? h.reactions() : [],
          ),
        },
      };
    }
    const pending = this.pending.get(id);
    if (
      pending &&
      !pending.visible &&
      messages.some((m) => m.message_id === pending.id && !m.delivery)
    ) {
      patch.visibleMs = performance.now() - pending.start;
      pending.visible = true;
    } else if (
      patch.status === "live" &&
      !patch.notice &&
      (old.sending || (pending && !pending.visible)) &&
      (old.notice === "sending" ||
        old.notice === "attachmentUploading" ||
        old.notice === "waitingDelivery")
    ) {
      // Unrelated live messages do not acknowledge this send.
      patch.notice = old.notice;
    }
    const latest = timing?.at(-1);
    if (latest) patch.serverMs = latest.ingress_to_live_enqueue_us / 1000;
    this.patch(id, patch);
    if (
      patch.status === "live" &&
      !this.state.workspace?.readmitting &&
      !this.closed
    )
      for (const row of arrivals)
        for (const listener of this.arrivals)
          listener(row, id === this.visible, mentioned(row));
  }
  private reconcile() {
    if (
      this.state.workspace?.readmitting &&
      !this.state.workspace.channels.length &&
      !this.offline &&
      !this.closed
    )
      return;
    if (!this.connection.configured || this.offline || this.closed) {
      this.manager.set(null);
      return;
    }
    // The account serializes history admission. Request the open pane before
    // hidden panes without changing sidebar order or restarting live streams.
    const topics: string[] = [];
    for (const view of Object.values(this.state.channels)) {
      const id = view.channel.id;
      if (!view.joined) continue;
      if (id === this.state.active) topics.unshift(id);
      else topics.push(id);
    }
    this.manager.set({
      principal: this.connection.person.id,
      generation: 1,
      topics,
    });
  }
  observeAll() {
    for (const id of Object.keys(this.state.channels))
      this.patch(id, { joined: true });
    this.reconcile();
  }
  private rememberRead(id: string) {
    const view = this.state.channels[id];
    if (view?.messages.length && !view.hasNewerHistory)
      this.connection.readPositions?.mark(
        id,
        this.histories.get(id)?.list().at(-1),
      );
  }
  private openUnread(c: ChannelView, anchor?: string) {
    const pending = c.unreadAtOpen ?? 0;
    const first = pending ? c.unreadAnchor : c.firstUnread || c.unreadAnchor;
    return {
      unread: 0,
      mentioned: false,
      unreadAnchor: anchor || first,
      unreadAtOpen: !anchor && first ? pending + c.unread || undefined : undefined,
      firstUnread: undefined,
    };
  }
  setVisible(id: string | null) {
    if (id) this.rememberRead(id);
    this.visible = id;
    if (id && this.state.channels[id]?.unread)
      this.patch(id, this.openUnread(this.state.channels[id]));
  }
  restoreLocalPreview(id: string, bytes: Uint8Array) {
    const view = this.state.channels[id],
      history = this.histories.get(id);
    if (
      this.closed ||
      !view ||
      (view.channel.visibility !== "public" &&
        !(
          view.channel.kind === "direct" &&
          view.channel.visibility === "private" &&
          view.channel.members?.length === 2 &&
          view.channel.members.includes(this.connection.person.id)
        )) ||
      view.status === "error" ||
      !(history instanceof TypedHistory)
    )
      return;
    try {
      if (history.restorePreview(bytes)) this.publish(id, undefined, [], true);
    } catch {
      /* Optional local miss. Keep live setup running. */
    }
  }
  private restoredOutboxes?: Set<string>;
  // Restoring a workspace chooses a pane for layout and subscription priority.
  // Read receipts belong to the visible surface, never to startup or preloading.
  select(id: string, anchor?: string, mode: "open" | "restore" = "open") {
    if (this.closed || !this.state.channels[id]) return;
    if (this.connection.draftOnly && !this.restoredOutboxes?.has(id)) {
      (this.restoredOutboxes ??= new Set()).add(id);
      this.loadOutgoing(id);
    }
    if (mode === "open") this.rememberRead(id);
    if (mode === "open") this.visible = id;
    else if (this.visible !== id) this.visible = null;
    this.state = {
      ...this.state,
      active: id,
      ...(mode === "open" ? { openRequest: (this.state.openRequest ?? 0) + 1 } : {}),
    };
    const c = this.state.channels[id];
    this.patch(id, {
      joined: true,
      ...(this.offline
        ? { status: "offline" as const, notice: "cachedHistory" }
        : {}),
      jumpTo: undefined,
      ...(mode === "open" ? this.openUnread(c, anchor) : {}),
    });
    this.reconcile();
  }
  markThreadRead(id: string, root: string, opening = true) {
    const c = this.state.channels[id];
    if (!c?.unreadReplies?.size) return;
    const unreadReplies = new Set(c.unreadReplies);
    const read = threadsFor(c.messages)
      .get(root)
      ?.replies.filter((row) => unreadReplies.delete(row.message_id));
    if (read?.length)
      this.patch(id, {
        unreadReplies,
        ...(opening && !c.jumpTo && !c.unreadAnchor
          ? { unreadAnchor: read[0].message_id, unreadAtOpen: read.length }
          : {}),
      });
  }
  revealUnread(id: string, anchor: string) {
    if (this.state.channels[id]?.unreadAnchor === anchor)
      this.patch(id, { unreadAtOpen: undefined });
  }
  dismissUnread(id: string, anchor: string) {
    if (this.state.channels[id]?.unreadAnchor === anchor)
      this.patch(id, { unreadAnchor: undefined, unreadAtOpen: undefined });
  }
  markAllRead(ids = Object.keys(this.state.channels)) {
    for (const id of ids) {
      this.rememberRead(id);
      this.patch(id, {
        unread: 0,
        mentioned: false,
        firstUnread: undefined,
        unreadAnchor: undefined,
        unreadAtOpen: undefined,
        unreadReplies: undefined,
      });
    }
  }
  markUnread(id: string, messageId: string) {
    const c = this.state.channels[id];
    if (!c) return;
    const index = c.messages.findIndex((row) => row.message_id === messageId);
    if (index < 0) return;
    this.connection.readPositions?.mark(id, c.messages[index - 1], true);
    this.patch(id, {
      unread: c.messages.length - index,
      mentioned: false,
      firstUnread: messageId,
      unreadReplies: new Set(
        c.messages
          .slice(index)
          .filter((row) => row.reply_to && !row.deleted)
          .map((row) => row.message_id),
      ),
      unreadAnchor: undefined,
      unreadAtOpen: undefined,
    });
  }
  clearJump(id: string) {
    if (this.state.channels[id]?.jumpTo) this.patch(id, { jumpTo: undefined });
  }
  jump(id: string, messageId: string, mode: "open" | "restore" = "open") {
    this.select(id, undefined, mode);
    this.patch(id, {
      unreadAnchor: undefined,
      unreadAtOpen: undefined,
      jumpTo: { id: messageId, request: Date.now() },
    });
  }
  draft(id: string, value: string) {
    this.patch(id, { draft: value });
  }
  draftThread(id: string, root: string, value: string) {
    if (!this.state.channels[id]) return;
    this.patch(id, {
      threadDrafts: { ...this.state.channels[id].threadDrafts, [root]: value },
    });
  }
  reply(id: string, row?: Message) {
    this.patch(id, { reply: row });
  }
  toggleJoin(id: string) {
    if (!this.state.channels[id]) return;
    const joined = !this.state.channels[id].joined;
    const history = this.histories.get(id)!;
    history.discard();
    this.patch(id, {
      joined,
      status: joined ? "connecting" : "paused",
      notice: "",
    });
    this.reconcile();
  }
  reconnect(id: string, bindingChanged = false) {
    if (this.closed || !this.state.channels[id]) return;
    if (bindingChanged) this.histories.get(id)?.invalidate();
    if (this.offline) return;
    this.patch(id, { joined: true, notice: "", status: "connecting" });
    this.reconcile();
    this.manager.restart(id);
  }
  setOffline(value: boolean) {
    if (this.connection.localOnly || this.closed || this.offline === value)
      return;
    this.offline = value;
    if (value)
      for (const [id, c] of Object.entries(this.state.channels))
        if (c.joined)
          this.patch(id, { status: "offline", notice: "cachedHistory" });
    this.reconcile();
  }
  canUploadAttachments(id: string) {
    const history = this.histories.get(id);
    return history instanceof TypedHistory && history.canUploadAttachments;
  }
  // A deleted message is absent from the rendered rows. Its receipt must
  // never fill that apparent gap, even if removing it from storage fails.
  private coveredOutgoing(id: string, row: Message) {
    const history = this.histories.get(id);
    if (!(history instanceof TypedHistory)) return false;
    if (!history.pageContains(row.message_id))
      return history.isDeleted(row.message_id);
    if (row.delivery !== "sending")
      void this.connection.outbox?.remove(id, row.message_id).catch(() => {});
    return true;
  }
  private mergeOutgoing(id: string, rows: Message[], local: Message[]) {
    let visible: Set<string> | undefined;
    let merged: Message[] | undefined;
    for (const row of local) {
      if (!row.delivery || this.coveredOutgoing(id, row)) continue;
      visible ??= new Set(rows.map((m) => m.message_id));
      if (visible.has(row.message_id)) continue;
      (merged ??= rows.slice()).push(row);
    }
    return merged ?? rows;
  }
  private loadOutgoing(id: string) {
    const store = this.connection.outbox;
    if (!store) return;
    const history = this.histories.get(id);
    void store
      .load(id)
      .then((rows) => {
        if (!rows.length || this.closed || history !== this.histories.get(id))
          return;
        const view = this.state.channels[id];
        if (!view || view.status === "error") return;
        const p = this.connection.person;
        const local = rows.map((r) => ({
          ...r,
          sender_id: p.id,
          sender_name: p.name,
          sender_kind: p.kind,
        }));
        this.patch(id, { messages: this.mergeOutgoing(id, view.messages, local) });
      })
      .catch(() => {
        /* Sending reports storage failures without losing the draft. */
      });
  }
  canQueue(id: string) {
    const view = this.getSnapshot().channels[id];
    return !!(
      view?.joined &&
      this.connection.outbox &&
      !this.state.workspace?.readmitting &&
      (view.status === "offline" || view.status === "connecting") &&
      (this.connection.draftOnly || view.channel.role !== "reader")
    );
  }
  async cancelOutgoing(row: Message) {
    const id = row.channel_id;
    if (
      !this.connection.outbox ||
      !["queued", "uncertain"].includes(row.delivery ?? "") ||
      !this.getSnapshot().channels[id]?.messages.includes(row)
    )
      return;
    try {
      await this.connection.outbox.remove(id, row.message_id);
      const view = this.state.channels[id];
      if (view?.messages.includes(row))
        this.patch(id, { messages: view.messages.filter((m) => m !== row) });
    } catch {
      this.patch(id, { notice: "outboxFailed" });
    }
  }
  retryOutgoing(row: Message) {
    if (row.delivery !== "queued") return;
    return this.send(
      row.channel_id,
      row.reply_to || undefined,
      row.also_in_channel === "true",
      [],
      row,
    );
  }
  async send(
    id: string,
    threadId?: string,
    alsoInChannel = false,
    files: readonly File[] = [],
    retry?: Message,
    spell?: Spell,
  ) {
    const c = this.getSnapshot().channels[id];
    if (!c || this.closed || this.state.workspace?.readmitting) return;
    const originalDraft = threadId ? c.threadDrafts[threadId] || "" : c.draft,
      body = retry?.body ?? originalDraft.trim();
    const store = files.length ? undefined : this.connection.outbox;
    const queue = !retry && !!store && this.canQueue(id);
    if (
      retry &&
      (!store ||
        retry.delivery !== "queued" ||
        !c.messages.includes(retry) ||
        retry.sender_id !== this.connection.person.id)
    )
      return;
    if (
      this.closed ||
      (!queue && c.channel.role === "reader") ||
      (!queue && c.status !== "live") ||
      (!body && !files.length) ||
      (files.length && !this.canUploadAttachments(id)) ||
      body.length > 4000
    )
      return;
    const p = this.connection.person;
    const row: Message = {
      ...((retry?.spell ?? spell) && { spell: retry?.spell ?? spell }),
      ...(threadId &&
      alsoInChannel &&
      (this.connection.mode === "mock" || this.connection.typed)
        ? { also_in_channel: "true" }
        : {}),
      message_id: retry?.message_id ?? crypto.randomUUID(),
      channel_id: id,
      sender_id: p.id,
      mentions: this.mentions(body, c.channel),
      sender_name: p.name,
      sender_kind: p.kind,
      body,
      reply_to: retry?.reply_to ?? (threadId || c.reply?.message_id || ""),
      sent_at: new Date().toISOString(),
    };
    const start = performance.now();
    // A replacement can reuse the logical channel ID. An old acknowledgement
    // must not clear its new draft, dismiss a warning or unlock a later send.
    const history = this.histories.get(id);
    const posts = this.inFlight.get(id) ?? new Set<string>();
    if (posts.has(row.message_id)) return;
    this.inFlight.set(id, posts);
    posts.add(row.message_id);
    const currentSend = () =>
      !this.closed &&
      this.histories.get(id) === history &&
      this.inFlight.get(id) === posts;
    const timing = { id: row.message_id, start, visible: false };
    this.pending.set(id, timing);
    const latest = () => this.pending.get(id) === timing;
    // Consume this exact draft before the first await. Even an identical next
    // draft belongs to the user and must never be cleared by a late ACK.
    const restore = () => {
      const now = this.state.channels[id];
      if (
        retry ||
        !latest() ||
        (threadId ? now.threadDrafts[threadId] : now.draft)
      )
        return {};
      return threadId
        ? { threadDrafts: { ...now.threadDrafts, [threadId]: originalDraft } }
        : { draft: originalDraft, reply: now.reply ?? c.reply };
    };
    this.patch(id, {
      ...(!retry &&
        (threadId
          ? { threadDrafts: { ...c.threadDrafts, [threadId]: "" } }
          : { draft: "", reply: undefined })),
      sending: true,
      sendStartedAt: start,
      uncertainDraft: undefined,
      notice: files.length ? "attachmentUploading" : "sending",
      acceptedMs: undefined,
      visibleMs: undefined,
    });
    let accepted = false;
    try {
      const stage = async (
        delivery: import("./chat/outbox").Outgoing["delivery"],
      ) => {
        if (!store) return;
        const item = { ...row, delivery };
        if (!currentSend()) return;
        await store.put(item);
        if (!currentSend() || this.coveredOutgoing(id, item)) return;
        const rows = this.state.channels[id].messages;
        const prior = rows.find((m) => m.message_id === row.message_id);
        if (!prior || prior.delivery)
          this.patch(id, {
            messages: prior
              ? rows.map((m) => (m === prior ? item : m))
              : [...rows, item],
          });
      };
      if (store) {
        try {
          await stage(queue ? "queued" : "sending");
        } catch {
          if (currentSend())
            this.patch(id, { ...restore(), notice: "outboxFailed" });
          return;
        }
        if (!currentSend()) return;
      }
      let publishing = false;
      if (!queue)
        try {
          const currentView = this.getSnapshot().channels[id];
          if (
            !currentView ||
            currentView.status !== "live" ||
            currentView.channel.role === "reader" ||
            (retry &&
              !currentView.messages.some(
                (m) => m.message_id === row.message_id && m.delivery === "sending",
              )) ||
            this.state.workspace?.readmitting
          )
            throw Error("accessDenied");
          let attachments;
          if (files.length) {
            if (!(history instanceof TypedHistory))
              throw Error("attachmentUnavailable");
            attachments = await history.uploadAttachments(files);
            if (!currentSend()) return;
            const live = this.state.channels[id];
            if (
              this.state.workspace?.readmitting ||
              live?.status !== "live" ||
              live.channel.role === "reader"
            )
              throw Error("accessDenied");
            // The creation window starts at publication, after file transfer.
            row.sent_at = new Date().toISOString();
          }
          publishing = true;
          accepted = await this.connection.send(
            c.channel,
            row,
            AbortSignal.any([this.sends.signal, AbortSignal.timeout(20000)]),
            attachments,
          );
        } catch {
          // A refused or interrupted POST must never trigger automatic replay.
        }
      const elapsed = performance.now() - start;
      if (store && !queue) {
        if (
          currentSend() &&
          this.state.channels[id].messages.some(
            (m) => m.message_id === row.message_id && !m.delivery,
          )
        )
          accepted = true;
        try {
          await stage(
            accepted ? "accepted" : publishing ? "uncertain" : "queued",
          );
        } catch {
          if (currentSend()) {
            const view = this.state.channels[id];
            this.patch(id, {
              notice: "outboxFailed",
              messages: view.messages.map((m) =>
                m.delivery && m.message_id === row.message_id
                  ? { ...m, delivery: accepted ? "accepted" : "uncertain" }
                  : m,
              ),
            });
          }
          return;
        }
      }
      if (!currentSend()) return;
      if (!accepted && !store) {
        const restored = restore();
        const view = this.state.channels[id];
        // Retain a failed earlier send independently when the user has moved on.
        const retain =
          !Object.keys(restored).length &&
          !view.messages.some((m) => m.message_id === row.message_id);
        this.patch(id, {
          ...restored,
          ...(retain && {
            messages: [
              ...view.messages,
              { ...row, delivery: "uncertain" as const },
            ],
          }),
          notice: publishing ? "uncertainDelivery" : "attachmentUploadFailed",
          uncertainDraft: publishing && !retain ? (threadId ?? "") : undefined,
        });
        return;
      }
      if (latest())
        this.patch(id, {
          acceptedMs: accepted ? elapsed : undefined,
          notice: !store && !timing.visible ? "waitingDelivery" : "",
        });
      return true;
    } finally {
      posts.delete(row.message_id);
      if (currentSend()) {
        if (!posts.size) {
          this.inFlight.delete(id);
          this.patch(id, { sending: false });
        }
        // Only this send's terminal result, never an echo or a restored row.
        for (const listener of this.deliveryListeners) listener(accepted);
      }
    }
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.roster = undefined;
    this.inFlight.clear();
    this.sends.abort();
    this.stopWorkspace?.();
    this.stopReactions?.();
    for (const history of this.histories.values()) {
      history.clear();
    }
    this.histories.clear();
    this.state = { active: "", channels: {} };
    // Closing a session can precede unmount (e.g. background teardown).
    // Remove private panes before detaching the last subscribers.
    try {
      this.emit();
    } finally {
      this.listeners.clear();
      this.arrivals.clear();
      this.deliveryListeners.clear();
      void this.manager.close();
      this.connection.close?.();
    }
  }
}
