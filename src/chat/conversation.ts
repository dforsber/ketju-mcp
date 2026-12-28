import { castKey, emojiSpell, messageSpell, recordCasts, type Cast } from "./spells";
import type { Message, Person } from "../model";
import type { Reaction } from "../reactions";
import { projectMessage, reactionKey, foldIndexedMessage, messageClock, type MessageState, type MessageView } from "./projection";
import type { ChatEvent, TopicScope } from "./schema";
import { checkedEvent, sameValue } from "./validation";

const messageKinds = new Set([
  "message.created",
  "message.edited",
  "message.deleted",
  "link.shared",
  "reaction.set",
]);
// Keep batch references for proportional eviction of every ID, including
// superseded edits. Never link old projections or copy event payloads.
type EventBlock = {
  batch: ChatEvent[];
  retainedBytes: number;
  previous?: EventBlock;
};
type Bounds = { visible: number; events: number; bytes: number };
// Five normal 20-key pages. Parent context has a separate bounded allowance.
export const residentLimit = 100;
type WindowStep =
  | { kind: "older" | "latest"; exhausted: boolean }
  | { kind: "newer"; atLatest: boolean }
  | { kind: "live"; pinOldest: boolean };
type ResidentWindow = Readonly<{
  first?: ChatEvent;
  last?: ChatEvent;
  older: boolean;
  newer: boolean;
}>;
function compareCreation(a: ChatEvent, b: ChatEvent) {
  return a.occurred_at < b.occurred_at
    ? -1
    : a.occurred_at > b.occurred_at
      ? 1
      : a.message_id! < b.message_id!
        ? -1
        : a.message_id! > b.message_id!
          ? 1
          : 0;
}
const defaults: Bounds = {
  visible: 1000,
  events: 50000,
  bytes: 32 * 1024 * 1024,
};

/** Display conversion preserves all six fractional digits, including pre-epoch values. */
export function isoMicroseconds(value: bigint) {
  const fraction = ((value % 1000000n) + 1000000n) % 1000000n;
  const date = new Date(Number((value - fraction) / 1000n));
  if (!Number.isFinite(+date)) throw Error("Unsupported display timestamp");
  return date
    .toISOString()
    .replace(/\.\d{3}Z$/, `.${fraction.toString().padStart(6, "0")}Z`);
}

/** One conversation's accepted immutable events and cached GUI projection.
 * Visible eviction never drops tombstones or duplicate-ID evidence. Retained
 * context has separate hard bounds: callers must reconcile history on overflow,
 * not advance a cursor or silently claim a complete current view.
 */
export class TypedConversation {
  window?: ResidentWindow;
  private events = new Map<string, ChatEvent>();
  private messages = new Map<string, MessageState & { block: EventBlock }>();
  private projections = new Map<
    string,
    {
      projection: MessageView;
      message?: Message;
    }
  >();
  private ordered: Message[] = [];
  private overflow?: readonly Message[];
  private reactionView: Reaction[] = [];
  private bytes = 0;
  private bounds: Bounds;
  logicalClock = 0n;
  missingContext: string[] = [];
  truncated = false;
  constructor(
    readonly scope: TopicScope,
    bounds: Partial<Bounds> = {},
    private readonly profile: (id: string) => Person | undefined = () =>
      undefined,
  ) {
    if (!scope.channelId) throw Error("Conversation requires channel scope");
    this.bounds = { ...defaults, ...bounds };
    if (
      Object.values(this.bounds).some((n) => !Number.isSafeInteger(n) || n < 1)
    )
      throw Error("Invalid conversation bound");
  }
  list() {
    return this.ordered;
  }
  // Snapshot-only viewers can page the already sorted projection without
  // loading it again. Native paged histories own their separate window.
  snapshotRows(): readonly Message[] {
    return this.overflow ?? this.ordered;
  }
  reactions() {
    return this.reactionView;
  }
  clockFor(messageId: string) {
    return messageClock(this.messages.get(messageId));
  }
  isDeleted(messageId: string) {
    return this.messages.get(messageId)?.deleted === true;
  }
  hasCreation(message: string, event: string, actor: string) {
    const created = this.projections.get(message)?.projection.created;
    return (
      created?.event_type === "message.created" &&
      created.event_id === event &&
      created.actor_id === actor
    );
  }
  hasMessageEvidence(messageId: string) {
    return this.messages.has(messageId);
  }
  get usage() {
    return { events: this.events.size, bytes: this.bytes };
  }
  get rows(): ReadonlyMap<string, Message> {
    return new Map(this.ordered.map((m) => [m.message_id, m]));
  }
  // Event payloads are immutable. Reuse them during a concurrent refill.
  retainedEvents() {
    return this.events.values();
  }
  containsId(id: string) {
    return this.events.has(id);
  }
  hasEvent(event: ChatEvent) {
    const previous = this.events.get(event.event_id);
    if (previous && !sameValue(previous, event))
      throw Error("Conflicting event ID");
    return !!previous;
  }
  fork() {
    const copy = new TypedConversation(this.scope, this.bounds, this.profile);
    // apply() installs new maps atomically; immutable event payloads stay shared.
    copy.window = this.window;
    copy.events = this.events;
    copy.messages = this.messages;
    copy.projections = this.projections;
    copy.ordered = this.ordered;
    copy.overflow = this.overflow;
    copy.reactionView = this.reactionView;
    copy.bytes = this.bytes;
    copy.logicalClock = this.logicalClock;
    copy.missingContext = this.missingContext;
    copy.truncated = this.truncated;
    return copy;
  }
  apply(batch: readonly ChatEvent[]): Message[] {
    return this.applyBatches([batch]);
  }
  /** One atomic fold for live batches, staged history and loaded cache events. */
  applyBatches(
    batches: Iterable<readonly ChatEvent[]>,
    step?: WindowStep,
  ): Message[] {
    const events = new Map(this.events),
      messages = new Map(this.messages);
    const touched = new Map<string, EventBlock>(),
      creations = new Set<string>();
    let bytes = this.bytes,
      clock = this.logicalClock;
    for (const batch of batches) {
      for (const raw of batch) {
        const { event, bytes: size } = checkedEvent(raw, this.scope);
        if (
          step &&
          step.kind !== "live" &&
          (event.event_type === "message.created" ||
            event.event_type === "link.shared")
        )
          creations.add(event.message_id!);
        const previous = events.get(event.event_id);
        if (previous) {
          if (!sameValue(previous, event)) throw Error("Conflicting event ID");
          continue;
        }
        if (events.size >= this.bounds.events)
          throw Error("Conversation context limit; reconcile history");
        bytes += size;
        if (bytes > this.bounds.bytes)
          throw Error("Conversation byte limit; reconcile history");
        events.set(event.event_id, event);
        if (event.logical_clock > clock) clock = event.logical_clock;
        if (!messageKinds.has(event.event_type)) continue;
        const id = event.message_id!;
        let group = touched.get(id);
        if (!group) {
          const previous = messages.get(id)?.block;
          group = {
            batch: [],
            previous,
            retainedBytes: previous?.retainedBytes ?? 0,
          };
          touched.set(id, group);
        }
        group.batch.push(event);
        group.retainedBytes += size;
        if (
          event.event_type === "message.created" ||
          event.event_type === "link.shared"
        )
          creations.add(id);
      }
    }
    if (events.size === this.events.size && (!step || step.kind === "live"))
      return [];
    const projections = new Map(this.projections);
    let casts: Map<Message,Cast> | undefined;
    // Fold all events first; project each affected message once, regardless of
    // whether the batch came from live delivery or staged history. Untouched
    // reducer state, rendered messages and payloads remain shared across forks.
    for (const [id, block] of touched) {
      const state = foldIndexedMessage(messages.get(id), block.batch);
      messages.set(id, { ...state, block });
      const projection = projectMessage(state);
      const previous = projections.get(id)?.message;
      const created = projection.created;
      let message: Message | undefined;
      if (created) {
        const content = projection.content;
        if (
          (projection.status === "visible" && previous?.source === content) ||
          (projection.status === "deleted" && previous?.deleted)
        ) {
          message = previous;
        } else {
          const person = this.profile(created.actor_id);
          message = {
            message_id: id,
            channel_id: this.scope.channelId!,
            sender_id: created.actor_id,
            sender_name: person?.name ?? created.actor_id,
            sender_kind: person?.kind ?? "human",
            reply_to: created.thread_root_id ?? created.reply_to_id ?? "",
            sent_at: isoMicroseconds(created.occurred_at),
            ...(projection.status === "deleted"
              ? { body: "", deleted: true }
              : {
                  body: content!.body ?? content!.url ?? "",
                  source: content,
                  spell:messageSpell(created),
                  also_in_channel:
                    created.attributes.get("chat.also_in_channel")?.boolean ===
                    true
                      ? "true"
                      : "",
                }),
          };
        }
      }
      if (previous && message && !message.deleted && (!step || step.kind==="live")) {
        for(const e of block.batch){
          if(e.event_type!=="reaction.set")continue;
          const key=reactionKey(e);
          // Only new winners for the exact message source can animate.
          if(state.reactions.get(key)!==e)continue;
          const effect = e.emoji===castKey && e.reaction_active===false
            ? messageSpell(e)
            : e.reaction_active && !this.messages.get(id)?.reactions.get(key)?.reaction_active
              ? emojiSpell(e.emoji!) : undefined;
          if(effect) (casts??=new Map()).set(message,{id:effect,at:e.occurred_at});
        }
      }
      projections.set(id, { projection, message });
    }
    const creation = (message: Message) =>
      projections.get(message.message_id)!.projection.created!;
    const compare = (a: Message, b: Message) =>
      compareCreation(creation(a), creation(b));
    // Only refillable windows permit dropping whole resolved groups. Count
    // deleted creations too, so pagination can cross a page of tombstones.
    let window = this.window;
    let all: Message[];
    if (step) {
      const current = this.window;
      const older =
        step.kind === "older" ||
        (step.kind === "live" && (step.pinOldest || !!current?.newer));
      const inWindow = (key: ChatEvent) => {
        if (step.kind === "latest") return creations.has(key.message_id!);
        if (!current) return true;
        // A retained parent outside the window must not move either cursor.
        if (
          current.older &&
          current.first &&
          compareCreation(key, current.first) < 0
        )
          return step.kind === "older" && creations.has(key.message_id!);
        if (
          current.newer &&
          current.last &&
          compareCreation(key, current.last) > 0
        )
          return step.kind === "newer" && creations.has(key.message_id!);
        return true;
      };
      const orderedKeys: ChatEvent[] = [];
      for (const { projection } of projections.values())
        if (projection.created && inWindow(projection.created))
          orderedKeys.push(projection.created);
      orderedKeys.sort(compareCreation);
      const limit = Math.min(this.bounds.visible, residentLimit);
      const overflow = orderedKeys.length > limit;
      const slice = overflow
        ? older
          ? orderedKeys.slice(0, limit)
          : orderedKeys.slice(-limit)
        : orderedKeys;
      const keep = new Set(slice.map((e) => e.message_id!));
      all = [];
      for (const key of slice) {
        const message = projections.get(key.message_id!)!.message!;
        if (!message.deleted) {
          all.push(message);
          if (message.reply_to) keep.add(message.reply_to);
        }
      }
      for (const [id, value] of projections) {
        if (keep.has(id) || !value.projection.created) continue;
        const group = messages.get(id)!;
        for (
          let block: EventBlock | undefined = group.block;
          block;
          block = block.previous
        )
          for (const event of block.batch) events.delete(event.event_id);
        bytes -= group.block.retainedBytes;
        messages.delete(id);
        projections.delete(id);
      }
      window = {
        first: slice[0],
        last: slice.at(-1),
        older:
          (!older && overflow) ||
          (step.kind === "older" || step.kind === "latest"
            ? !step.exhausted
            : !!current?.older),
        newer:
          (older && overflow) ||
          (step.kind === "newer"
            ? !step.atLatest
            : step.kind !== "latest" && !!current?.newer),
      };
    } else {
      all = [...projections.values()]
        .filter(({ projection }) => projection.status === "visible")
        .map(({ message }) => message!)
        .sort(compare);
    }
    const retained = new Map(
      all.slice(-this.bounds.visible).map((m) => [m.message_id, m]),
    );
    for (const row of retained.values()) {
      if (retained.size >= this.bounds.visible * 2) break;
      const parent = projections.get(row.reply_to)?.message;
      // A deleted parent is retained only as content-free thread context.
      if (parent) retained.set(parent.message_id, parent);
    }
    const ordered = [...retained.values()].sort(compare);
    const reactionView: Reaction[] = [];
    for (const row of ordered) {
      const grouped = new Map<string, string[]>();
      for (const reaction of projections.get(row.message_id)!.projection
        .reactions) {
        const users = grouped.get(reaction.emoji!) ?? [];
        users.push(reaction.actor_id);
        grouped.set(reaction.emoji!, users);
      }
      for (const [emoji, users] of grouped)
        reactionView.push({
          channelId: this.scope.channelId!,
          messageId: row.message_id,
          emoji,
          users: users.sort(),
        });
    }
    const incoming = all.filter(
      (m) =>
        creations.has(m.message_id) &&
        this.projections.get(m.message_id)?.projection.status !== "visible",
    );
    const missingContext = [...projections]
      .filter(([, { projection }]) => projection.status === "missing-context")
      .map(([id]) => id);
    // No application callback or await between validation and atomic installation.
    this.overflow = !window && all.length > this.bounds.visible ? all : undefined;
    this.window = window;
    this.events = events;
    this.messages = messages;
    this.projections = projections;
    this.ordered =
      ordered.length === this.ordered.length &&
      ordered.every((m, i) => m === this.ordered[i])
        ? this.ordered
        : ordered;
    this.reactionView = reactionView;
    this.bytes = bytes;
    this.logicalClock = clock;
    this.missingContext = missingContext;
    this.truncated =
      !!window?.older ||
      !!window?.newer ||
      all.length > ordered.filter((m) => !m.deleted).length;
    if(casts)recordCasts(incoming,casts);
    return incoming;
  }
  clear() {
    this.window = undefined;
    this.events = new Map();
    this.messages = new Map();
    this.projections = new Map();
    this.ordered = [];
    this.overflow = undefined;
    this.reactionView = [];
    this.bytes = 0;
    this.logicalClock = 0n;
    this.missingContext = [];
    this.truncated = false;
  }
}
