import type { ChatEvent } from "./schema";

export type MessageState = Readonly<{
  created?: ChatEvent;
  content?: ChatEvent;
  deleted: boolean;
  clock: bigint;
  pending: readonly ChatEvent[];
  reactions: ReadonlyMap<string, ChatEvent>;
}>;
export type MessageView = Readonly<{
  status: "missing-context" | "deleted" | "visible";
  created?: ChatEvent;
  content?: ChatEvent;
  reactions: readonly ChatEvent[];
}>;
/** Code-point order equals UTF-8 byte order for well-formed Unicode. No locale. */
function compareId(a: string, b: string): number {
  const left = a[Symbol.iterator](),
    right = b[Symbol.iterator]();
  for (;;) {
    const x = left.next(),
      y = right.next();
    if (x.done || y.done) return Number(y.done) - Number(x.done);
    const delta = x.value.codePointAt(0)! - y.value.codePointAt(0)!;
    if (delta) return delta;
  }
}
export function reactionKey(e:ChatEvent){
  return `${e.actor_id.length}:${e.actor_id}${e.emoji}`;
}
export function compareEvents(a: ChatEvent, b: ChatEvent) {
  return (
    (a.logical_clock < b.logical_clock
      ? -1
      : a.logical_clock > b.logical_clock
        ? 1
        : 0) ||
    compareId(a.actor_id, b.actor_id) ||
    compareId(a.event_id, b.event_id)
  );
}
/** Exact application identity, not authentication. No serialization or key allocation. */
export function matchesMessageSource(created: ChatEvent, event: ChatEvent) {
  return (
    created.workspace_id === event.workspace_id &&
    created.channel_id === event.channel_id &&
    created.message_id === event.message_id &&
    created.source_actor_id !== null &&
    created.source_occurred_at !== null &&
    created.source_actor_id === event.source_actor_id &&
    created.source_occurred_at === event.source_occurred_at
  );
}
/** Only applicable events advance a target's mutation clock. Incomplete history
 * has no known original yet; callers must reconcile it before sending mutations. */
export function messageClock(state: MessageState | undefined) {
  return state?.clock ?? 0n;
}
function validateRelationships(created: ChatEvent, edit: ChatEvent) {
  if (
    [
      "thread_root_id",
      "reply_to_id",
      "crosspost_id",
      "origin_channel_id",
      "origin_message_id",
    ].some((k) => edit[k as keyof ChatEvent] !== created[k as keyof ChatEvent])
  )
    throw Error("Immutable message relationship");
}

/** Caller supplies one message's validated, deduplicated mutations under a
 * bounded exact ID index. Before creation every pending edit needs validation.
 * Afterwards keep only winners, including reaction removals and deletion. */
export function foldIndexedMessage(
  state: MessageState | undefined,
  batch: readonly ChatEvent[],
): MessageState {
  let created = state?.created;
  for (const e of batch) {
    if (e.event_type !== "message.created" && e.event_type !== "link.shared")
      continue;
    if (created) throw Error("Conflicting message creation");
    created = e;
  }
  if (!created)
    return {
      deleted: false,
      clock: 0n,
      reactions: new Map(),
      pending: state ? [...state.pending, ...batch] : batch,
    };
  let clock = state?.clock ?? created.logical_clock;
  if (clock < created.logical_clock) clock = created.logical_clock;
  let content = state?.content ?? created;
  let deleted = state?.deleted ?? false;
  let changed: Map<string, ChatEvent> | undefined;
  for (const events of [state?.pending ?? [], batch]) {
    for (const e of events) {
      if (e === created || !matchesMessageSource(created, e)) continue;
      if (e.actor_id !== created.actor_id && e.event_type !== "reaction.set")
        continue;
      if (e.logical_clock > clock) clock = e.logical_clock;
      if (e.event_type === "message.deleted") deleted = true;
      if (e.event_type === "message.edited") {
        validateRelationships(created, e);
        if (compareEvents(e, content) > 0) content = e;
      }
      if (
        !deleted &&
        e.event_type === "reaction.set" &&
        compareEvents(e, created) > 0
      ) {
        const key = reactionKey(e);
        const current = (changed ?? state?.reactions)?.get(key);
        if (!current || compareEvents(e, current) > 0) {
          changed ??= new Map(state?.reactions);
          changed.set(key, e);
        }
      }
    }
  }
  return {
    created,
    content: deleted ? undefined : content,
    deleted,
    clock,
    pending: [],
    reactions: deleted ? new Map() : (changed ?? state?.reactions ?? new Map()),
  };
}

/** A visible result describes the supplied context only; the caller must track
 * whether history is complete before presenting it as authoritative current state.
 * Author comparisons are application semantics, not authenticated provenance.
 */
export function projectMessage(state: MessageState): MessageView {
  const { created, content, deleted, reactions } = state;
  if (!created) return { status: "missing-context", reactions: [] };
  if (deleted) return { status: "deleted", created, reactions: [] };
  return {
    status: "visible",
    created,
    content,
    reactions: [...reactions.values()]
      .filter((e) => e.reaction_active)
      .sort(compareEvents),
  };
}
