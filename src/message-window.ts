import type { Message, TableRows } from "./model";

const fields = [
  "message_id",
  "channel_id",
  "sender_id",
  "sender_name",
  "sender_kind",
  "body",
  "reply_to",
  "sent_at",
] as const;
const timestamp =
  /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/;
function validTimestamp(value: string) {
  const match = timestamp.exec(value);
  if (!match || !Number.isFinite(Date.parse(value))) return false;
  const calendar = new Date(match[1] + "Z");
  return (
    Number.isFinite(+calendar) &&
    calendar.toISOString().slice(0, 19) === match[1]
  );
}
function instant(value: string): bigint {
  const match = timestamp.exec(value);
  const milliseconds = Date.parse(value);
  if (!match || !Number.isFinite(milliseconds))
    throw Error("Invalid message timestamp");
  return (
    BigInt(milliseconds) * 1_000_000n +
    BigInt((match[2] || "").padEnd(9, "0").slice(3))
  );
}
export const compareMessages = (a: Message, b: Message) => {
  const left = instant(a.sent_at),
    right = instant(b.sent_at);
  return left < right
    ? -1
    : left > right
      ? 1
      : a.message_id < b.message_id
        ? -1
        : a.message_id > b.message_id
          ? 1
          : 0;
};

/** Validate the entire incoming batch before touching application state. */
export function prepareMessages(
  channel: string,
  table: TableRows,
  existing: ReadonlyMap<string, Message>,
): Message[] {
  const added = new Map<string, Message>();
  for (const raw of table.toArray()) {
    if (!raw || typeof raw !== "object") throw new Error("Invalid message");
    const row = raw as Message;
    if (
      fields.some((k) => typeof row[k] !== "string") ||
      row.channel_id !== channel ||
      !row.message_id ||
      row.body.length > 4000 ||
      fields.some((k) => k !== "body" && row[k].length > 256) ||
      !validTimestamp(row.sent_at)
    )
      throw new Error("Invalid message");
    if (
      row.also_in_channel !== undefined &&
      row.also_in_channel !== "" &&
      row.also_in_channel !== "true"
    )
      throw new Error("Invalid channel share");
    const before = added.get(row.message_id) ?? existing.get(row.message_id);
    if (before) {
      if (
        fields.some((k) => before[k] !== row[k]) ||
        (before.also_in_channel || "") !== (row.also_in_channel || "")
      )
        throw new Error("Conflicting message ID");
    } else {
      added.set(row.message_id, {
        ...Object.fromEntries(fields.map((k) => [k, row[k]])),
        also_in_channel: row.also_in_channel || "",
      } as Message);
    }
  }
  return [...added.values()].sort(compareMessages);
}

/** Merge two sorted windows, retaining references to immutable message values. */
export function mergeMessageWindow(
  current: readonly Message[],
  incoming: readonly Message[],
  limit: number,
): Message[] {
  if (!Number.isSafeInteger(limit) || limit < 1)
    throw new Error("Invalid window limit");
  const next: Message[] = [];
  let a = current.length - 1,
    b = incoming.length - 1;
  while (next.length < limit && (a >= 0 || b >= 0)) {
    if (b < 0 || (a >= 0 && compareMessages(current[a], incoming[b]) >= 0))
      next.push(current[a--]);
    else next.push(incoming[b--]);
  }
  return next.reverse();
}

export class MessageWindow {
  readonly rows = new Map<string, Message>();
  truncated = false;
  private ordered: Message[] = [];
  constructor(
    readonly channel: string,
    readonly limit = 1000,
  ) {}
  apply(table: TableRows) {
    const incoming = prepareMessages(this.channel, table, this.rows);
    if (!incoming.length) return incoming;
    const recent = mergeMessageWindow(this.ordered, incoming, this.limit);
    const candidates = new Map(this.rows);
    for (const row of incoming) candidates.set(row.message_id, row);
    const retained = new Map(recent.map((row) => [row.message_id, row]));
    // Keep parent context separately from the recent-message budget. Traversal
    // is bounded, cycle-safe, and releases parents when no retained reply needs them.
    for (const row of retained.values()) {
      if (retained.size >= this.limit * 2) break;
      const parent = candidates.get(row.reply_to);
      if (parent) retained.set(parent.message_id, parent);
    }
    const next = [...retained.values()].sort(compareMessages);
    // All validation/allocation is complete. There are no callbacks or awaits
    // between installing rows and their ordered view.
    this.rows.clear();
    for (const row of next) this.rows.set(row.message_id, row);
    this.ordered = next;
    this.truncated ||= candidates.size > retained.size;
    return incoming;
  }
  clear() {
    this.rows.clear();
    this.ordered = [];
    this.truncated = false;
  }
  list() {
    return this.ordered;
  }
}
