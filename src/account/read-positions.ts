import type { Message } from "../model";

// The same creation order as TypedConversation, including microsecond ties.
// Only a position is stored, never message text, names or permissions.
const position = (message: Message) =>
  message.sent_at + "/" + message.message_id;
export function readPositions(
  binding: (channel: string) => string | undefined,
) {
  const values = new Map<string, string>();
  function current(key: string) {
    if (!values.has(key)) {
      try {
        const value = localStorage.getItem("ac.read.v1." + key);
        if (
          value !== null &&
          value.length <= 128 &&
          (!value ||
            /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3,6}Z\/[\w-]+$/.test(value))
        )
          values.set(key, value);
      } catch {
        /* Optional device preference */
      }
    }
    return values.get(key);
  }
  function mark(id: string, last?: Message, rewind = false) {
    const key = binding(id);
    if (!key) return;
    const value = last ? position(last) : "";
    const old = current(key);
    if (old !== undefined && (value === old || (!rewind && value < old)))
      return;
    values.set(key, value);
    try {
      localStorage.setItem("ac.read.v1." + key, value);
    } catch {
      /* Continue in memory when storage is disabled. */
    }
  }
  return {
    mark,
    catchUp(id: string, rows: readonly Message[], self: string) {
      const key = binding(id);
      if (!key) return [];
      const read = current(key);
      if (read === undefined) {
        // First admission establishes a baseline, not a backlog of alerts.
        mark(id, rows.at(-1));
        return [];
      }
      return rows.filter(
        (row) => row.sender_id !== self && !row.deleted && position(row) > read,
      );
    },
  };
}
