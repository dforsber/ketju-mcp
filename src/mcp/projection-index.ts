import type { Message } from "../model";

// Snapshot arrays are immutable. Index only the exact authorized projection
// and allow the entire index to expire when its snapshot disappears.
const indexes = new WeakMap<readonly Message[], ReadonlyMap<string, Message>>();

export function messagesById(rows: readonly Message[]): ReadonlyMap<string, Message> {
  const prior = indexes.get(rows);
  if (prior) return prior;
  const index = new Map<string, Message>();
  for (const row of rows) index.set(row.message_id, row);
  indexes.set(rows, index);
  return index;
}
