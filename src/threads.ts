import type { Message } from "./model";
export type Thread = { id: string; parent?: Message; replies: Message[] };
/** Index only this history snapshot: a later parent or edit must be re-resolved.
 * Null marks a path into a cycle, whose rows each retain their own root. */
function threadIndex(rows: Message[]) {
  const byId = new Map(rows.map((r) => [r.message_id, r]));
  const roots = new Map<string, string | null>();
  function resolve(row: Message): string {
    let current = row,
      root: string | null;
    const path = new Set<string>();
    for (;;) {
      const id = current.message_id;
      if (roots.has(id)) {
        root = roots.get(id)!;
        break;
      }
      if (path.has(id)) {
        root = null;
        break;
      }
      path.add(id);
      const parent = current.reply_to;
      if (!parent) {
        root = id;
        break;
      }
      const next = byId.get(parent);
      if (!next) {
        root = parent;
        break;
      }
      current = next;
    }
    for (const id of path) roots.set(id, root);
    return root ?? row.message_id;
  }
  return { byId, resolve };
}
export function threadsFor(rows: Message[]): Map<string, Thread> {
  return indexedThreads(rows).threads;
}
function indexedThreads(rows: Message[]) {
  const result = new Map<string, Thread>();
  const { byId, resolve } = threadIndex(rows);
  for (const row of rows) {
    const id = resolve(row);
    if (!result.has(id))
      result.set(id, { id, parent: byId.get(id), replies: [] });
    if (id !== row.message_id) result.get(id)!.replies.push(row);
  }
  return { threads: result, resolve };
}
