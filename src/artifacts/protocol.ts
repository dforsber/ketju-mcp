import { z } from "zod";
import { visibleRecipient } from "../chat/audience";
import type { Channel, Message } from "../model";

export const prefix = "Ketju artifact v1\n";
export const maxBytes = 2 * 1024 * 1024;
export const fields = {
  title: z
    .string()
    .trim()
    .min(1)
    .max(100)
    .regex(/^[^\p{Cc}]+$/u),
  summary: z.string().max(320).optional(),
};
const version = z.strictObject({
  ...fields,
  asset: z.uuid(),
  sha256: z.string().regex(/^[a-f0-9]{64}$/),
  base: z.uuid().optional(),
});
const operation = z.union([
  version,
  z.strictObject({ restore: z.uuid(), base: z.uuid() }),
  z.strictObject({ pinned: z.boolean() }),
  z.strictObject({ archived: z.literal(true) }),
]);
export type Operation = z.infer<typeof operation>;
export type Revision = z.infer<typeof version> & {
  row: Message;
  content: Message;
  restoredFrom?: string;
};
export type Artifact = {
  root: Message;
  versions: Revision[];
  latest: Revision;
  pinned: boolean;
  archived: boolean;
};
export function manifest(data: Operation) {
  return prefix + JSON.stringify(operation.parse(data));
}
export function parseArtifact(row: Message): Operation | undefined {
  const event = row.source;
  if (
    !row.body.startsWith(prefix) ||
    row.body.length > 4000 ||
    row.deleted ||
    row.delivery ||
    event?.event_type !== "message.created" ||
    event.body_format !== "plain" ||
    event.body !== row.body ||
    event.channel_id !== row.channel_id ||
    event.message_id !== row.message_id ||
    event.actor_id !== row.sender_id ||
    event.expires_at ||
    ("creation_event_id" in row &&
      row.creation_event_id &&
      event.event_id !== row.creation_event_id) ||
    (event.thread_root_id ?? "") !== row.reply_to ||
    (event.reply_to_id ?? "") !== row.reply_to
  )
    return;
  try {
    const op = operation.parse(JSON.parse(row.body.slice(prefix.length)));
    if (!("asset" in op))
      return row.reply_to && !event.attachments.length ? op : undefined;
    const [file] = event.attachments;
    if (
      !!op.base !== !!row.reply_to ||
      event.attachments.length !== 1 ||
      file.attachment_id !== op.asset ||
      file.storage_ref !== "asset:" + op.asset ||
      file.mime_type !== "text/html" ||
      file.size_bytes < 1n ||
      file.size_bytes > BigInt(maxBytes)
    )
      return;
    return op;
  } catch {
    return;
  }
}

export function artifacts(
  rows: readonly Message[],
  channel: Pick<Channel, "kind" | "members" | "id">,
  viewer: string,
) {
  const index = new Map<string, Artifact>();
  const entries = rows
    .filter(
      (row) =>
        row.channel_id === channel.id &&
        row.body.startsWith(prefix) &&
        visibleRecipient(channel, viewer, row),
    )
    .sort((a, b) =>
      a.sent_at === b.sent_at
        ? a.message_id.localeCompare(b.message_id)
        : a.sent_at < b.sent_at
          ? -1
          : 1,
    );
  // Assemble roots first so a delayed root cannot be lost behind its replies.
  for (const row of entries) {
    if (row.reply_to || index.has(row.message_id)) continue;
    const op = parseArtifact(row);
    if (!op || !("asset" in op)) continue;
    const latest = { ...op, row, content: row };
    index.set(row.message_id, {
      root: row,
      latest,
      versions: [latest],
      archived: false,
      pinned: false,
    });
  }
  for (const row of entries) {
    const item = index.get(row.reply_to);
    if (
      !item ||
      item.archived ||
      row.sender_id !== item.root.sender_id ||
      row.source?.workspace_id !== item.root.source?.workspace_id
    )
      continue;
    const op = parseArtifact(row);
    if (!op) continue;
    if ("archived" in op) {
      item.archived = true;
      item.pinned = false;
    } else if ("pinned" in op) item.pinned = op.pinned;
    else if (op.base === item.latest.row.message_id) {
      if ("restore" in op) {
        const previous = item.versions.find(
          (v) => v.row.message_id === op.restore,
        );
        if (!previous) continue;
        item.latest = {
          ...previous,
          row,
          base: op.base,
          restoredFrom: op.restore,
        };
      } else item.latest = { ...op, row, content: row };
      item.versions.push(item.latest);
    }
  }
  return index;
}

export async function verifiedSource(blob: Blob, revision: Revision) {
  if (
    blob.type !== "text/html" ||
    blob.size > maxBytes ||
    BigInt(blob.size) !== revision.content.source?.attachments[0]?.size_bytes
  )
    throw Error("Invalid artifact");
  const bytes = await blob.arrayBuffer();
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  if (
    Array.from(hash, (b) => b.toString(16).padStart(2, "0")).join("") !==
    revision.sha256
  )
    throw Error("Invalid artifact");
  return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
    bytes,
  );
}
