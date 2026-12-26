import { z } from "zod";
import type { Message } from "../model";
import { linkedMediaKind, videoProvider } from "./media";

export const mediaPrefix = "ketju.media.v1 ";
const text = z
  .string()
  .trim()
  .min(1)
  .max(96)
  .refine((s) => !/[\x00-\x1f]/.test(s));
const id = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);
export function publicTrack(link: string) {
  if (!link.startsWith("https://") || /[\\\s]/.test(link)) return;
  const provider = videoProvider(link);
  if (provider) {
    const u = new URL(link);
    if (u.hash || provider.src.includes("&h=")) return;
    if (
      u.search &&
      !(u.pathname === "/watch" && /^\?v=[a-zA-Z0-9_-]{11}$/.test(u.search))
    )
      return;
    return provider.name;
  }
  const kind = linkedMediaKind(link);
  if (kind !== "video" && kind !== "audio") return;
  const u = new URL(link);
  if (u.search || u.hash || u.hostname.includes(":")) return;
  return kind;
}
const item = z.union([
  z.strictObject({
    name: text,
    url: z
      .string()
      .max(512)
      .refine((v) => !!publicTrack(v)),
  }),
  z.strictObject({ name: text, message: id, event: id, asset: id }),
]);
export const mediaSchema = z
  .strictObject({
    title: text,
    items: z.array(item).min(1).max(24),
    index: z.number().int().min(0).max(23),
    position: z.number().finite().min(0).max(604800),
    state: z.enum(["playing", "paused", "ended"]),
    revision: z.number().int().min(1).max(10000),
  })
  .refine((v) => v.index < v.items.length);
export type Program = z.infer<typeof mediaSchema>;
export function mediaBody(program: Program) {
  const body = mediaPrefix + JSON.stringify(mediaSchema.parse(program));
  // Reserve space in invitations for larger counters and fractional seek times.
  if (
    new TextEncoder().encode(body).length >
    (program.revision === 1 ? 3960 : 4000)
  )
    throw Error("media size");
  return body;
}
const parsed = new WeakMap<Message, Program | null>();
export function readProgram(row: Message): Program | undefined {
  if (
    !row.body.startsWith(mediaPrefix) ||
    row.body.length > 4000 ||
    row.deleted ||
    row.source?.event_type !== "message.created" ||
    row.source.body !== row.body ||
    row.source.actor_id !== row.sender_id ||
    row.source.channel_id !== row.channel_id ||
    row.source.message_id !== row.message_id ||
    (row.delivery && row.delivery !== "accepted")
  )
    return;
  if (parsed.has(row)) return parsed.get(row) ?? undefined;
  try {
    const data = mediaSchema.parse(
      JSON.parse(row.body.slice(mediaPrefix.length)),
    );
    if (
      (row.reply_to && row.source.thread_root_id !== row.reply_to) ||
      (data.revision === 1) === !!row.reply_to ||
      (data.revision === 1 && data.state === "ended") ||
      new TextEncoder().encode(row.body).length > 4000
    )
      throw Error();
    parsed.set(row, data);
    return data;
  } catch {
    parsed.set(row, null);
    return;
  }
}
export type Broadcast = { root: Message; row: Message; program: Program };
// The admitted sender of the immutable root alone controls this thread.
// Each command is a complete snapshot so interrupted clients need no replay.
const frames = new WeakMap<
  readonly Message[],
  ReadonlyMap<string, Broadcast>
>();
export function broadcasts(rows: readonly Message[]) {
  const known = frames.get(rows);
  if (known) return known;
  const map = new Map<string, Broadcast>();
  const replies: Message[] = [];
  for (const root of rows) {
    const program = readProgram(root);
    if (!program) continue;
    if (root.reply_to) replies.push(root);
    else map.set(root.message_id, { root, row: root, program });
  }
  for (const row of replies) {
    const current = map.get(row.reply_to);
    if (
      !current ||
      row.sender_id !== current.root.sender_id ||
      row.channel_id !== current.root.channel_id
    )
      continue;
    const next = readProgram(row)!;
    // Consent is for this exact list of destinations. End is terminal.
    if (
      current.program.state === "ended" ||
      !samePlaylist(current.program, next)
    )
      continue;
    if (
      next.state === "ended" ||
      next.revision > current.program.revision ||
      (next.revision === current.program.revision &&
        row.message_id > current.row.message_id)
    )
      map.set(row.reply_to, { root: current.root, row, program: next });
  }
  frames.set(rows, map);
  return map;
}
export function samePlaylist(a: Program, b: Program) {
  return (
    a.title === b.title && JSON.stringify(a.items) === JSON.stringify(b.items)
  );
}
export function broadcast(rows: readonly Message[], id: string) {
  return broadcasts(rows).get(id);
}
export function timeAt(frame: Broadcast, now = Date.now()) {
  const origin = Date.parse(frame.row.sent_at);
  return (
    frame.program.position +
    (frame.program.state === "playing" && Number.isFinite(origin)
      ? Math.max(0, now - origin) / 1000
      : 0)
  );
}
