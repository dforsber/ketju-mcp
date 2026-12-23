import { z } from "zod";
import { widgetMediaKind } from "./media";
import type { Channel, Message } from "../model";

// Public wire format. Normal scoped chat messages carry definitions and thread
// replies carry interactions. Older clients can still show their summary line.
export const widgetPrefix = "Ketju widget v1\n";
const key = z.string().regex(/^[a-z][a-z0-9_-]{0,31}$/);
const title = z.string().trim().min(1).max(100);
const date = z.iso.date();
const item = z.strictObject({
  id: key,
  label: title,
  field: z.literal("text").optional(),
  detail: z.string().max(200).optional(),
  date: date.optional(),
  media: z.string().min(1).max(3000).optional(),
  mediaType: z.enum(["image", "audio", "video", "file"]).optional(),
  point: z
    .tuple([z.number().min(-90).max(90), z.number().min(-180).max(180)])
    .optional(),
});
const block = z.strictObject({
  id: key,
  title,
  type: z.enum([
    "app",
    "tasks",
    "poll",
    "calendar",
    "audio",
    "video",
    "image",
    "map",
    "game",
  ]),
  durationMinutes: z.number().int().min(1).max(10080).optional(),
  items: z.array(item).min(1).max(24),
});
export const widgetDefinition = z
  .strictObject({
    title,
    layout: z.string().max(2400).optional(),
    presentation: z.literal("html").optional(),
    summary: z.string().max(220).optional(),
    accent: z
      .enum(["teal", "amber", "indigo", "rose", "green", "blue"])
      .default("teal"),
    blocks: z.array(block).min(1).max(6),
  })
  .superRefine((value, ctx) => {
    const invalid = (message: string) =>
      ctx.addIssue({ code: "custom", message });
    if (new Set(value.blocks.map((b) => b.id)).size !== value.blocks.length)
      invalid("Duplicate block ID");
    if (value.presentation && !value.layout?.trim())
      invalid("HTML applications need a layout");
    for (const b of value.blocks) {
      if (b.durationMinutes !== undefined && b.type !== "poll")
        invalid("Only polls have a voting duration");
      if (new Set(b.items.map((i) => i.id)).size !== b.items.length)
        invalid("Duplicate item ID");
      if (b.type === "game" && b.items.length !== 9)
        invalid("Use nine cells for a game");
      for (const i of b.items) {
        if (i.field && b.type !== "app")
          invalid("Text fields belong to app blocks");
        if (b.type === "calendar" && !i.date)
          invalid("Calendar entries need ISO dates");
        if (b.type === "map" && !i.point)
          invalid("Map places need latitude and longitude");
        const needsMedia =
          ["image", "audio", "video"].includes(b.type) ||
          i.media !== undefined ||
          i.mediaType !== undefined;
        if (needsMedia && !widgetMediaKind(i, b.type))
          invalid(
            "Use a matching public HTTPS source, packaged sample, or typed channel attachment reference",
          );
      }
    }
  });
export type Widget = z.infer<typeof widgetDefinition>;
export type Block = Widget["blocks"][number];
const point = z.tuple([
  z.number().min(-90).max(90),
  z.number().min(-180).max(180),
]);
const action = z.strictObject({
  block: key,
  item: key,
  active: z.boolean(),
  point: point.optional(),
  value: z.string().trim().min(1).max(200).optional(),
});
export const widgetAction = action;
export const widgetUpdate = z.strictObject({ definition: widgetDefinition });
export type WidgetUpdate = z.infer<typeof widgetUpdate>;
export type WidgetAction = z.infer<typeof action>;
export function acceptsAction(block: Block | undefined, action: WidgetAction) {
  const item = block?.items.find((i) => i.id === action.item);
  if (!item || (action.point && (block?.type !== "map" || !action.active)))
    return false;
  if (item.field) return action.active === (action.value !== undefined);
  return (
    action.value === undefined && (block?.type !== "game" || action.active)
  );
}
const placement = z.strictObject({ pinned: z.boolean() });
export const repinBody = widgetPrefix + '{"pinned":true}';
export function widgetBody(
  value: Widget | WidgetAction | WidgetUpdate | { pinned: boolean },
) {
  const body = widgetPrefix + JSON.stringify(value);
  if (body.length > 4000) throw Error("Widget exceeds 4000 characters");
  return body;
}
export function readWidget(text: string, reply: boolean) {
  if (!text.startsWith(widgetPrefix) || text.length > 4000) return;
  try {
    const data: unknown = JSON.parse(text.slice(widgetPrefix.length));
    // Placement ordering in the bounded history index uses this canonical
    // wire representation. The SDK and all room controls emit it.
    if (reply && (data as {pinned?: unknown} | null)?.pinned === true && text !== repinBody) return;
    return reply
      ? (action.safeParse(data).data ??
          widgetUpdate.safeParse(data).data ??
          placement.safeParse(data).data)
      : widgetDefinition.safeParse(data).data;
  } catch {
    return;
  }
}

export type Activity = Pick<
  Message,
  | "body"
  | "channel_id"
  | "sender_id"
  | "message_id"
  | "reply_to"
  | "sent_at"
  | "deleted"
  | "source"
  | "delivery"
>;
const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
export function widgetRows(
  channel: Pick<Channel, "id" | "kind" | "members">,
  viewer: string,
  ...sources: (readonly Activity[] | undefined)[]
) {
  const merged = new Map<string, Activity>();
  for (const source of sources) {
    for (const row of source ?? []) {
      if (row.channel_id !== channel.id) continue;
      const recipient = row.source?.recipient_id;
      const visible = !recipient || (channel.kind === "direct" &&
        (recipient === viewer || (row.sender_id === viewer && channel.members?.includes(recipient))));
      if (!row.deleted && !row.delivery && !row.source?.expires_at && visible && row.body.startsWith(widgetPrefix))
        merged.set(row.message_id, row);
      else merged.delete(row.message_id);
    }
  }
  return [...merged.values()];
}
export const pinLimit = 2;
export function widgetBoards(
  rows: readonly Activity[],
  channel: string,
  archive = false,
) {
  // Sort a bounded, already-scoped projection. Incoming and cached Arrow rows
  // can arrive in opposite orders. Ingest order never breaks ties.
  const sorted = rows
    .filter(
      (r) =>
        !r.deleted &&
        r.channel_id === channel &&
        r.body.startsWith(widgetPrefix),
    )
    .sort(
      (a, b) =>
        compare(a.sent_at, b.sent_at) || compare(a.message_id, b.message_id),
    );
  const roots = sorted.filter((r) => !r.reply_to);
  const children = new Map<string, Activity[]>();
  for (const row of sorted)
    if (row.reply_to) {
      const group = children.get(row.reply_to);
      if (group) group.push(row);
      else children.set(row.reply_to, [row]);
    }
  // Slot order follows initial pins and explicit re-pins. Removing a pin
  // leaves its slot empty until a participant pins another app.
  const positions = new Map(roots.map(root => [root.message_id, { at: root.sent_at, on: true }]));
  for (const row of sorted) {
    if (!row.reply_to) continue;
    const position = positions.get(row.reply_to);
    const change = readWidget(row.body, true);
    if (!position || !change || !("pinned" in change)) continue;
    position.on = change.pinned;
    if (change.pinned) position.at = row.sent_at;
  }
  roots.sort((a, b) => compare(positions.get(a.message_id)!.at, positions.get(b.message_id)!.at)
    || compare(a.message_id, b.message_id));
  const boards = [];
  let seen = 0;
  for (let n = roots.length - 1; n >= 0 && (archive || seen < pinLimit); n--) {
    const root = roots[n];
    let spec = readWidget(root.body, false);
    if (!spec || !("blocks" in spec)) continue;
    const changes = children.get(root.message_id) ?? [];
    const pinned = ++seen <= pinLimit && positions.get(root.message_id)!.on;
    if (!archive && !pinned) continue;
    // The first author definition to set a timer fixes its deadline. Reopening,
    // reordering or renaming an option must never start another voting period.
    const deadlines = new Map<string, number>();
    function timedPolls(def: Widget, timestamp: string) {
      for (const block of def.blocks) {
        if (block.durationMinutes && !deadlines.has(block.id))
          deadlines.set(
            block.id,
            Date.parse(timestamp) + block.durationMinutes * 60_000,
          );
      }
    }
    const versions = [{ row: root, spec }];
    timedPolls(spec, root.sent_at);
    for (const edit of changes) {
      if (edit.sender_id !== root.sender_id) continue;
      const update = readWidget(edit.body, true);
      if (update && "definition" in update) {
        spec = update.definition;
        versions.push({ row: edit, spec });
        timedPolls(spec, edit.sent_at);
      }
    }
    const fields = new Map<string, string>();
    const values = new Map<string, Set<string>>();
    const locations = new Map<string, Map<string, [number, number]>>();
    const played = new Map<
      string,
      { players: string[]; cells: Map<string, string>; winner?: string }
    >();
    for (const row of changes) {
      const change = readWidget(row.body, true);
      if (!change || !("active" in change)) continue;
      const b = spec.blocks.find((b) => b.id === change.block);
      if (!b || !acceptsAction(b, change)) continue;
      const deadline = deadlines.get(b.id);
      if (deadline !== undefined && !(Date.parse(row.sent_at) < deadline))
        continue;
      const actor = row.sender_id;
      if (b.items.find((i) => i.id === change.item)?.field) {
        const key = b.id + "/" + change.item;
        if (change.value !== undefined) fields.set(key, change.value);
        else fields.delete(key);
        continue;
      }
      if (b.type === "map") {
        const markers =
          locations.get(b.id) ?? new Map<string, [number, number]>();
        if (change.point) markers.set(actor, change.point);
        else if (
          change.active ||
          values.get(b.id + "/" + change.item)?.has(actor)
        )
          markers.delete(actor);
        locations.set(b.id, markers);
      }
      if (b.type === "game") {
        const game = played.get(b.id) ?? {
          players: [],
          cells: new Map<string, string>(),
          winner: undefined,
        };
        if (!change.active || game.winner || game.cells.has(change.item))
          continue;
        const turn = game.cells.size % 2;
        if (
          game.players.includes(actor)
            ? game.players[turn] !== actor
            : turn !== game.players.length
        )
          continue;
        if (!game.players.includes(actor)) game.players.push(actor);
        game.cells.set(change.item, actor);
        const wins = [
          [0, 1, 2],
          [3, 4, 5],
          [6, 7, 8],
          [0, 3, 6],
          [1, 4, 7],
          [2, 5, 8],
          [0, 4, 8],
          [2, 4, 6],
        ];
        if (
          wins.some((line) =>
            line.every((i) => game.cells.get(b.items[i].id) === actor),
          )
        )
          game.winner = actor;
        played.set(b.id, game);
      } else {
        if (b.type === "map" && change.active)
          for (const i of b.items) values.get(b.id + "/" + i.id)?.delete(actor);
        const slot = b.id + "/" + change.item;
        const users = values.get(slot) ?? new Set<string>();
        if (change.active) users.add(actor);
        else users.delete(actor);
        values.set(slot, users);
      }
    }
    boards.push({
      root,
      spec,
      values,
      played,
      locations,
      pinned,
      deadlines,
      versions,
      fields,
    });
  }
  return boards;
}
export function widgetBoard(rows: readonly Activity[], channel: string) {
  return widgetBoards(rows, channel)[0] as
    ReturnType<typeof widgetBoards>[number] | undefined;
}
