import { z } from "zod";
import { linkedMediaKind } from "../chat/media";
import type { Message } from "../model";

// Public wire format. Normal scoped chat messages carry definitions and thread
// replies carry interactions. Older clients can still show their summary line.
export const widgetPrefix = "Ketju widget v1\n";
const key = z.string().regex(/^[a-z][a-z0-9_-]{0,31}$/);
const title = z.string().trim().min(1).max(100);
const date = z.iso.date();
const item = z.strictObject({
  id: key,
  label: title,
  detail: z.string().max(200).optional(),
  date: date.optional(),
  media: z.string().max(500).optional(),
  point: z
    .tuple([z.number().min(-90).max(90), z.number().min(-180).max(180)])
    .optional(),
});
const block = z.strictObject({
  id: key,
  title,
  type: z.enum([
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
    layout: z.string().max(1800).optional(),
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
    for (const b of value.blocks) {
      if (b.durationMinutes !== undefined && b.type !== "poll")
        invalid("Only polls have a voting duration");
      if (new Set(b.items.map((i) => i.id)).size !== b.items.length)
        invalid("Duplicate item ID");
      if (b.type === "game" && b.items.length !== 9)
        invalid("Use nine cells for a game");
      for (const i of b.items) {
        if (b.type === "calendar" && !i.date)
          invalid("Calendar entries need ISO dates");
        if (b.type === "map" && !i.point)
          invalid("Map places need latitude and longitude");
        if (b.type === "audio" || b.type === "video" || b.type === "image") {
          if (
            !i.media ||
            (!["sample:" + b.type, "sample:" + b.type + "-2"].includes(
              i.media,
            ) &&
              linkedMediaKind(i.media) !== b.type)
          )
            invalid(
              "Use a matching public HTTPS media file or sample:" + b.type,
            );
        } else if (i.media) invalid("Only playlist entries have media");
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
});
export const widgetAction = action;
export const widgetUpdate = z.strictObject({ definition: widgetDefinition });
export type WidgetUpdate = z.infer<typeof widgetUpdate>;
export type WidgetAction = z.infer<typeof action>;
const unpin = z.strictObject({ pinned: z.literal(false) });
export function widgetBody(
  value: Widget | WidgetAction | WidgetUpdate | { pinned: false },
) {
  const body = widgetPrefix + JSON.stringify(value);
  if (body.length > 4000) throw Error("Widget exceeds 4000 characters");
  return body;
}
export function readWidget(text: string, reply: boolean) {
  if (!text.startsWith(widgetPrefix) || text.length > 4000) return;
  try {
    const data: unknown = JSON.parse(text.slice(widgetPrefix.length));
    return reply
      ? (action.safeParse(data).data ??
          widgetUpdate.safeParse(data).data ??
          unpin.safeParse(data).data)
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
>;
const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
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
  const boards = [];
  let seen = 0;
  for (let n = roots.length - 1; n >= 0 && (archive || seen < pinLimit); n--) {
    const root = roots[n],
      initial = readWidget(root.body, false);
    let spec = initial;
    if (!spec || !("blocks" in spec)) continue;
    seen++;
    const changes = children.get(root.message_id) ?? [];
    const pinned =
      seen <= pinLimit &&
      !changes.some((r) => "pinned" in (readWidget(r.body, true) ?? {}));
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
    timedPolls(spec, root.sent_at);
    for (const edit of changes) {
      if (edit.sender_id !== root.sender_id) continue;
      const update = readWidget(edit.body, true);
      if (update && "definition" in update) {
        spec = update.definition;
        timedPolls(spec, edit.sent_at);
      }
    }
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
      if (!b?.items.some((i) => i.id === change.item)) continue;
      const deadline = deadlines.get(b.id);
      if (deadline !== undefined && !(Date.parse(row.sent_at) < deadline))
        continue;
      const actor = row.sender_id;
      if (change.point && (b.type !== "map" || !change.active)) continue;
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
    boards.push({ root, spec, values, played, locations, pinned, deadlines });
  }
  return boards;
}
export function widgetBoard(rows: readonly Activity[], channel: string) {
  return widgetBoards(rows, channel)[0] as
    ReturnType<typeof widgetBoards>[number] | undefined;
}
