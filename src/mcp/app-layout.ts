import {
  layoutKey,
  layoutSchema,
  maxAgeMs,
  type WindowLayout,
} from "../layout/protocol";
import type { Channel, Message } from "../model";
import { Refused } from "./outbox";

type Role = "owner" | "primary" | "read_only";

// A layout is an untrusted sizing hint. Derive destinations exclusively from
// the current session, even when projecting a recovered private message.
export function appLayout(
  dm: Channel,
  workspace: string,
  actor: string,
  rows: readonly Message[],
  roleFor: (id: string) => Role | undefined,
  now = Date.now(),
) {
  const members = dm.members;
  const owner = members?.find((id) => id !== actor);
  if (
    dm.kind !== "direct" ||
    dm.visibility !== "private" ||
    !owner ||
    members?.length !== 2 ||
    !members.includes(actor)
  )
    throw new Refused("Use the delegated private owner conversation.");
  const byWindow = new Map<string, WindowLayout>();
  for (let i = rows.length - 1; i >= Math.max(0, rows.length - 128); i--) {
    const row = rows[i],
      event = row.source;
    if (
      row.deleted ||
      row.delivery ||
      row.sender_id !== owner ||
      row.channel_id !== dm.id ||
      event?.workspace_id !== workspace ||
      event.channel_id !== dm.id ||
      event.actor_id !== owner ||
      event.event_type !== "message.created" ||
      event.message_id !== row.message_id ||
      event.expires_at !== null
    )
      continue;
    const attr = event.attributes.get(layoutKey);
    if (attr?.kind !== 5 || !attr.json || attr.json.length > 8192) continue;
    let raw: unknown;
    try {
      raw = JSON.parse(attr.json);
    } catch {
      continue;
    }
    const layout = layoutSchema.safeParse(raw).data;
    if (
      !layout ||
      layout.captured_ms > now + 5000 ||
      now - layout.captured_ms >= maxAgeMs ||
      Math.abs(layout.captured_ms - Number(event.occurred_at / 1000n)) >
        maxAgeMs ||
      layout.panes.some(
        (p) =>
          p.x + p.width > layout.width ||
          p.y + p.height > layout.height ||
          p.content_width > p.width ||
          p.content_height > p.height,
      )
    )
      continue;
    if ((byWindow.get(layout.window_id)?.captured_ms ?? 0) < layout.captured_ms)
      byWindow.set(layout.window_id, layout);
  }
  const windows = Array.from(byWindow.values())
    .sort((a, b) => b.captured_ms - a.captured_ms)
    .slice(0, 8)
    .map((window) => ({
      ...window,
      expires_ms: window.captured_ms + maxAgeMs,
      panes: window.panes.flatMap((pane) => {
        const role = roleFor(pane.channel_id);
        return role ? [{ ...pane, role }] : [];
      }),
    }));
  return {
    source: "owner_dm",
    live: false,
    units: "css_px",
    windows,
    guidance:
      "Recent private snapshots only. Missing means unknown. Size for the narrowest pane per conversation and allow reflow. Never disclose layout or infer permission to post, pin or change views.",
  };
}
