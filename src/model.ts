import type { LiveCursor } from "boilstream-consumer";
import { MessageWindow } from "./message-window";

export type Person = {
  id: string;
  name: string;
  initials: string;
  email?: string;
  handle?: string;
  avatarUrl?: string;
  presence?: "active" | "away" | "busy" | "offline";
  status?: string;
  kind: "human" | "agent";
};
export type Message = {
  spell?: import("./chat/spells").Spell;
  delivery?: import("./chat/outbox").Outgoing["delivery"];
  deleted?: boolean;
  mentions?: readonly string[];
  /** Typed content retained intact for formatting, attachments and subsequent edits. */
  source?: import("./chat/schema").ChatEvent;
  also_in_channel?: string;
  message_id: string;
  channel_id: string;
  sender_id: string;
  sender_name: string;
  sender_kind: string;
  body: string;
  reply_to: string;
  sent_at: string;
};
export type Channel = {
  /** Edit form version hint only. Native admission governs every write. */
  directoryVersion?: string;
  roleManagementVersion?: string;
  missingTopicActions?: boolean;
  id: string;
  name: string;
  description: string;
  kind?: "channel" | "direct";
  /** Only present on a server-bound agent direct conversation. */
  agentPeer?: string;
  members?: string[];
  visibility?: "public" | "private";
  role?: "admin" | "writer" | "reader";
  memberRoles?: Record<string, "admin" | "writer" | "reader">;
};
export type TableRows = { toArray(): unknown[] };
/** A cursor and its fully applied bounded view are retained together. */
export class ChannelHistory {
  private active: MessageWindow;
  cursor?: LiveCursor;
  private staged: MessageWindow | null = null;
  constructor(readonly id: string) {
    this.active = new MessageWindow(id);
  }
  get rows(): ReadonlyMap<string, Message> {
    return this.active.rows;
  }
  get truncated() {
    return this.active.truncated;
  }
  begin() {
    this.staged = new MessageWindow(this.id);
  }
  snapshot(table: TableRows) {
    if (!this.staged) throw new Error("No snapshot");
    this.staged.apply(table);
  }
  complete() {
    if (!this.staged) throw new Error("No snapshot");
    this.active = this.staged;
    this.staged = null;
  }
  batch(table: TableRows, cursor: LiveCursor) {
    // The finite snapshot can finish after a live arrival. The window
    // deduplicates immutable message IDs and bounds both views.
    const incoming = this.active.apply(table);
    this.staged?.apply(table);
    this.cursor = cursor;
    return incoming;
  }
  discard() {
    this.staged = null;
  }
  invalidate() {
    this.cursor = undefined;
    this.discard();
  }
  clear() {
    this.active.clear();
    this.invalidate();
  }
  list() {
    return this.active.list();
  }
}
