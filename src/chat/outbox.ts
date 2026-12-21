import type { Message } from "../model";

// Private outgoing text only. Never copy remote history, grants, files,
// account names or tokens into the draft store. The history reducer owns echoes.
export type Outgoing = Pick<
  Message,
  | "message_id"
  | "channel_id"
  | "reply_to"
  | "sent_at"
  | "body"
  | "spell"
  | "also_in_channel"
> & {
  delivery: "queued" | "sending" | "uncertain" | "accepted";
};
export interface Outbox {
  load(channel: string): Promise<Outgoing[]>;
  put(row: Outgoing): Promise<void>;
  remove(channel: string, id: string): Promise<void>;
}
