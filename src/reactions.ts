import type { Message } from "./model.ts";
export type Reaction = {
  channelId: string;
  messageId: string;
  emoji: string;
  users: string[];
};
export type ReactionSnapshot = { revision: number; items: Reaction[] };
export type MessageAction =
  | {
      type: "reaction";
      channelId: string;
      messageId: string;
      emoji: string;
      active: boolean;
    }
  | {
      type: "forward";
      channelId: string;
      messageId: string;
      targetChannel: string;
      newMessageId: string;
      note?: string;
    };
export interface MessageService {
  snapshot(): Promise<ReactionSnapshot>;
  perform(
    action: MessageAction,
    signal: AbortSignal,
  ): Promise<ReactionSnapshot>;
  subscribe(listener: (snapshot: ReactionSnapshot) => void): () => void;
}
export function forwardedBody(row: Message, note = "") {
  if (typeof note !== "string" || note.length > 4000)
    throw Error("forwardTooLong");
  const author = row.sender_name.replace(/[\\`*_{}\[\]<>#]/g, "");
  return `${note.trim() ? note.trim() + "\n\n" : ""}> **${author}**\n> \n${row.body
    .split("\n")
    .map((line) => "> " + line)
    .join("\n")}`;
}
