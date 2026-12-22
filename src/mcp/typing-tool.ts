import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import type { ChatEvent, TopicScope } from "../chat/schema";
import { TypingSender } from "../chat/typing-sender";

const input = z.strictObject({
  channel_id: z.string().min(1).max(128),
  thread_root: z.string().uuid().optional(),
  active: z.boolean(),
});
type Target = {
  scope: TopicScope;
  actor: string;
  send(event: ChatEvent, signal: AbortSignal): Promise<boolean>;
};
type Slot = {
  primary?: (id: string) => Target | undefined;
  owner?: (id: string) => Target | undefined;
};
const slots = new WeakMap<McpServer, Slot>();
export function typingTool(server: McpServer) {
  const prior = slots.get(server);
  if (prior) return prior;
  const slot: Slot = {},
    sender = new TypingSender();
  slots.set(server, slot);
  server.registerTool(
    "set_typing",
    {
      description:
        "Signal active composition in the exact writable conversation. Use only if list_conversations advertises typing_events. No message content, retry or public fallback.",
      inputSchema: input,
    },
    async ({ channel_id, thread_root, active }, { signal }) => {
      try {
        const target = slot.owner?.(channel_id) ?? slot.primary?.(channel_id);
        if (!target || target.scope.channelId !== channel_id) throw Error();
        const event = sender.next(
          target.scope,
          target.actor,
          thread_root ?? null,
          active,
        );
        if (
          event &&
          !(await target.send(
            event,
            AbortSignal.any([signal, AbortSignal.timeout(3000)]),
          ))
        )
          throw Error();
        return {
          structuredContent: { accepted: true },
          content: [{ type: "text", text: "OK" }],
        };
      } catch {
        return {
          isError: true,
          content: [{ type: "text", text: "Typing unavailable." }],
        };
      }
    },
  );
  return slot;
}
