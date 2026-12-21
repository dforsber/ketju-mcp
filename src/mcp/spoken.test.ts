// @vitest-environment node
import { expect, it } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { agentServer } from "./server";
import { eventDraft, type AttributeValue } from "../chat/schema";
import { TypedConversation } from "../chat/conversation";
import type { ChatClient } from "../client";

it("keeps spoken guidance scoped to the matching incoming question", async () => {
  const channel_id = crypto.randomUUID();
  const scope = { channelId: channel_id, workspaceId: crypto.randomUUID() };
  const room = new TypedConversation(scope);
  const sub = new Set<() => void>();
  const server = agentServer(
    {
      connection: { person: { id: "local" }, typed: {} },
      subscribe(f: () => void) {
        sub.add(f);
        return () => sub.delete(f);
      },
      getSnapshot: () => ({
        channels: {
          [channel_id]: {
            channel: { id: channel_id },
            status: "live",
            messages: room.list(),
          },
        },
      }),
      close() {},
    } as unknown as ChatClient,
    { name: "Aino" },
    new Map([[channel_id, "read"]]),
  );
  const client = new Client({ name: "host", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([server.connect(a), client.connect(b)]);
    const read = (after?: string) =>
      client.callTool({
        name: "read_messages",
        arguments: { channel_id, after },
      });
    const start = await read();
    const inputs = [
      ["spoken", "fi"],
      ["spoken", "en"],
      ["other", "fi"],
      ["spoken", "test"],
      ["spoken", "en", "other"],
      ["", ""],
    ];
    room.apply(
      inputs.map(([reply_style, locale, wrong], i) => {
        const message_id = crypto.randomUUID();
        const attributes = new Map<string, AttributeValue>();
        for (const [k, text] of Object.entries({
          reply_style,
          locale,
          kind: "request",
          correlation_id: wrong || message_id,
        })) {
          if (text)
            attributes.set("agent." + k, {
              kind: 1,
              text,
              number: null,
              integer: null,
              json: null,
              boolean: null,
            });
        }
        return eventDraft({
          workspace_id: scope.workspaceId,
          channel_id,
          message_id,
          event_id: crypto.randomUUID(),
          actor_id: "speaker",
          event_type: "message.created",
          logical_clock: 1n,
          occurred_at: BigInt(100 + i),
          body: "test",
          body_format: "plain",
          attributes,
        });
      }),
    );
    sub.forEach((f) => f());
    const r = await read(
      (start.structuredContent as { cursor: string }).cursor,
    );
    const data = r.structuredContent as {
      messages: { reply_guidance?: string }[];
    };
    expect(data.messages.map((m) => m.reply_guidance)).toEqual([
      expect.stringContaining("Finnish"),
      expect.stringContaining("English"),
      undefined,
      undefined,
      undefined,
      undefined,
    ]);
    expect(data.messages[0].reply_guidance).toContain(
      "one short sentence, at most 12 words",
    );
    expect(data.messages[0].reply_guidance).toContain("No speaker label");
    expect(r.content).toEqual([{ type: "text", text: JSON.stringify(data) }]);
    expect(JSON.stringify(await read())).not.toContain("reply_guidance");
  } finally {
    await client.close();
    await server.close();
  }
});
