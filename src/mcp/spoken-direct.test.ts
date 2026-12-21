// @vitest-environment node
import { expect, it } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { typedServerFixture } from "../../scripts/fixtures/typed-server";
import { ChatClient } from "../client";
import { agentTag } from "../chat/agent";
import { eventDraft, type AttributeValue } from "../chat/schema";
import { agentServer } from "./server";

// Synthetic admission only. The production scoped grant does not cover DMs.
it("carries a spoken DM through the SDK and matches the MCP result to the question", async () => {
  const dm = crypto.randomUUID(),
    other = crypto.randomUUID();
  const fixture = typedServerFixture([], false, [dm, other], {
    directPeers: new Map([
      [dm, "bob"],
      [other, "charlie"],
    ]),
  });
  const chat = new ChatClient(fixture.connection);
  const server = agentServer(chat, { name: "Aino" }, new Map([[dm, "write"]]));
  const host = new Client({ name: "synthetic-agent", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = (name: string, args: Record<string, unknown>) =>
    host.callTool({ name, arguments: args });
  const messages = () => chat.getSnapshot().channels[dm].messages;
  try {
    await Promise.all([server.connect(a), host.connect(b)]);
    chat.observeAll();
    await expect
      .poll(() =>
        Object.values(chat.getSnapshot().channels).map((c) => c.status),
      )
      .toEqual(["live", "live"]);
    expect(
      (await call("list_conversations", {})).structuredContent,
    ).toMatchObject({
      conversations: [{ id: dm, kind: "direct", ready: true, can_send: true }],
    });
    const first = await call("read_messages", { channel_id: dm });
    const question = crypto.randomUUID();
    const attributes = new Map<string, AttributeValue>();
    for (const [key, text] of Object.entries({
      kind: "request",
      correlation_id: question,
      reply_style: "spoken",
      locale: "fi",
    })) {
      attributes.set("agent." + key, {
        kind: 1,
        text,
        number: null,
        integer: null,
        json: null,
        boolean: null,
      });
    }
    const input = eventDraft({
      workspace_id: "work",
      channel_id: dm,
      actor_id: "bob",
      event_id: crypto.randomUUID(),
      message_id: question,
      event_type: "message.created",
      logical_clock: 1n,
      occurred_at: BigInt(Date.now()) * 1000n,
      body_format: "plain",
      body: "Mikä on Suomen pääkaupunki?",
      attributes,
    });
    fixture.push(input);
    const incoming = await call("read_messages", {
      channel_id: dm,
      after: (first.structuredContent as { cursor: string }).cursor,
      wait_ms: 2000,
    });
    expect(incoming.structuredContent).toMatchObject({
      messages: [
        {
          id: question,
          body: input.body,
          reply_guidance: expect.stringContaining("Finnish"),
          sender_verified: false,
        },
      ],
    });
    const result = {
      kind: "result",
      correlation_id: question,
      reply_to: question,
      request_id: crypto.randomUUID(),
      body: "Helsinki.",
    };
    expect((await call("read_messages", { channel_id: other })).isError).toBe(
      true,
    );
    expect(
      (
        await call("send_messages", {
          channel_id: other,
          messages: [{ request_id: "other", body: "Test" }],
        })
      ).isError,
    ).toBe(true);
    const sent = await call("send_messages", {
      channel_id: dm,
      messages: [result],
    });
    expect(sent.structuredContent).toMatchObject({
      receipts: [{ status: "accepted" }],
    });
    await expect.poll(() => messages().length).toBe(2);
    const answer = messages().find((m) => m.message_id !== question)!;
    expect(answer).toMatchObject({
      body: result.body,
      channel_id: dm,
      sender_id: "alice",
      source: { reply_to_id: question, thread_root_id: question },
    });
    expect(agentTag(answer.source, "kind")).toBe("result");
    expect(agentTag(answer.source, "correlation_id")).toBe(question);
    expect(chat.getSnapshot().channels[other].messages).toHaveLength(0);
    expect(
      JSON.stringify(
        (await call("read_messages", { channel_id: dm })).structuredContent,
      ),
    ).not.toContain("reply_guidance");
  } finally {
    await host.close();
    await server.close();
    chat.close();
    fixture.close();
  }
});
