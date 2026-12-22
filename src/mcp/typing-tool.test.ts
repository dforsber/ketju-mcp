// @vitest-environment node
import { expect, it, vi } from "vitest";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { attachOwnerMessage } from "./owner-message";
import { typingTool } from "./typing-tool";
import { decodeChatEvents } from "../chat/codec";
import type { BoundAccess } from "./bound-access";
import type { ReadGrant } from "./delegated";
import type { Conversations } from "./conversations";

it("uses the retained owner writer exclusively, refuses stale and unknown targets", async () => {
  const grant = {
    catalog: crypto.randomUUID(),
    persona: crypto.randomUUID(),
  } as ReadGrant;
  const owner = { channel: crypto.randomUUID() },
    other = crypto.randomUUID();
  let active = true;
  const life = new AbortController(),
    send = vi.fn<BoundAccess["send"]>().mockResolvedValue(true);
  const server = new McpServer({ name: "fixture", version: "1" });
  const primary = vi.fn(() => undefined);
  typingTool(server).primary = primary;
  attachOwnerMessage(
    server,
    grant,
    life.signal,
    () => active,
    { owner: () => owner } as unknown as Conversations,
    { send } as unknown as BoundAccess,
    () => [],
    true,
  );
  const client = new Client({ name: "fixture", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  await Promise.all([client.connect(a), server.connect(b)]);
  try {
    const call = (channel_id: string, state: boolean) =>
      client.callTool({
        name: "set_typing",
        arguments: { channel_id, active: state },
      });
    expect((await call(owner.channel, true)).isError).toBeFalsy();
    const write = send.mock.calls[0][0];
    const [row] = decodeChatEvents(write.bytes, {
      workspaceId: grant.catalog,
      channelId: owner.channel,
    });
    expect(row).toMatchObject({
      actor_id: grant.persona,
      state_active: true,
      event_type: "typing.changed",
      body: null,
    });
    expect(primary).not.toHaveBeenCalled();
    active = false;
    expect(write.active()).toBe(false);
    expect((await call(owner.channel, false)).isError).toBe(true);
    expect(primary).not.toHaveBeenCalled();
    expect((await call(other, true)).isError).toBe(true);
    expect(send).toHaveBeenCalledTimes(1);
  } finally {
    life.abort();
    await client.close();
    await server.close();
  }
});
