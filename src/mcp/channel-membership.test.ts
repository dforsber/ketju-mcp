// @vitest-environment node
import { expect, it } from "vitest";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { channelActivity } from "./channel-activity";
import type { ChatClient } from "../client";

it("delivers live roster changes separately and retires buffered identities on readmission", async () => {
  const life = new AbortController();
  const server = new McpServer({ name: "room", version: "1" });
  const reader = new Client({ name: "runner", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  let members = ["a"],
    admission = 1;
  const listeners = new Set<() => void>();
  const client = {
    subscribe(callback: () => void) {
      listeners.add(callback);
      return () => listeners.delete(callback);
    },
    getSnapshot: () => ({
      workspace: { admission },
      channels: {
        test: {
          channel: { kind: "channel", members },
          joined: true,
          status: "live",
        },
      },
    }),
  } as unknown as ChatClient;
  const emit = () => listeners.forEach((fn) => fn());
  channelActivity(
    server,
    "test",
    () => [],
    () => false,
    life.signal,
    "next_channel_activity",
    undefined,
    client,
  );
  try {
    await server.connect(a);
    await reader.connect(b);
    members = ["a", "older"];
    emit();
    admission++;
    emit();
    members = ["older", "new"];
    emit();
    const batch = await reader.callTool({
      name: "next_channel_activity",
      arguments: {},
    });
    expect(batch.structuredContent).toEqual({
      channel_id: "test",
      messages: [],
      dropped: 0,
      membership: [
        { member_id: "new", action: "joined" },
        { member_id: "a", action: "left" },
      ],
    });
  } finally {
    life.abort();
    await reader.close();
    await server.close();
  }
  expect(listeners.size).toBe(0);
});

it.each(["next_owner_activity", "next_channel_activity"] as const)(
  "wakes the parked %s call on a terminal read failure and distinguishes refusal", async name => {
    const life = new AbortController();
    const server = new McpServer({ name: "room", version: "1" });
    const reader = new Client({ name: "runner", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    let status = "live", notice = "";
    const listeners = new Set<() => void>();
    const client = {
      subscribe(fn: () => void) { listeners.add(fn); return () => listeners.delete(fn); },
      getSnapshot: () => ({ channels: { test: { status, notice } } }),
    } as unknown as ChatClient;
    channelActivity(server, "test", () => status === "live" ? [] : undefined, () => false, life.signal, name, undefined, client);
    try {
      await server.connect(a);
      await reader.connect(b);
      const waiting = reader.callTool({ name, arguments: {} });
      await new Promise(resolve => setImmediate(resolve));
      status = "error"; notice = "connectionInterrupted";
      listeners.forEach(fn => fn());
      expect(await waiting).toMatchObject({ isError: true, structuredContent: { reason: "transport_unavailable" } });
      notice = "connectionRefused";
      expect(await reader.callTool({ name, arguments: {} })).toMatchObject({ isError: true, structuredContent: { reason: "permission_denied" } });
    } finally {
      life.abort();
      await reader.close();
      await server.close();
    }
    expect(listeners.size).toBe(0);
  },
);
