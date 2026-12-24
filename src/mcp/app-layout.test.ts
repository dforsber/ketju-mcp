import {attachOwnerMessage} from "./owner-message";
import type {BoundAccess} from "./bound-access";
import type {ReadGrant} from "./delegated";
// @vitest-environment node
import { it, expect } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { id } from "../directory/test-fixtures";
import { agentServer } from "./server";
import { appLayout } from "./app-layout";
import { layoutKey, maxAgeMs } from "../layout/protocol";
import { eventDraft } from "../chat/schema";
import { TypedConversation } from "../chat/conversation";
import { encodeChatEvents, decodeChatEvents } from "../chat/codec";
import type { ChatClient } from "../client";
import type { Conversations } from "./conversations";

const actor = id(1),
  owner = id(2),
  workspaceId = id(3),
  channelId = id(4),
  now = Date.now();
const dm = {
  id: channelId,
  kind: "direct" as const,
  visibility: "private" as const,
  name: "Owner",
  members: [actor, owner],
  description: "",
};
const scope = { workspaceId, channelId };
const pane = {
  x: 0,
  y: 0,
  width: 300,
  height: 200,
  content_width: 280,
  content_height: 110,
  focused: true,
  composer: "compact",
  surface: "messages",
  channel_id: channelId,
};
const layout = {
  window_id: id(5),
  device: "phone",
  platform: "native",
  touch: true,
  dark: true,
  reduced_motion: false,
  width: 360,
  height: 720,
  captured_ms: now,
  panes: [pane],
};
function messages(...snapshots: unknown[]) {
  const room = new TypedConversation(scope);
  const events = snapshots.map((snapshot, i) =>
    eventDraft({
      event_id: id(100 + i),
      message_id: id(500 + i),
      event_type: "message.created",
      workspace_id: workspaceId,
      channel_id: channelId,
      actor_id: owner,
      occurred_at: BigInt(now) * 1000n + BigInt(i),
      logical_clock: 1n,
      body: "Never include this",
      body_format: "plain",
      attributes: new Map([
        [
          layoutKey,
          {
            kind: 5,
            json: JSON.stringify(snapshot),
            text: null,
            number: null,
            integer: null,
            boolean: null,
          },
        ],
      ]),
    }),
  );
  room.apply(decodeChatEvents(encodeChatEvents(events, scope), scope));
  return room.list();
}
it("rejects deleted, spoofed, stale, malformed and oversized snapshots and bounds recent windows", () => {
  const valid = messages(layout)[0];
  const rows = [
    ...messages(
      { ...layout, secret: "draft" },
      { ...layout, captured_ms: now - maxAgeMs },
      { ...layout, captured_ms: now + 6000 },
      { ...layout, panes: [{ ...pane, width: 400 }] },
    ),
    { ...valid, deleted: true },
    { ...valid, sender_id: actor },
    { ...valid, source: { ...valid.source!, actor_id: actor } },
    { ...valid, source: { ...valid.source!, workspace_id: id(8) } },
  ];
  const project = (items: typeof rows) =>
    appLayout(dm, workspaceId, actor, items, () => "owner", now).windows;
  expect(project(rows)).toEqual([]);
  expect(
    project(
      messages(
        ...Array.from({ length: 10 }, (_, i) => ({
          ...layout,
          window_id: id(i + 50),
          captured_ms: now - i,
        })),
      ),
    ),
  ).toHaveLength(8);
  expect(() =>
    appLayout(
      { ...dm, members: [actor, owner, id(10)] },
      workspaceId,
      actor,
      [],
      () => "owner",
    ),
  ).toThrow();
});
it("reads separate windows over MCP, filters against current grants and never returns drafts or unrelated channels", async () => {
  const primary = id(15),
    unrelated = id(16),
    general = id(17);
  const desktop = {
    ...layout,
    window_id: id(7),
    device: "desktop",
    platform: "web",
    touch: false,
    width: 1300,
    panes: [
      pane,
      ...[primary, unrelated, general].map((channel_id, i) => ({
        ...pane,
        x: 300 * (i + 1),
        focused: false,
        channel_id,
      })),
    ],
  };
  const rows = messages(layout, desktop, {
    ...desktop,
    width: 1100,
    captured_ms: now - 50,
  });
  const channel = (id: string) => ({
    channel: { id, kind: "channel", visibility: "public" },
    joined: true,
    status: "live",
    messages: [],
  });
  const channels = {
    [channelId]: { ...channel(channelId), channel: dm, messages: rows },
    [primary]: channel(primary),
    [general]: channel(general),
    [unrelated]: channel(unrelated),
  };
  let active = true;
  const chat = {
    getSnapshot: () => ({ channels }),
    subscribe: () => () => {},
    connection: { person: { id: actor }, typed: { scope: () => scope } },
    close() {},
  };
  const bound={channel:channelId};
  const bindings = {
    roles: new Map([
      [channelId, "owner"],
      [general, "read_only"],
    ]),
    owner: () => bound,
    status: () => "ready",
    waitForDiscovery: async () => {},
  } as unknown as Conversations;
  const server = agentServer(
    chat as unknown as ChatClient,
    { name: "Buddy" },
    new Map([[primary, "read"]]),
    () => active,
    "delegated-read",
    undefined,
    bindings,
  );
  const writes:Uint8Array[]=[];
  const life=new AbortController();
  attachOwnerMessage(server,{catalog:workspaceId,handle:"Buddy",persona:actor,owner} as ReadGrant,life.signal,()=>active,bindings,{
    send:async({bytes})=>{writes.push(bytes);return true;}
  } as BoundAccess,()=>rows);
  const client = new Client({ name: "test", version: "1" });
  const [local, remote] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([client.connect(local), server.connect(remote)]);
    const call = (key: string) =>
      client.callTool({
        name: "read_app_layout",
        arguments: { channel_id: key },
      });
    expect((await call(primary)).isError).toBe(true);
    const result = await call(channelId);
    expect(JSON.stringify(result)).not.toContain(unrelated);
    expect(JSON.stringify(result)).not.toContain("Never include this");
    expect(result.structuredContent).toMatchObject({
      live: false,
      source: "owner_dm",
    });
    const data = result.structuredContent as {
      windows: { width: number; panes: { role: string }[] }[];
    };
    expect(data.windows).toHaveLength(2);
    expect(
      data.windows.find((w) => w.width === 1300)?.panes.map((p) => p.role),
    ).toEqual(["owner", "primary", "read_only"]);
    const propose=(changes={})=>client.callTool({name:"suggest_app_view",arguments:{
      channel_id:channelId,request_id:"layout-1",body:"Compare logs",window_id:desktop.window_id,
      captured_ms:now,target_id:primary,mode:"logs",theme:"light",sender:false,avatar:false,
      placement:"columns",target_percent:45,...changes
    }});
    for (const changes of [{channel_id:primary},{target_id:unrelated},{captured_ms:now-50},{target_percent:1},{stopped:true}])
      expect((await propose(changes)).isError).toBe(true);
    expect(writes).toHaveLength(0);
    expect((await propose()).structuredContent).toMatchObject({receipt:{status:"accepted"},applied:false});
    await propose();
    expect(writes).toHaveLength(1);
    const [post]=decodeChatEvents(writes[0],scope);
    expect(post.channel_id).toBe(channelId);
    expect(JSON.parse(post.attributes.get("agent.view_v1")!.json!)).toMatchObject({mode:"logs",target_id:primary});
    channels[primary].joined = false;
    expect((await propose({request_id:"new"})).isError).toBe(true);
    expect(writes).toHaveLength(1);
    expect(JSON.stringify(await call(channelId))).not.toContain(primary);
    active = false;
    expect((await call(channelId)).isError).toBe(true);
  } finally {
    life.abort();
    await client.close();
    await server.close();
  }
});
