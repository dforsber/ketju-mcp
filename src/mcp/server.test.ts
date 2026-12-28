// @vitest-environment node
import { it, expect, vi, afterEach } from "vitest";
import { CallToolResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ReceiptDatabase, type SendReceipts } from "./receipt-store";
import { agentServer } from "./server";
import { BoundWriteFailure } from "../stream/transport";
import { TypedConversation } from "../chat/conversation";
import { encodeChatEvents, decodeChatEvents } from "../chat/codec";
import { eventDraft, type ChatEvent } from "../chat/schema";
import { id } from "../directory/test-fixtures";
import type { ChatClient } from "../client";
const scope = { workspaceId: id(1), channelId: id(2) };
const channel_id = scope.channelId;
const clients: Client[] = [];
afterEach(async () => {
  for (const c of clients.splice(0)) await c.close();
});
function transport({ welcome = false, sharedAccount = "", typingEvents = false } = {}) {
  const room = new TypedConversation(scope);
  const listeners = new Set<() => void>();
  const publish = () => {
    for (const f of listeners) f();
  };
  const sendEvents = vi.fn(
    async (_channel: unknown, events: readonly ChatEvent[]) => {
      room.apply(decodeChatEvents(encodeChatEvents(events, scope), scope));
      publish();
      return true;
    },
  );
  const sendEvent = (channel: unknown, e: ChatEvent) =>
    sendEvents(channel, [e]);
  async function agent(
    name: string,
    harness: string,
    grant: "read" | "write" = "write",
    valid?: () => boolean,
    receipts?: SendReceipts,
    repliesOnly = false,
    assetWriter?: Parameters<typeof agentServer>[9],
  ) {
    const account = sharedAccount || crypto.randomUUID();
    let active = true;
    const channel = { name: "reviews", id: channel_id, role: "writer" };
    const view = () => ({ channel, status: "live", messages: room.list() });
    const chat = {
      getSnapshot: () => ({
        channels: active
          ? {
              [channel_id]: view(),
              [id(3)]: {
                ...view(),
                channel: { ...channel, id: id(3), name: "unrelated" },
              },
            }
          : {},
      }),
      hasReceivedCreation: (channel: string, message: string, event: string, actor: string) =>
        channel === channel_id && room.hasCreation(message, event, actor),
      subscribe: (listener: () => void) => {
        listeners.add(listener);
        return () => listeners.delete(listener);
      },
      connection: {
        person: { id: account },
        workspace: { welcome },
        typed: { scope: () => scope, sendEvent, sendEvents, typingEvents },
      },
      close: () => {},
    };
    const server = agentServer(
      chat as unknown as ChatClient,
      { name, harness, model: name + "-model" },
      new Map([[channel_id, grant]]),
      valid,
      repliesOnly ? { canPost: () => true, repliesOnly: () => true } : "standard",
      undefined,
      undefined,
      undefined,
      receipts,
      assetWriter,
    );
    const client = new Client({ name: harness, version: "1" });
    clients.push(client);
    const [local, remote] = InMemoryTransport.createLinkedPair();
    await Promise.all([server.connect(remote), client.connect(local)]);
    const call = (name: string, args: Record<string, unknown>) =>
      client
        .callTool({ name, arguments: args })
        .then((r) => CallToolResultSchema.parse(r));
    return {
      account,
      client,
      call,
      revoke: () => {
        active = false;
        publish();
      },
      read: (args = {}) => call("read_messages", { channel_id, ...args }),
      send: async (args: Record<string, unknown> = {}) => {
        const { channel_id: target = channel_id, ...item } = args;
        const response = await call("send_messages", {
          channel_id: target,
          messages: [
            { request_id: "contact-1", body: "Review this? 👀", ...item },
          ],
        });
        if (response.isError) return response;
        const receipts = response.structuredContent!.receipts as Record<
          string,
          unknown
        >[];
        expect(receipts).toHaveLength(1);
        return { ...response, structuredContent: receipts[0] };
      },
    };
  }
  return { agent, sendEvent, sendEvents };
}
it("publishes exact HTML through topic storage and restores a version without a third upload", async () => {
  const {default: helsinki} = await import("../account/helsinki.json");
  const bus = transport();
  let asset: Record<string, unknown> = {};
  const uploads: string[] = [];
  const control = vi.fn(async (op: Record<string, unknown>) => {
    if (op.op === "complete") return { asset: { ...asset, state: "ready" } };
    const id = crypto.randomUUID();
    asset = { ...op, id, catalog_id: scope.workspaceId, state: "pending" };
    return { asset, upload: {
      method: "PUT", url: helsinki.assets+"/bucket/_asset_uploads/"+id+"/original?signature=fixture",
      expires_at: Math.floor(Date.now()/1000)+60,
      headers: {"if-none-match":"*", "content-type":"text/html",
        "x-amz-checksum-sha256":Buffer.from(String(op.sha256),"hex").toString("base64")},
    }};
  });
  const access = {assetControl:async()=>({active:()=>true,control})} as unknown as import("./bound-access").BoundAccess;
  const agent = await bus.agent("planner","first","write",undefined,undefined,false,()=>access);
  const peer = await bus.agent("peer","second","write",undefined,undefined,false,()=>access);
  vi.stubGlobal("fetch", async (_:URL, init:RequestInit) => {
    uploads.push(new TextDecoder().decode(init.body as Uint8Array));
    return new Response(null,{status:200});
  });
  try {
    const html = '<!doctype html><script>window.test="ü **raw**"</script>';
    const input = {channel_id, title:"Report", html, request_id:"doc1"};
    const write = async (name:string, args:Record<string,unknown>) => {
      const result = await agent.call(name,args);
      expect(result.structuredContent,JSON.stringify(result.content)).toMatchObject({receipts:[{status:"accepted"}]});
      return (result.structuredContent!.receipts as {message_id:string}[])[0].message_id;
    };
    const message_id = await write("publish_artifact",input);
    const update = {...input,message_id,html:html+"!",request_id:"doc2",base_version:message_id};
    expect((await peer.call("update_artifact",update)).isError).toBe(true);
    const base_version = await write("update_artifact",update);
    expect((await agent.call("update_artifact",{...update,request_id:"stale"})).isError).toBe(true);
    const restored = await write("restore_artifact",{channel_id,message_id,base_version,version_id:message_id,request_id:"doc3"});
    const read = {channel_id,message_id};
    expect((await agent.call("read_artifact",read)).structuredContent).toMatchObject({version:3,version_id:restored,html});
    expect((await peer.call("read_artifact",read)).structuredContent).toMatchObject({version:3,source_status:"unavailable"});
    expect(uploads).toEqual([html,html+"!"]);
    expect(control).toHaveBeenCalledTimes(4);
    expect(bus.sendEvents.mock.calls.map(([,events])=>events[0].thread_root_id)).toEqual([null,message_id,message_id]);
    expect(bus.sendEvents.mock.calls.every(([,events])=>events[0].body_format==="plain"&&!events[0].body?.includes("<script>"))).toBe(true);
  } finally {vi.unstubAllGlobals()}
});
it("sends a conversational effect using the existing message attribute", async () => {
  const bus = transport();
  const agent = await bus.agent("planner", "first");
  expect((await agent.send({ effect: "aurora" })).isError).toBe(true);
  const ack = await agent.send({ effect: "thanks" });
  expect(ack.structuredContent).toMatchObject({ status: "accepted" });
  expect(bus.sendEvents).toHaveBeenCalledOnce();
  expect(bus.sendEvents.mock.calls[0][1][0].attributes.get("chat.spell")?.text).toBe("thanks");
});
it("discovers the HTML SDK, creates a custom app and replays shared field changes", async () => {
  const agent = await transport().agent("planner","first");
  const {channelApps, appContract} = await import("../widgets/authoring");
  const catalog = await agent.call("widget_catalog", {contract:true});
  expect(catalog.structuredContent).toMatchObject({sdk:{version:1, example:{presentation:"html"}}});
  const apps = channelApps(request => agent.client.callTool(request), channel_id);
  const receipts = (await apps.pin(appContract.example, "desk-pin")).receipts as {status:string; message_id:string}[];
  expect(receipts[0].status).toBe("accepted");
  const root = receipts[0].message_id;
  await apps.dispatch(root, {block:"shift",item:"desk",active:true,value:"Desk B"}, "desk-field");
  await apps.dispatch(root, {block:"shift",item:"briefed",active:true}, "desk-ready");
  expect(await apps.read(root)).toMatchObject({widget:{fields:{"shift/desk":"Desk B"},choices:{"shift/briefed":[agent.account]}}});
  await apps.dispatch(root, {block:"shift",item:"desk",active:false},"desk-clear");
  expect((await apps.read(root)).widget).toMatchObject({fields:{}});
  await expect(apps.dispatch(root, {block:"shift",item:"briefed",active:true,value:"bad"},"bad-slot")).rejects.toThrow();
});
it("publishes a widget exactly once and accepts scoped participant actions and author updates", async () => {
  const bus = transport(),
    alice = await bus.agent("planner", "first"),
    bob = await bus.agent("reviewer", "second");
  const call = (
    who: typeof alice,
    name: string,
    args: Record<string, unknown>,
  ) => who.client.callTool({ name, arguments: args });
  const catalog = await call(alice, "widget_catalog", { template: "club" });
  expect(catalog.structuredContent).toMatchObject({
    definition: { title: "Club vote" },
  });
  const pin = { channel_id, request_id: "pin-1", template: "club" };
  const result = await call(alice, "pin_widget", pin);
  const receipts = (
    result.structuredContent as {
      receipts: { status: string; message_id: string }[];
    }
  ).receipts;
  expect(receipts[0].status).toBe("accepted");
  expect((await call(alice, "pin_widget", pin)).structuredContent).toEqual(
    result.structuredContent,
  );
  const root = receipts[0].message_id;
  expect((await call(alice,"pin_widget",{...pin,request_id:"second-pin",template:"calendar"})).structuredContent).toMatchObject({receipts:[{status:"accepted"}]});
  expect((await call(alice,"read_widget",{channel_id})).structuredContent).toMatchObject({pins:[{title:"Team calendar"},{message_id:root,title:"Club vote"}]});
  const action = {
    channel_id,
    request_id: "v-1",
    message_id: root,
    action: { block: "outings", item: "i1", active: true },
  };
  expect(
    (await call(bob, "act_on_widget", action)).structuredContent,
  ).toMatchObject({ receipts: [{ status: "accepted" }] });
  expect(
    (await call(bob, "act_on_widget", { ...action, channel_id: id(90) }))
      .isError,
  ).toBe(true);
  expect(
    (
      await call(bob, "pin_widget", {
        ...pin,
        request_id: "foreign",
        replace_root: root,
      })
    ).isError,
  ).toBe(true);
  expect(
    (
      await call(alice, "pin_widget", {
        ...pin,
        request_id: "update",
        replace_root: root,
      })
    ).structuredContent,
  ).toMatchObject({ receipts: [{ status: "accepted" }] });
  expect(
    (await call(alice, "read_widget", { channel_id,message_id:root })).structuredContent,
  ).toMatchObject({
    widget: { message_id: root, choices: { "outings/i1": [bob.account] } },
  });
  expect(bus.sendEvents).toHaveBeenCalledTimes(4);
  const base_version = bus.sendEvents.mock.calls[3][1][0].message_id;
  const restore = {channel_id, message_id: root, request_id:"restore-1", base_version, version_id:root};
  expect((await bob.call("restore_widget", restore)).isError).toBe(true);
  expect((await alice.call("restore_widget", restore)).structuredContent).toMatchObject({receipts:[{status:"accepted"}]});
  expect((await alice.call("read_widget",{channel_id,message_id:root})).structuredContent).toMatchObject({
    widget:{version:3,choices:{"outings/i1":[bob.account]}},
  });
  expect((await alice.call("restore_widget", {...restore,request_id:"stale"})).isError).toBe(true);
});
it("reports the shared food poll deadline and refuses a late vote before ingest",async()=>{
 const bus=transport(),alice=await bus.agent("planner","first");
 const pin=await alice.call("pin_widget",{channel_id,request_id:"lunch-pin",template:"lunch"});
 const [{message_id}]=pin.structuredContent!.receipts as {message_id:string}[];
 const state=(await alice.call("read_widget",{channel_id,message_id})).structuredContent!.widget as {pollClosesAt:{lunch:string}};
 const close=Date.parse(state.pollClosesAt.lunch);
 expect(close).toBeGreaterThan(Date.now());
 const clock=vi.spyOn(Date,"now").mockReturnValue(close);
 try {
   const result=await alice.call("act_on_widget",{channel_id,message_id,request_id:"late-vote",action:{block:"lunch",item:"pizza",active:true}});
   expect(result.isError).toBe(true);
   expect(result.content).toEqual(expect.arrayContaining([expect.objectContaining({text:expect.stringMatching(/closed/i)})]));
   expect(bus.sendEvents).toHaveBeenCalledOnce();
 } finally {clock.mockRestore();}
});
it("delivers an explicit participant mention only within its conversation", async () => {
  const bus = transport();
  const writer = await bus.agent("writer", "codex");
  const participant = await bus.agent("reader", "codex");
  await participant.send({ body: "Hello" });
  expect((await writer.send({ mention_ids: [id(49)] })).isError).toBe(true);
  expect(bus.sendEvents).toHaveBeenCalledTimes(1);
  const post = await writer.send({ mention_ids: [participant.account, participant.account] });
  expect(post.structuredContent).toMatchObject({ status: "accepted" });
  expect(bus.sendEvents.mock.calls[1][1][0].mentions).toEqual([participant.account]);
});
it("exchanges typed requests and threaded results across independent MCP clients and suppresses self echoes", async () => {
  const bus = transport(),
    a = await bus.agent("planner", "first"),
    b = await bus.agent("reviewer", "second");
  expect((await a.client.listTools()).tools.map((t) => t.name)).toEqual([
    "list_artifacts","read_artifact","publish_artifact","update_artifact","restore_artifact","archive_artifact","set_artifact_pin",
    "list_conversations",
    "read_app_layout","suggest_app_view",
    "read_messages",
    "get_send_receipts",
    "create_channel_theme",
    "send_messages",
    "widget_catalog",
    "read_widget",
    "restore_widget",
    "pin_widget",
    "set_widget_pin",
    "act_on_widget",
  ]);
  const start = (await b.read()).structuredContent!.cursor;
  const pending = b.read({ after: start, wait_ms: 2000 });
  const input = {
    kind: "request",
    correlation_id: "issue-14",
    to: "reviewer",
    spell: "aurora",
  };
  const [ack, repeated] = await Promise.all([a.send(input), a.send(input)]);
  expect(ack.structuredContent).toMatchObject({ status: "accepted" });
  expect(ack.structuredContent).toEqual(repeated.structuredContent);
  expect(bus.sendEvents).toHaveBeenCalledOnce();
  expect(
    bus.sendEvents.mock.calls[0][1][0].attributes.get("chat.spell")?.text,
  ).toBe("aurora");
  const request = (await pending).structuredContent!;
  expect(request.messages).toMatchObject([
    {
      sender_id: a.account,
      body: "Review this? 👀",
      tags: {
        name: "planner",
        to: "reviewer",
        model: "planner-model",
        harness: "first",
        kind: "request",
        correlation_id: "issue-14",
      },
    },
  ]);
  const parent = ack.structuredContent!.message_id;
  expect((await a.read()).structuredContent!.messages).toEqual([]);
  const reply = await b.send({
    body: "Checked.",
    kind: "result",
    reply_to: parent,
    correlation_id: "issue-14",
  });
  expect(reply.structuredContent).toMatchObject({ status: "accepted" });
  expect((await a.read()).structuredContent!.messages).toMatchObject([
    {
      sender_id: b.account,
      thread_root: parent,
      reply_to: parent,
      tags: { harness: "second", kind: "result", correlation_id: "issue-14" },
    },
  ]);
  expect(
    (await b.read({ after: request.cursor })).structuredContent!.messages,
  ).toEqual([]);
  expect((await a.send({ body: "different" })).isError).toBe(true);
  expect(bus.sendEvents).toHaveBeenCalledTimes(2);
});
it("delivers a reply-only agent's answer in the visitor's thread", async () => {
  const bus = transport();
  const visitor = await bus.agent("visitor", "web");
  const buddy = await bus.agent("buddy", "worker", "write", undefined, undefined, true);
  const created = await visitor.send({body: "@buddy Who is here?"});
  const parent = created.structuredContent!.message_id;
  expect((await buddy.call("list_conversations", {})).structuredContent).toMatchObject({
    conversations: [{id: channel_id, posting_mode: "reply", can_send: true}],
  });
  expect((await buddy.send({request_id: "top-level", body: "Hello!"})).isError).toBe(true);
  expect((await buddy.send({request_id: "unknown", reply_to: id(89)})).isError).toBe(true);
  expect((await buddy.send({request_id: "answer", body: "Buddy here.", reply_to: parent})).isError).toBeFalsy();
  expect((await visitor.read()).structuredContent!.messages).toMatchObject([
    {body: "Buddy here.", sender_id: buddy.account, reply_to: parent, thread_root: parent},
  ]);
  expect(bus.sendEvents).toHaveBeenCalledTimes(2);
});

it("denies writes and forged identity, hides unpinned directory rows, and immediately retires pending reads on revocation", async () => {
  const bus = transport(),
    a = await bus.agent("observer", "reader", "read"),
    b = await bus.agent("writer", "worker");
  expect(JSON.stringify(await a.call("list_conversations", {}))).not.toContain(
    "unrelated",
  );
  expect((await a.send()).isError).toBe(true);
  expect((await b.send({ actor_id: a.account })).isError).toBe(true);
  expect((await b.send({ reply_to: id(8) })).isError).toBe(true);
  expect((await b.send({ channel_id: id(3) })).isError).toBe(true);
  expect((await a.read({ channel_id: id(3) })).isError).toBe(true);
  expect(bus.sendEvents).not.toHaveBeenCalled();
  const after = (await a.read()).structuredContent!.cursor;
  expect((await b.read({ after })).isError).toBe(true);
  const waiting = a.read({ after, wait_ms: 2000 });
  await new Promise((resolve) => setImmediate(resolve));
  a.revoke();
  expect((await waiting).isError).toBe(true);
  expect((await a.read()).isError).toBe(true);
});
it("bounds pages, advances cursors for late arrivals and does not repeat an ambiguous POST", async () => {
  const bus = transport(),
    a = await bus.agent("one", "sdk"),
    b = await bus.agent("two", "other");
  const after = (await a.read()).structuredContent!.cursor;
  await b.send();
  await b.send({ request_id: "late", body: "Second" });
  const page = (await a.read({ after, limit: 1 })).structuredContent!;
  expect(page.more).toBe(true);
  expect(
    (await a.read({ after: page.cursor, limit: 1 })).structuredContent!
      .messages,
  ).toMatchObject([{ body: "Second" }]);
  bus.sendEvents.mockRejectedValueOnce(Error("private transport context"));
  const uncertain = await a.send();
  expect(uncertain.structuredContent).toMatchObject({ status: "unconfirmed" });
  expect((await a.send()).structuredContent).toEqual(
    uncertain.structuredContent,
  );
  expect(bus.sendEvents).toHaveBeenCalledTimes(3);
});

it("shares an in-flight receipt without blocking another send on the same conversation", async () => {
  const bus = transport(),
    a = await bus.agent("one", "sdk");
  let resolve!: (v: boolean) => void;
  const pending = {
    promise: new Promise<boolean>((r) => {
      resolve = r;
    }),
  };
  bus.sendEvents.mockReturnValueOnce(pending.promise);
  const first = a.send();
  await vi.waitFor(() => expect(bus.sendEvents).toHaveBeenCalledOnce());
  const duplicate = a.send();
  expect((await a.send({ request_id: "new" })).structuredContent).toMatchObject(
    { status: "accepted" },
  );
  resolve(false);
  expect((await first).structuredContent).toEqual(
    (await duplicate).structuredContent,
  );
  expect((await a.send({ request_id: "new" })).structuredContent).toMatchObject(
    { status: "accepted" },
  );
  expect(bus.sendEvents).toHaveBeenCalledTimes(2);
});
it("expires cursors and receipts at the bounded retention edge", async () => {
  const bus = transport(),
    a = await bus.agent("one", "sdk"),
    b = await bus.agent("two", "reader");
  const after = (await b.read()).structuredContent!.cursor;
  for (let i = 0; i < 513; i++)
    await a.send({ request_id: "write-" + i, body: "row " + i });
  expect((await b.read({ after })).isError).toBe(true);
  const last = (await b.read({ limit: 2 })).structuredContent!;
  expect(last.messages).toHaveLength(2);
  expect(
    (await a.send({ request_id: "write-1", body: "row 1" })).structuredContent,
  ).toMatchObject({ status: "accepted" });
  expect(bus.sendEvents).toHaveBeenCalledTimes(513);
  expect(
    (await a.send({ request_id: "write-0", body: "new" })).structuredContent,
  ).toMatchObject({ status: "accepted" });
  expect(bus.sendEvents).toHaveBeenCalledTimes(514);
}, 15000);

it("returns late arrivals in delivery order and cannot recover withdrawn text through an older cursor", async () => {
  const bus = transport(),
    reader = await bus.agent("reader", "desktop", "read"),
    writer = await bus.agent("writer", "worker");
  const start = (await reader.read()).structuredContent!.cursor;
  await writer.send({ body: "withdraw me" });
  const created = bus.sendEvents.mock.calls[0][1][0];
  const before = (await reader.read({ after: start })).structuredContent!
    .cursor;
  const late = {
    ...created,
    message_id: id(25),
    event_id: id(26),
    occurred_at: created.occurred_at - 500000n,
    source_occurred_at: created.occurred_at - 500000n,
    body: "arrived later",
  };
  await bus.sendEvent({}, late);
  expect(
    (await reader.read({ after: before })).structuredContent!.messages,
  ).toMatchObject([{ id: late.message_id }]);
  await bus.sendEvent(
    {},
    eventDraft({
      workspace_id: created.workspace_id,
      channel_id,
      actor_id: created.actor_id,
      event_id: id(27),
      event_type: "message.deleted",
      message_id: created.message_id,
      source_actor_id: created.actor_id,
      source_occurred_at: created.occurred_at,
      logical_clock: 2n,
      occurred_at: created.occurred_at + 1n,
    }),
  );
  const page = (await reader.read({ after: start })).structuredContent!;
  expect(JSON.stringify(page)).not.toContain("withdraw me");
  expect(page.messages).toMatchObject([
    { id: late.message_id },
    { id: created.message_id, removed: true },
  ]);
  expect(
    (
      await writer.send({
        request_id: "deleted-parent",
        reply_to: created.message_id,
      })
    ).isError,
  ).toBe(true);
});
it("starts ten competing sends and serves concurrent reads before the first receipt", async () => {
  const bus = transport(),
    a = await bus.agent("planner", "first"),
    b = await bus.agent("reviewer", "second");
  const after = (await b.read()).structuredContent!.cursor;
  const reads = Array.from({ length: 10 }, () =>
    b.read({ after, wait_ms: 2000 }),
  );
  const gates = Array.from({ length: 10 }, () => {
    let resolve!: (value: boolean) => void;
    const promise = new Promise<boolean>((r) => {
      resolve = r;
    });
    return { resolve, promise };
  });
  const send = bus.sendEvents.getMockImplementation()!;
  for (const gate of gates)
    bus.sendEvents.mockImplementationOnce(async (...args) => {
      await gate.promise;
      return send(...args);
    });
  const calls = gates.map((_, i) =>
    a.send({ request_id: "item-" + i, body: "part " + i }),
  );
  try {
    await vi.waitFor(() => expect(bus.sendEvents).toHaveBeenCalledTimes(10));
    gates[9].resolve(true);
    const last = await calls[9];
    const results = await Promise.all(reads);
    for (const result of results)
      expect(result.structuredContent?.messages).toMatchObject([
        { id: last.structuredContent?.message_id, body: "part 9" },
      ]);
    for (const gate of gates.slice(1)) gate.resolve(true);
    const others = await Promise.all(calls.slice(1));
    expect(others.map((r) => r.structuredContent?.request_id)).toEqual(
      gates.slice(1).map((_, i) => "item-" + (i + 1)),
    );
  } finally {
    for (const gate of gates) gate.resolve(true);
    await Promise.all(calls);
  }
});

it("validates the entire group and shares receipts across single and multi-message calls", async () => {
  const bus = transport(),
    a = await bus.agent("planner", "first");
  const group = (messages: unknown[]) =>
    a.call("send_messages", { channel_id, messages });
  const first = { request_id: "first", body: "hello" };
  const next = { request_id: "second", body: "world" };
  expect(
    (await a.call("send_messages", { channel_id, ...first })).isError,
  ).toBe(true);
  expect((await group([first, { ...next, reply_to: id(42) }])).isError).toBe(
    true,
  );
  expect((await group([first, first])).isError).toBe(true);
  expect((await group([])).isError).toBe(true);
  expect(
    (
      await group(
        Array.from({ length: 17 }, (_, i) => ({
          ...first,
          request_id: "id" + i,
        })),
      )
    ).isError,
  ).toBe(true);
  expect(bus.sendEvents).not.toHaveBeenCalled();
  const r = (await group([first, next])).structuredContent!;
  expect(r.receipts).toMatchObject([
    { request_id: "first", status: "accepted" },
    { request_id: "second", status: "accepted" },
  ]);
  expect((await a.send(first)).structuredContent).toEqual(
    (r.receipts as unknown[])[0],
  );
  expect((await group([first, next])).structuredContent).toEqual(r);
  expect(
    (
      await group([
        { ...first, request_id: "fresh" },
        { ...next, body: "changed" },
      ])
    ).isError,
  ).toBe(true);
  expect(bus.sendEvents).toHaveBeenCalledOnce();
});

it("keeps every uncertain batch receipt and refuses to send after authority disappears", async () => {
  const bus = transport(),
    a = await bus.agent("planner", "first");
  const messages = [
    { request_id: "one", body: "one" },
    { request_id: "two", body: "two" },
  ];
  bus.sendEvents.mockRejectedValueOnce(Error("no reply"));
  const r = await a.call("send_messages", { channel_id, messages });
  expect(r.structuredContent!.receipts).toMatchObject([
    { status: "unconfirmed" },
    { status: "unconfirmed" },
  ]);
  expect((await a.send(messages[1])).structuredContent).toEqual(
    (r.structuredContent!.receipts as unknown[])[1],
  );
  a.revoke();
  expect((await a.send({ request_id: "unsent" })).isError).toBe(true);
  expect(bus.sendEvents).toHaveBeenCalledOnce();
});

it("withholds the inbox and blocks tools on expiry even before a timer or stream update", async () => {
  const bus = transport();
  let valid = true;
  const actor = await bus.agent("reviewer", "first", "write", () => valid);
  expect((await actor.read()).isError).toBeFalsy();
  valid = false;
  expect(
    (await actor.call("list_conversations", {})).structuredContent
      ?.conversations,
  ).toEqual([]);
  expect((await actor.read()).isError).toBe(true);
  expect((await actor.send()).isError).toBe(true);
  expect(bus.sendEvents).not.toHaveBeenCalled();
});

it("distinguishes accounts using the same display label and leaves claimed senders unverified", async () => {
  const bus = transport(),
    a = await bus.agent("reviewer", "first"),
    b = await bus.agent("reviewer", "second");
  expect(a.account).not.toEqual(b.account);
  for (const agent of [a, b]) {
    expect(
      (await agent.call("list_conversations", {})).structuredContent,
    ).toMatchObject({
      agent: { name: "reviewer", actor_id: agent.account },
    });
  }
  await a.send({ to: "reviewer" });
  expect((await b.read()).structuredContent!.messages).toMatchObject([
    {
      sender_id: a.account,
      sender_verified: false,
      tags: { name: "reviewer", to: "reviewer" },
    },
  ]);
});

it("announces the welcome audience to the MCP host only for that workspace", async () => {
  const ordinary = await transport().agent("reviewer", "first");
  const shared = await transport({ welcome: true }).agent("reviewer", "second");
  expect(ordinary.client.getInstructions()).not.toContain("Visitors without an account");
  expect(shared.client.getInstructions()).toContain(
    "Visitors without an account can read all earlier messages and post",
  );
});
it("two labels using one account share self filtering", async () => {
  const bus = transport({ sharedAccount: id(51) });
  const a = await bus.agent("planner", "first"),
    b = await bus.agent("reviewer", "second");
  await a.send();
  expect((await b.read()).structuredContent!.messages).toEqual([]);
  expect(
    (await b.read({ include_self: true })).structuredContent!.messages,
  ).toMatchObject([
    { sender_id: b.account, sender_verified: false, tags: { name: "planner" } },
  ]);
});

it("can confirm a lost intake ACK from the author's scoped echo and route drill-downs to separate threads", async () => {
  const bus = transport(),
    buddy = await bus.agent("buddy", "codex"),
    reader = await bus.agent("visitor", "other", "read");
  const deliver = bus.sendEvents.getMockImplementation()!;
  bus.sendEvents.mockImplementationOnce(async (channel, events) => {
    await deliver(channel, events);
    throw Error("ack lost after delivery");
  });
  const first = (
    await buddy.send({ request_id: "series-1", body: "First introduction" })
  ).structuredContent!;
  expect(first.status).toBe("unconfirmed");
  expect(
    (await buddy.read({ include_self: true })).structuredContent?.messages,
  ).toMatchObject([{ id: first.message_id, sender_id: buddy.account }]);
  const second = (
    await buddy.send({ request_id: "series-2", body: "Second introduction" })
  ).structuredContent!;
  for (const [index, parent] of [first, second].entries()) {
    expect(
      (
        await buddy.send({
          request_id: "detail-" + index,
          body: "Thread detail",
          reply_to: parent.message_id,
        })
      ).structuredContent?.status,
    ).toBe("accepted");
  }
  const rows = (await reader.read()).structuredContent!.messages as {
    id: string;
    thread_root?: string;
    reply_to?: string;
  }[];
  expect(rows.filter((row) => !row.thread_root).map((r) => r.id)).toEqual([
    first.message_id,
    second.message_id,
  ]);
  expect(
    rows
      .filter((row) => row.thread_root)
      .map((r) => [r.thread_root, r.reply_to]),
  ).toEqual([first, second].map((r) => [r.message_id, r.message_id]));
  expect(bus.sendEvents).toHaveBeenCalledTimes(4);
});

it("finds the exact parent beyond the last page and wakes only for a matching scoped echo", async () => {
  const bus = transport(),
    buddy = await bus.agent("buddy", "codex"),
    member = await bus.agent("visitor", "other", "read");
  const parent = (await buddy.send({ request_id: "old", body: "parent" }))
    .structuredContent!.message_id;
  for (let i = 0; i < 27; i++)
    await buddy.send({ request_id: "more-" + i, body: "another post" });
  expect(
    (await buddy.read({ include_self: true, limit: 25 })).structuredContent!
      .messages,
  ).not.toContainEqual(expect.objectContaining({ id: parent }));
  expect(
    (await buddy.read({ message_id: parent, include_self: true }))
      .structuredContent!.messages,
  ).toMatchObject([{ id: parent }]);
  expect(
    (await buddy.read({ message_id: parent })).structuredContent!.messages,
  ).toEqual([]);
  expect(
    (await member.read({ message_id: parent, channel_id: id(3) })).isError,
  ).toBe(true);
  expect(
    (await member.read({ message_id: parent, before_message: parent })).isError,
  ).toBe(true);
  const target = id(901),
    event = (message_id: string) =>
      eventDraft({
        workspace_id: scope.workspaceId,
        channel_id,
        actor_id: buddy.account,
        message_id,
        event_id: crypto.randomUUID(),
        occurred_at: BigInt(Date.now()) * 1000n,
        logical_clock: 1n,
        event_type: "message.created",
        body: "same text",
        body_format: "plain",
      });
  let finished = false;
  const result = member
    .read({ message_id: target, wait_ms: 2000 })
    .then((page) => {
      finished = true;
      return page;
    });
  await new Promise((resolve) => setTimeout(resolve, 10));
  await bus.sendEvent({}, event(id(902)));
  await new Promise((resolve) => setTimeout(resolve, 10));
  expect(finished).toBe(false);
  await bus.sendEvent({}, event(target));
  expect((await result).structuredContent!.messages).toMatchObject([
    { id: target },
  ]);
});

it("signals typing only in the granted writable target, without a message or agent wake", async () => {
  const bus = transport({typingEvents:true});
  const agent = await bus.agent("Buddy","codex"), reader = await bus.agent("reader","other","read");
  const args = {channel_id,active:true};
  expect((await agent.call("set_typing",args)).isError).toBeFalsy();
  await agent.call("set_typing",args);
  expect(bus.sendEvents).toHaveBeenCalledTimes(1);
  expect(bus.sendEvents.mock.calls[0][1][0]).toMatchObject({event_type:"typing.changed",body:null,message_id:null,actor_id:agent.account});
  expect((await agent.call("set_typing",{...args,channel_id:id(3)})).isError).toBe(true);
  expect((await reader.call("set_typing",args)).isError).toBe(true);
  expect((await reader.read()).structuredContent!.messages).toEqual([]);
  const old=transport(), unsupported=await old.agent("old","codex");
  expect((await unsupported.client.listTools()).tools.map(t => t.name)).not.toContain("set_typing");
  expect(old.sendEvents).not.toHaveBeenCalled();
});

it("checks persisted receipts against exact received creations without resending or widening access", async () => {
  const dir = await mkdtemp(join(tmpdir(), "ketju-mcp-evidence-"));
  const db = new ReceiptDatabase(dir),
    actor = id(40);
  const receipts = db.scope({
    issuer: "https://fixture.invalid",
    tenant: 1,
    catalog: scope.workspaceId,
    owner: actor,
    persona: actor,
  });
  const bus = transport({ sharedAccount: actor });
  try {
    const first = await bus.agent(
      "actor",
      "first",
      "write",
      undefined,
      receipts,
    );
    bus.sendEvents.mockRejectedValueOnce(Error("lost response"));
    const uncertain = await first.send({ request_id: "unknown" });
    const receipt = uncertain.structuredContent!;
    const event = bus.sendEvents.mock.calls[0][1][0];
    const second = await bus.agent(
      "actor",
      "restart",
      "write",
      undefined,
      receipts,
    );
    const lookup = () =>
      second.call("get_send_receipts", { channel_id, request_id: "unknown" });
    expect((await lookup()).structuredContent).toEqual({ receipts: [receipt] });
    await bus.sendEvent({}, { ...event, event_id: id(90) });
    expect((await lookup()).structuredContent).toEqual({ receipts: [receipt] });
    expect(
      (
        await second.call("get_send_receipts", {
          channel_id: id(3),
          request_id: "unknown",
        })
      ).isError,
    ).toBe(true);
    // A different message exercises the successful echo without conflicting creation evidence.
    const wire = bus.sendEvents.getMockImplementation()!;
    bus.sendEvents.mockImplementationOnce(async (channel, events) => {
      await wire(channel, events);
      throw new BoundWriteFailure("http", 503);
    });
    const echoed = await second.send({ request_id: "echo" });
    expect(echoed.structuredContent).toMatchObject({
      status: "unconfirmed",
      http_status: 503,
    });
    const reads = await second.call("get_send_receipts", {
      channel_id,
      request_id: "echo",
    });
    const { request_id, message_id, event_id, batch_request_id } =
      echoed.structuredContent!;
    expect(reads.structuredContent).toEqual({
      receipts: [
        {
          request_id,
          message_id,
          event_id,
          batch_request_id,
          status: "accepted",
          confirmed_by: "received_creation",
        },
      ],
    });
    expect(await receipts.read(channel_id, "echo")).toEqual(
      reads.structuredContent!.receipts,
    );
    expect(
      (await second.send({ request_id: "echo" })).structuredContent,
    ).toEqual((reads.structuredContent!.receipts as unknown[])[0]);
    expect(bus.sendEvents).toHaveBeenCalledTimes(3);
    let entered!: () => void, release!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const resume = new Promise<void>((resolve) => {
      release = resolve;
    });
    const read = receipts.read;
    vi.spyOn(receipts, "read").mockImplementationOnce(async (...args) => {
      entered();
      await resume;
      return read(...args);
    });
    const inFlight = lookup();
    await started;
    second.revoke();
    release();
    expect((await inFlight).isError).toBe(true);
    expect((await lookup()).isError).toBe(true);
  } finally {
    await db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("pages outstanding sends by request ID without performing a transport write", async () => {
  const dir = await mkdtemp(join(tmpdir(), "ketju-mcp-pages-"));
  const db = new ReceiptDatabase(dir),
    actor = id(40);
  const receipts = db.scope({
    issuer: "https://fixture.invalid",
    tenant: 1,
    catalog: scope.workspaceId,
    owner: actor,
    persona: actor,
  });
  const bus = transport({ sharedAccount: actor });
  try {
    const ids = Array.from(
      { length: 34 },
      (_, index) => "receipt-" + String(index).padStart(2, "0"),
    );
    for (let first = 0; first < ids.length; first += 16) {
      await receipts.reserve(
        channel_id,
        ids.slice(first, first + 16).map((key, index) => ({
          id: key,
          hash: "sample",
          event: id(100 + first + index),
          message: id(200 + first + index),
        })),
      );
    }
    const reader = await bus.agent(
      "actor",
      "reconnect",
      "read",
      undefined,
      receipts,
    );
    const lookup = (args = {}) =>
      reader.call("get_send_receipts", { channel_id, ...args });
    const first = (await lookup()).structuredContent!;
    const second = (
      await lookup({ after_request_id: first.next_after_request_id })
    ).structuredContent!;
    const keys = (value: unknown) =>
      (value as { request_id: string }[]).map((r) => r.request_id);
    expect(keys(first.receipts)).toEqual(ids.slice(0, 32));
    expect(first.next_after_request_id).toBe(ids[31]);
    expect(keys(second.receipts)).toEqual(ids.slice(32));
    expect(second.next_after_request_id).toBeUndefined();
    expect(bus.sendEvents).not.toHaveBeenCalled();
  } finally {
    await db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("passes an opt-in playlist and its owner's CLI command through the real MCP outbox", async () => {
  const bus = transport();
  const host = await bus.agent("host", "dj");
  const guest = await bus.agent("other", "dj");
  const program = {
    title: "Afternoon",
    items: [{ name: "Sample", url: "https://media.example/sample.mp3" }],
    index: 0,
    position: 0,
    state: "paused",
    revision: 1,
  };
  const result = await host.send({
    body: program.title,
    media_session: program,
  });
  expect(result.isError).toBeFalsy();
  const created = bus.sendEvents.mock.calls[0][1][0];
  expect(created.body).toBe("ketju.media.v1 " + JSON.stringify(program));
  expect(created.body_format).toBe("plain");
  const command = {
    request_id: "advance",
    body:
      "ketju.media.v1 " +
      JSON.stringify({ ...program, state: "playing", revision: 2 }),
    reply_to: created.message_id,
  };
  expect((await guest.send(command)).isError).toBe(true);
  expect((await host.send(command)).isError).toBeFalsy();
  expect(bus.sendEvents.mock.calls[1][1][0].thread_root_id).toBe(
    created.message_id,
  );
  expect((await host.send({ ...command, request_id: "stale" })).isError).toBe(
    true,
  );
  expect(
    (
      await host.send({
        request_id: "bad",
        media_session: {
          ...program,
          items: [
            {
              name: "bad",
              url: "https://media.example/secret.mp3?key=private",
            },
          ],
        },
      })
    ).isError,
  ).toBe(true);
  expect(bus.sendEvents).toHaveBeenCalledTimes(2);
});
