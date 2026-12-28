// @vitest-environment node
import { TemporaryCredentialError } from "boilstream-consumer";
import { expect, it, vi } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ReceiptDatabase, type SendReceipts } from "./receipt-store";
import { typedServerFixture } from "../../scripts/fixtures/typed-server";
import { ChatClient } from "../client";
import { starterId } from "../account/home";
import { id } from "../directory/test-fixtures";
import { eventDraft } from "../chat/schema";
import { boundAccess } from "./bound-access";
import {
  fixtureAuthority,
  fixtureConnection,
} from "../../scripts/fixtures/bound-reader";
import { openDelegatedReader, validateLease } from "./delegated";
import { validateConversations } from "./conversations";
import helsinki from "../account/helsinki.json";
import * as original from "./original";
import type { OwnerHistory } from "./channel-history";
import { SessionFailure } from "./session-cache";

const endpoint = "https://typed-fixture.test";
const grant = {
  issuer: "https://accounts.example.test",
  owner: id(1),
  persona: id(2),
  handle: "reviewer",
  grant: id(3),
  tenant: 12,
  catalog: id(4),
  channel: id(5),
  topic: 1,
  revision: 7,
  access: "read",
  expires: Date.now() + 3600000,
} as const;
const session = id(17).replace("-4000-", "-5000-");
const general = starterId(grant.catalog, "general"),
  dm = id(8);
const ids = [grant.channel, dm, general];
const identity = {
  session,
  grant: grant.grant,
  owner: grant.owner,
  persona: grant.persona,
  tenant: grant.tenant,
  catalog: grant.catalog,
};
const rows = () =>
  ids.map((channel, i) => ({
    role: ["primary", "owner", "read_only"][i],
    channel,
    topic: i + 1,
  }));
const reply = () => ({ ...identity, conversations: rows().reverse() });
const write = () => ({
  ...identity,
  channel: dm,
  topic: 2,
  operation: "ingest",
  live: rows().map(({ channel, topic }) => ({
    channel,
    topic,
    until: grant.expires,
  })),
  until: grant.expires,
});
it("checks all identities, role bindings and deadlines atomically, accepting the optional template UUIDv8", () => {
  const check = (raw: unknown) =>
    validateConversations(grant, session, grant.expires, raw);
  const [p, o, g] = rows();
  expect(g.channel[14]).toBe("8");
  expect(check(reply())).toHaveLength(3);
  expect(check({ ...identity, conversations: [o, p] })).toHaveLength(2);
  for (const k of Object.keys(identity))
    expect(() =>
      check({ ...reply(), [k]: k === "tenant" ? 78 : id(90) }),
    ).toThrow();
  for (const conversations of [
    [p, g],
    [o, g],
    [p, o, { ...g, role: "owner" }],
    [p, o, { ...g, role: "writer" }],
    [p, o, { ...g, channel: starterId(grant.catalog, "random") }],
    [p, { ...o, topic: p.topic }],
    [p, { ...o, channel: p.channel }],
    [{ ...p, channel: id(90) }, o],
    [{ ...p, topic: 42 }, o],
    ...[
      { topic: 0 },
      { topic: 2 ** 32 },
      { topic: 1.5 },
      { token: "A".repeat(128) },
      { token: "b".repeat(64) },
      { ticketUntil: Date.now() },
      { ticketUntil: Date.now() + 100000 },
    ].map((change) => [p, { ...o, ...change }]),
  ])
    expect(() => check({ ...identity, conversations })).toThrow();
  expect(() =>
    validateConversations(
      { ...grant, audience: "owner_dm" },
      session,
      grant.expires,
      reply(),
    ),
  ).toThrow();
  expect(() =>
    validateConversations(grant, session, Date.now() - 1, reply()),
  ).toThrow();
});
it("rejects foreign, duplicate and unscoped inline projections before opening any stream", () => {
  const receipt = {
    ...grant,
    session,
    sessionUntil: grant.expires,
    conversations: rows(),
  };
  expect(validateLease(grant, receipt).conversations).toEqual(rows());
  for (const conversations of [
    [rows()[0], rows()[0]],
    [{ ...rows()[0], channel: id(707) }, rows()[1]],
    [rows()[0], { ...rows()[1], topic: grant.topic }],
    [rows()[0], { ...rows()[1], token: "unknown" }],
    [],
    "ready",
    null,
  ])
    expect(() => validateLease(grant, { ...receipt, conversations })).toThrow();
  const direct = { ...grant, audience: "owner_dm" as const };
  expect(() => validateLease(direct, { ...receipt, ...direct })).toThrow();
  expect(() => validateLease(grant, { ...receipt, persona: id(47) })).toThrow();
});
it("shares replacement setup, keeps sibling reads independent and refuses stale selectors", async () => {
  const life = new AbortController();
  const dial = { signal: life.signal, unauthorized: false };
  const socket = () => fixtureConnection(vi.fn())();
  let current = socket();
  const authority = fixtureAuthority(grant);
  const target = rows()[1];
  authority.bind.mockResolvedValue(write());
  const binding = boundAccess(
    grant,
    session,
    authority,
    () => current,
    life.signal,
    () => target,
    "owner_send",
  );
  const owner = binding.reader(target);
  const builtin = binding.reader(rows()[2]);
  const first = await owner(dial);
  expect(first.connection).toBe(current);
  expect((await builtin(dial)).topic).toBe(3);
  expect(authority.bind).toHaveBeenCalledOnce();
  current = socket();
  const cancel = new AbortController();
  const cancelled = owner({ ...dial, signal: cancel.signal });
  const sibling = builtin(dial);
  cancel.abort();
  await expect(cancelled).rejects.toThrow();
  expect((await sibling).connection).toBe(current);
  expect((await owner(dial)).connection).toBe(current);
  await expect(owner({ ...dial, unauthorized: true })).rejects.toThrow();
  expect(authority.bind).toHaveBeenCalledTimes(2);
  current = socket();
  authority.bind.mockResolvedValueOnce({
    ...write(),
    live: write().live.slice(0, 2),
  });
  await expect(builtin(dial)).rejects.toThrow();
  expect((await owner(dial)).topic).toBe(target.topic);
  expect(authority.bind).toHaveBeenCalledTimes(3);
  life.abort();
  await expect(owner(dial)).rejects.toThrow();
});
async function open(
  discover: () => Promise<unknown>,
  bound?: {
    producer: import("./bound-access").SessionAuthority;
    connection: (
      origin: string,
    ) => import("boilstream-consumer/native").Http2Connection;
  },
  projection: unknown = "provision",
  ownerHistory?: OwnerHistory,
  receipts?: SendReceipts,
) {
  const delivered = vi.fn();
  const source = typedServerFixture([], true, ids, {
    workspaceId: grant.catalog,
    streamTokenLength: 128,
    ingestTokenLength: 128,
    onMessages: delivered,
  });
  const life = new AbortController();
  const socket = {
    origin: endpoint,
    setupNonce: async () => "nonce",
    fetch: source.fetch,
  };
  const bind = vi.fn(async (): Promise<unknown> => write());
  const primaryBind = fixtureAuthority(grant).bind;
  const auth = {
    primaryBind,
    ownerHistory,
    producer: {
      ownerSend: true,
      owner: () => endpoint,
      bind: ((connection, session, op, signal) =>
        op.op === "live"
          ? primaryBind(connection, session, op, signal)
          : bound
            ? bound.producer.bind(connection, session, op, signal)
            : bind()) satisfies import("./bound-access").SessionAuthority["bind"],
    },
    bind,
    release: vi.fn(async () => {}),
    conversations: vi.fn(discover),
    remembered: true,
    posting: vi.fn(),
  };
  let previous: typeof socket | undefined, wrapped: typeof socket | undefined;
  const target = ownerHistory ? { ...grant, issuer: helsinki.account } : grant;
  const reader = openDelegatedReader(
    target,
    {
      ...target,
      session,
      sessionUntil: grant.expires,
      conversations: projection,
    },
    auth,
    { endpoint, allowedOrigins: [endpoint] },
    bound
      ? (origin) => {
          const connection = bound.connection(origin);
          if (previous !== connection) {
            previous = connection;
            wrapped = {
              ...connection,
              fetch: (url, init) =>
                init?.method === "GET"
                  ? source.fetch(url, init)
                  : connection.fetch(url, init),
            };
          }
          return wrapped!;
        }
      : () => socket,
    life.signal,
    undefined,
    receipts,
  );
  const host = new Client({ name: "retained", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  await Promise.all([reader.server.connect(a), host.connect(b)]);
  const call = (name: string, args = {}) =>
    host.callTool({ name, arguments: args });
  const list = async () =>
    (await call("list_conversations")).structuredContent as {
      conversations: unknown[];
    };
  const read = async (channel_id: string, after?: string) => {
    const result = await call("read_messages", { channel_id, after });
    return {
      isError: result.isError,
      structuredContent: result.structuredContent as
        { cursor: string } | undefined,
    };
  };
  const send = (request_id: string, effect?: string) =>
    call("send_owner_dm", { request_id, body: "Private reply", effect });
  const close = async () => {
    life.abort();
    await reader.closed;
    source.close();
    expect(auth.release).toHaveBeenCalledOnce();
  };
  return { source, auth, list, read, call, send, close, delivered };
}

it("pins and reads a private widget with a read-only primary and no public fallback", async () => {
  const { call, close, delivered, list } = await open(async () => reply());
  try {
    await vi.waitFor(async () =>
      expect(await list()).toMatchObject({
        conversations: expect.arrayContaining([
          expect.objectContaining({ id: dm, ready: true }),
        ]),
      }),
    );
    const pin = {
      channel_id: dm,
      request_id: "private-widget",
      template: "club",
    };
    const sent = await call("pin_widget", pin);
    expect(sent.structuredContent).toMatchObject({
      receipts: [{ status: "accepted" }],
    });
    const message_id = delivered.mock.calls[0][0][0].message_id;
    await vi.waitFor(async () =>
      expect(
        (await call("read_widget", { channel_id: dm })).structuredContent,
      ).toMatchObject({ widget: { message_id } }),
    );
    const action = { block: "outings", item: "i1", active: true };
    expect(
      (
        await call("act_on_widget", {
          channel_id: dm,
          request_id: "widget-choice",
          message_id,
          action,
        })
      ).structuredContent,
    ).toMatchObject({ receipts: [{ status: "accepted" }] });
    expect(
      (await call("pin_widget", { ...pin, channel_id: grant.channel })).isError,
    ).toBe(true);
    expect(
      (await call("pin_widget", { ...pin, channel_id: general })).isError,
    ).toBe(true);
    expect(
      delivered.mock.calls.map(([events]) => events[0].channel_id),
    ).toEqual([dm, dm]);
    expect(delivered.mock.calls[1][0][0].thread_root_id).toBe(message_id);
    expect((await call("send_owner_dm", {request_id: "threaded-confirmation", body: "Counted",
      thread_root: message_id})).structuredContent).toMatchObject({receipt: {status: "accepted"}});
    expect(delivered.mock.calls[2][0][0]).toMatchObject({channel_id: dm, thread_root_id: message_id, reply_to_id: message_id});
    expect((await call("send_owner_dm", {request_id: "unknown-thread", body: "Counted",
      thread_root: general})).isError).toBe(true);
    expect(delivered).toHaveBeenCalledTimes(3);
  } finally {
    await close();
  }
});
it("publishes a new owner pin and reply with no recipient client and no ready DM reader", async () => {
  const submitted: string[] = [];
  const connection = fixtureConnection(async (_url, init) => {
    const headers = new Headers(init?.headers);
    expect(headers.get("x-boilstream-topic")).toBe("2");
    const request_id = headers.get("x-boilstream-request-id")!;
    submitted.push(request_id);
    return Response.json({status: "success", rows: 1, request_id, owner_instance: id(300), remaining_ms: 10});
  });
  const bind = vi.fn(async () => ({...write(), live: write().live.slice(0, 1)}));
  const { call, send, close, list } = await open(async () => reply(), {connection, producer: {owner: () => endpoint, bind}});
  try {
    await vi.waitFor(async () => expect(await list()).toMatchObject({
      conversations: expect.arrayContaining([expect.objectContaining({id: dm, ready: false})]),
    }));
    expect((await call("open_owner_activity")).structuredContent).toMatchObject({
      can_reply: true, retained_history: false,
    });
    const pin = {channel_id: dm, request_id: "offline-owner-pin", template: "club"};
    expect((await call("pin_widget", pin)).structuredContent).toMatchObject({receipts: [{status: "accepted"}]});
    expect((await send("offline-owner-reply")).structuredContent).toMatchObject({receipt: {status: "accepted"}});
    expect((await call("pin_widget", {...pin, request_id: "edit", replace_root: id(999)})).isError).toBe(true);
    expect((await call("pin_widget", {...pin, channel_id: general})).isError).toBe(true);
    expect(submitted).toHaveLength(2);
  } finally { await close(); }
});

it("loads Buddy's private message from retained history when the recipient returns", async () => {
  const storage = typedServerFixture([], true, ids, {
    workspaceId: grant.catalog,
    directPeers: new Map([[dm, grant.persona]]),
    persistentHistory: true,
  });
  const agent = await open(async () => reply(), {
    connection: fixtureConnection(storage.fetch),
    producer: { owner: () => endpoint, bind: async () => write() },
  });
  let recipient: ChatClient | undefined;
  try {
    expect(storage.liveReaders(dm)).toBe(0);
    const result = await agent.send("recipient-away");
    expect(result.structuredContent).toMatchObject({receipt: {status: "accepted"}});
    expect(storage.calls.filter(c => c.path === "/h2/ingest")).toHaveLength(1);
    expect(storage.calls.some(c => c.method === "GET")).toBe(false);

    recipient = new ChatClient(storage.connection);
    recipient.select(dm);
    const message = (result.structuredContent as {receipt: {message_id: string}}).receipt.message_id;
    await expect.poll(() => recipient!.getSnapshot().channels[dm].messages).toMatchObject([
      {message_id: message, sender_id: grant.persona, body: "Private reply"},
    ]);
    expect(storage.liveReaders(dm)).toBe(1);
    expect(storage.calls.filter(c => c.path === "/h2/ingest")).toHaveLength(1);
  } finally {
    recipient?.close();
    await agent.close();
    storage.close();
  }
});

it("keeps a timed-out read binding retryable and shares its recovered socket", async () => {
  const auth = fixtureAuthority(grant);
  const target = rows()[1];
  const signal = new AbortController().signal;
  auth.bind.mockRejectedValueOnce(new SessionFailure("request_timeout", undefined, "bind"))
    .mockResolvedValue(write());
  const binding = boundAccess(grant, session, auth, fixtureConnection(vi.fn()), signal, () => target, "owner_send");
  const dial = {signal, unauthorized: false};
  await expect(binding.reader(target)(dial)).rejects.toBeInstanceOf(TemporaryCredentialError);
  const [owner, general] = await Promise.all([binding.reader(target)(dial), binding.reader(rows()[2])(dial)]);
  expect(owner.connection).toBe(general.connection);
  expect(auth.bind).toHaveBeenCalledTimes(2);
  await expect(binding.reader(target)({...dial, unauthorized: true})).rejects.toBeInstanceOf(SessionFailure);
});

it("recovers a socket replacement during bodyless admission and submits both DMs exactly once", async () => {
  const auth = fixtureAuthority(grant);
  const target = rows()[1];
  const signal = new AbortController().signal;
  const old = fixtureConnection(vi.fn())();
  const ids: string[] = [];
  const next = fixtureConnection(async (_url, init) => {
    const request_id = new Headers(init?.headers).get("x-boilstream-request-id")!;
    ids.push(request_id);
    return Response.json({status: "success", rows: 1, request_id, owner_instance: id(300), remaining_ms: 10});
  })();
  let active = old;
  auth.bind.mockImplementation(async socket => {
    if (socket === old) active = next;
    return write();
  });
  const writer = boundAccess(grant, session, auth, () => active, signal, () => target, "owner_send");
  const requests = [id(80), id(81)];
  const result = await Promise.all(requests.map(requestId => writer.send({
    requestId, bytes: new Uint8Array([1]), rows: 1, signal, active: () => true,
  })));
  expect(result).toEqual([true, true]);
  expect(auth.bind.mock.calls.map(([connection]) => connection)).toEqual([old, next]);
  expect(old.fetch).not.toHaveBeenCalled();
  expect(ids.sort()).toEqual(requests);
});

it("leaves ambiguous pair access unavailable without a provisioning request", async () => {
  const { auth, list, send, call, close } = await open(
    async () => reply(),
    undefined,
    "unavailable",
  );
  try {
    await vi.waitFor(async () =>
      expect(await list()).toMatchObject({
        conversation_status: "owner_pair_unavailable",
        conversations: [{ ready: true, role: "primary" }],
      }),
    );
    expect(await call("open_owner_activity")).toMatchObject({
      isError: true, structuredContent: { reason: "owner_pair_unavailable" },
    });
    expect((await send("refused")).structuredContent).toMatchObject({
      receipt: { status: "not_sent" },
    });
    expect(auth.conversations).not.toHaveBeenCalled();
    expect(auth.primaryBind).toHaveBeenCalledOnce();
    expect(auth.bind).not.toHaveBeenCalled();
  } finally {
    await close();
  }
});

it("keeps the existing primary live while discovering, reads three isolated streams and writes only the exact DM", async () => {
  let finish!: (value: unknown) => void;
  const pending = new Promise((resolve) => {
    finish = resolve;
  });
  const { source, auth, list, read, send, call, delivered, close } = await open(
    () => pending,
  );
  try {
    await vi.waitFor(async () =>
      expect(await list()).toMatchObject({
        conversation_status: "discovering",
        conversations: [{ id: grant.channel, ready: true }],
      }),
    );
    const cursor = (await read(grant.channel)).structuredContent!
      .cursor as string;
    const opening = call("open_owner_activity");
    finish(reply());
    await vi.waitFor(async () =>
      expect(await list()).toMatchObject({
        conversation_status: "ready",
        conversations: [
          { role: "primary", id: grant.channel, ready: true, can_send: false },
          {
            role: "owner",
            id: dm,
            ready: true,
            can_send: false,
            send_tool: "send_owner_dm",
          },
          { role: "read_only", id: general, ready: true, can_send: false },
        ],
      }),
    );
    expect(JSON.stringify(await list())).not.toContain(session);
    expect((await read(grant.channel, cursor)).isError).toBeFalsy();
    for (const [i, actor_id] of [grant.persona, id(936)].entries())
      source.push(eventDraft({
        event_type: "message.created", workspace_id: grant.catalog, channel_id: dm, event_id: id(932 + i),
        message_id: id(934 + i), actor_id, occurred_at: 1796630000000000n, logical_clock: 1n,
        body_format: "plain", body: "out of scope",
      }));
    await vi.waitFor(async () => expect((await read(dm)).structuredContent).toMatchObject({
      messages: expect.arrayContaining([expect.objectContaining({id: id(935)})]),
    }));
    const cursors = await Promise.all(
      ids.map(
        async (key) => (await read(key)).structuredContent!.cursor as string,
      ),
    );
    expect(new Set(cursors).size).toBe(3);
    expect((await read(dm, cursor)).isError).toBe(true);
    expect((await opening).structuredContent).toMatchObject({
      role: "owner", channel_id: dm, owner_id: grant.owner, persona_id: grant.persona, can_reply: true,
    });
    const waiting = call("next_owner_activity");
    ids.forEach((channel_id, i) =>
      source.push(
        eventDraft({
          event_type: "message.created",
          workspace_id: grant.catalog,
          channel_id,
          event_id: id(400 + i),
          message_id: id(500 + i),
          actor_id: grant.owner,
          occurred_at: 1796630000000000n,
          logical_clock: 1n,
          body_format: "plain",
          body: "test " + i,
        }),
      ),
    );
    expect((await waiting).structuredContent).toMatchObject({
      channel_id: dm, messages: [{ id: id(500 + ids.indexOf(dm)), sender_id: grant.owner }],
    });
    for (const [i, key] of ids.entries())
      await vi.waitFor(async () =>
        expect((await read(key, cursors[i])).structuredContent).toMatchObject({
          messages: [{ body: "test " + i }],
        }),
      );
    for (const key of [dm, general])
      expect(
        (
          await call("send_messages", {
            channel_id: key,
            messages: [{ request_id: "no", body: "no" }],
          })
        ).isError,
      ).toBe(true);
    expect((await send("dm", "done")).structuredContent).toMatchObject({
      receipt: { status: "accepted" },
    });
    await send("dm", "done");
    expect(auth.posting).not.toHaveBeenCalled();
    expect(auth.bind).toHaveBeenCalledOnce();
    expect(delivered.mock.calls[0][0]).toMatchObject([
      { channel_id: dm, actor_id: grant.persona, body: "Private reply" },
    ]);
    expect(
      delivered.mock.calls[0][0][0].attributes.get("chat.spell")?.text,
    ).toBe("done");
    expect(delivered).toHaveBeenCalledOnce();
    expect(auth.conversations).toHaveBeenCalledOnce();
    const primaryCursor = (await read(grant.channel)).structuredContent!
      .cursor as string;
    const generalCursor = (await read(general)).structuredContent!
      .cursor as string;
    const opens = source.calls.length;
    source.refreshRequired(dm);
    await vi.waitFor(() => expect(source.calls.length).toBeGreaterThan(opens));
    await vi.waitFor(() => expect(source.liveReaders(dm)).toBe(1));
    expect((await read(grant.channel, primaryCursor)).isError).toBeFalsy();
    expect((await read(general, generalCursor)).isError).toBeFalsy();
    expect(auth.conversations).toHaveBeenCalledOnce();
    expect(auth.bind).toHaveBeenCalledOnce();
  } finally {
    await close();
  }
});
it("preserves primary but denies private sends after failed discovery, without retries", async () => {
  const { auth, list, send, close } = await open(async () => {
    throw new SessionFailure("owner_pair_unavailable");
  });
  try {
    await vi.waitFor(async () =>
      expect(await list()).toMatchObject({
        conversation_status: "owner_pair_unavailable",
        conversations: [{ ready: true, role: "primary" }],
      }),
    );
    expect((await send("blocked")).structuredContent).toMatchObject({
      receipt: { status: "not_sent", reason: "owner_pair_unavailable" },
    });
    expect(auth.bind).not.toHaveBeenCalled();
    expect(auth.conversations).toHaveBeenCalledOnce();
  } finally {
    await close();
  }
});
it("shares one replacement bind across all readers after provisioning a missing pair", async () => {
  let socket = fixtureConnection(vi.fn())();
  const bind = vi.fn(async () => write());
  const { source, auth, close } = await open(async () => reply(), {
    producer: { owner: () => endpoint, bind },
    connection: () => socket,
  });
  const ready = (count: number) =>
    vi.waitFor(() => {
      expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(
        count,
      );
      for (const id of ids) expect(source.liveReaders(id)).toBe(1);
    });
  try {
    await ready(3);
    expect(auth.primaryBind).toHaveBeenCalledOnce();
    expect(bind).toHaveBeenCalledOnce();
    socket = fixtureConnection(vi.fn())();
    for (const id of ids) source.refreshRequired(id);
    await ready(6);
    expect(auth.primaryBind).toHaveBeenCalledOnce();
    expect(bind).toHaveBeenCalledTimes(2);
    expect(auth.conversations).toHaveBeenCalledOnce();
    expect(source.calls.every((c) => c.path === "/stream/v3")).toBe(true);
  } finally {
    await close();
  }
});

it("binds once at discovery and uses one POST per private send even with a stalled reply", async () => {
  const origin = endpoint;
  const proof = write();
  const bind = vi.fn(async (): Promise<unknown> => proof);
  let release!: () => void;
  const hold = new Promise<void>((r) => {
    release = r;
  });
  const requests: string[] = [];
  const fetcher: typeof fetch = async (input, init) => {
    expect(input).toBe(origin + "/h2/ingest");
    expect(init?.method).toBe("POST");
    const h = new Headers(init?.headers);
    expect(h.has("authorization") || h.has("dpop")).toBe(false);
    expect(h.get("x-boilstream-session")).toBe(session);
    expect(h.get("x-boilstream-topic")).toBe(String(proof.topic));
    const request_id = h.get("x-boilstream-request-id")!;
    requests.push(request_id);
    if (requests.length === 1) await hold;
    return Response.json({
      status: "success",
      rows: 1,
      request_id,
      owner_instance: id(300),
      remaining_ms: 1800,
    });
  };
  let transport = { origin, setupNonce: async () => "nonce", fetch: fetcher };
  const { send, auth, source, close } = await open(async () => reply(), {
    producer: { owner: () => origin, bind },
    connection: () => transport,
  });
  try {
    await vi.waitFor(() => expect(bind).toHaveBeenCalledOnce());
    await vi.waitFor(() =>
      expect(ids.every((id) => source.liveReaders(id) === 1)).toBe(true),
    );
    // Placement accompanied the retained attachment.
    expect(source.calls.filter((c) => c.path === "/stream/owner")).toHaveLength(
      0,
    );
    const held = send("first");
    await vi.waitFor(() => expect(requests).toHaveLength(1));
    const rest = await Promise.all(
      Array.from({ length: 9 }, (_, i) => send("other-" + i)),
    );
    expect(new Set(requests).size).toBe(10);
    for (const result of rest)
      expect(result.structuredContent).toMatchObject({
        receipt: { status: "accepted" },
      });
    expect(bind).toHaveBeenCalledOnce();
    release();
    expect((await held).structuredContent).toMatchObject({
      receipt: { status: "accepted" },
    });
    transport = { ...transport };
    const wrong = [
      { persona: id(999) },
      { grant: id(990) },
      { session: id(998) },
      { owner: id(997) },
      { tenant: 99 },
      { catalog: id(996) },
      { channel: grant.channel },
      { topic: grant.topic },
      { until: Date.now() - 1 },
      { until: grant.expires + 1 },
      { token: "f".repeat(128) },
    ];
    for (const [i, patch] of wrong.entries()) {
      bind.mockResolvedValueOnce({ ...proof, ...patch });
      expect((await send("mismatch-" + i)).structuredContent).toMatchObject({
        receipt: { status: "not_sent" },
      });
    }
    expect(requests).toHaveLength(10);
    expect((await send("new")).structuredContent).toMatchObject({
      receipt: { status: "accepted" },
    });
    expect(requests).toHaveLength(11);
    expect(bind).toHaveBeenCalledTimes(2 + wrong.length);
    expect(auth.bind).not.toHaveBeenCalled();
    expect(source.calls.some((c) => c.path.startsWith("/ingest/"))).toBe(false);
  } finally {
    release();
    await close();
  }
});

it("allows ten concurrent owner sends while all three live subscriptions remain readable", async () => {
  const dir = await mkdtemp(join(tmpdir(), "ketju-concurrent-receipts-"));
  const database = new ReceiptDatabase(dir);
  const { source, delivered, send, close, read, auth, list } = await open(
    async () => {
      throw Error("unexpected management request");
    },
    undefined,
    rows().reverse(),
    undefined,
    database.scope(grant),
  );
  let release!: () => void;
  const held = new Promise<void>((r) => {
    release = r;
  });
  delivered.mockImplementationOnce(() => held);
  try {
    await vi.waitFor(() =>
      expect(ids.every((id) => source.liveReaders(id) === 1)).toBe(true),
    );
    const first = send("held");
    await vi.waitFor(() => expect(delivered).toHaveBeenCalledOnce());
    const others = await Promise.all(
      Array.from({ length: 9 }, (_, i) => send("dm-" + i)),
    );
    for (const [i, r] of others.entries())
      expect(r.structuredContent).toMatchObject({
        receipt: { request_id: "dm-" + i, status: "accepted" },
      });
    expect(delivered).toHaveBeenCalledTimes(10);
    expect(await list()).toMatchObject({ conversation_status: "ready" });
    expect(auth.conversations).not.toHaveBeenCalled();
    expect(auth.primaryBind).not.toHaveBeenCalled();
    expect(auth.bind).toHaveBeenCalledOnce();
    expect(source.calls.some((c) => c.path === "/stream/owner")).toBe(false);
    for (const [events] of delivered.mock.calls)
      expect(events).toMatchObject([
        { channel_id: dm, actor_id: grant.persona },
      ]);
    for (const id of ids) {
      expect((await read(id)).isError).toBeFalsy();
      expect(source.liveReaders(id)).toBe(1);
    }
    release();
    expect((await first).structuredContent).toMatchObject({
      receipt: { request_id: "held", status: "accepted" },
    });
  } finally {
    release();
    await close();
    await database.close();
    await rm(dir, {recursive: true, force: true});
  }
});

it("replaces an expired cached binding before a new send with no timer", async () => {
  const now = Date.now();
  const clock = vi.spyOn(Date, "now").mockReturnValue(now);
  try {
    const auth = fixtureAuthority(grant);
    auth.bind
      .mockResolvedValueOnce({ ...write(), until: now + 1000 })
      .mockResolvedValue(write());
    const target = rows()[1];
    const signal = new AbortController().signal;
    const fetch = vi.fn(async () =>
      Response.json({
        status: "success",
        rows: 1,
        request_id: id(66),
        owner_instance: id(300),
        remaining_ms: 10,
      }),
    );
    const access = boundAccess(
      grant,
      session,
      auth,
      fixtureConnection(fetch),
      signal,
      () => target,
      "owner_send",
    );
    await access.reader(target)({ signal, unauthorized: false });
    clock.mockReturnValue(now + 1001);
    const send = () =>
      access.send({
        signal,
        active: () => true,
        requestId: id(66),
        rows: 1,
        bytes: new Uint8Array([1]),
      });
    await expect(send()).resolves.toBe(true);
    expect(auth.bind).toHaveBeenCalledTimes(2);
    expect(fetch).toHaveBeenCalledOnce();
  } finally {
    clock.mockRestore();
  }
});

it.each([
  [{ error: "Producer binding expired" }, "binding_expired"],
  [{ error: "Producer binding required" }, "binding_required"],
  [{ error: "Message write not permitted" }, "message_write_denied"],
  [{ code: "message_write_denied" }, "message_write_denied"],
  [{ error: "Topic access denied" }, "topic_denied"],
  [{ error: "Message write not permitted: secret" }, undefined],
  [{ code: "unrecognized-private-value" }, undefined],
  [{ error: "secret".repeat(900) }, undefined],
])("reports only known owner write refusal reasons", async (body, expected) => {
  const request = vi.fn(async () => Response.json(body, { status: 403 }));
  const { send, close } = await open(async () => reply(), {
    producer: { owner: () => endpoint, bind: async () => write() },
    connection: fixtureConnection(request),
  });
  try {
    const result = await send("refused");
    const { receipt } = result.structuredContent as { receipt: { status: string; denial?: string } };
    expect(receipt.status).toBe("unconfirmed");
    expect(receipt.denial).toBe(expected);
    expect(JSON.stringify(result)).not.toContain("secret");
    expect(request).toHaveBeenCalledOnce();
  } finally { await close(); }
});

it("repairs a refused private binding and never replays the DM", async () => {
  const bind = vi.fn(async () => write());
  const ids: string[] = [];
  const connection = fixtureConnection(async (_, init) => {
    const headers = new Headers(init?.headers);
    expect(headers.get("x-boilstream-topic")).toBe("2");
    const request_id = headers.get("x-boilstream-request-id")!;
    ids.push(request_id);
    if (ids.length === 1) return Response.json({code: "binding_required"}, {status: 403});
    return Response.json({status: "success", rows: 1, request_id, owner_instance: id(300), remaining_ms: 10});
  });
  const {send, close} = await open(async () => reply(), {producer: {owner: () => endpoint, bind}, connection});
  try {
    const first = await send("original");
    expect(first.structuredContent).toMatchObject({receipt: {status: "unconfirmed", denial: "binding_required"}});
    await vi.waitFor(() => expect(bind).toHaveBeenCalledTimes(2));
    expect((await send("original")).structuredContent).toEqual(first.structuredContent);
    expect(ids).toHaveLength(1);
    expect((await send("another")).structuredContent).toMatchObject({receipt: {status: "accepted"}});
    expect(new Set(ids).size).toBe(2);
    expect(bind).toHaveBeenCalledTimes(2);
  } finally { await close(); }
});

it.each([500, 503])("shares temporary HTTP %i setup retries before dispatching independent private writes", async status => {
  const signal = new AbortController().signal;
  const target = rows()[1];
  const auth = fixtureAuthority(grant);
  auth.bind
    .mockRejectedValueOnce(
      new SessionFailure("session_unavailable", status, "bind"),
    )
    .mockResolvedValue(write());
  const fetch = vi.fn(async (_url: unknown, init?: RequestInit) =>
    Response.json({
      status: "success",
      rows: 1,
      request_id: new Headers(init?.headers).get("x-boilstream-request-id"),
      owner_instance: id(300),
      remaining_ms: 10,
    }),
  );
  const access = boundAccess(
    grant,
    session,
    auth,
    fixtureConnection(fetch),
    signal,
    () => target,
    "owner_send",
  );
  const sends = [1, 2].map((n) =>
    access.send({
      signal,
      active: () => true,
      requestId: id(n),
      rows: 1,
      bytes: new Uint8Array([n]),
    }),
  );
  expect(fetch).not.toHaveBeenCalled();
  await expect(Promise.all(sends)).resolves.toEqual([true, true]);
  expect(auth.bind).toHaveBeenCalledTimes(2);
  expect(fetch).toHaveBeenCalledTimes(2);
});

it.each([401, 403, 421, 429, 503, 200, 0])(
  "reports safe diagnostic details after %s without replay or poisoning late receipts",
  async (status) => {
    const bind = vi.fn(async () => write());
    let release!: () => void;
    const hold = new Promise<void>((done) => {
      release = done;
    });
    const requests: string[] = [];
    const transport = fixtureConnection(async (_, init) => {
      const request_id = new Headers(init?.headers).get(
        "x-boilstream-request-id",
      )!;
      requests.push(request_id);
      if (requests.length === 1) await hold;
      else if (requests.length === 2) {
        if (!status) throw Error("secret transport detail");
        return new Response("secret response", { status });
      }
      return Response.json({
        status: "success",
        rows: 1,
        request_id,
        owner_instance: id(300),
        remaining_ms: 50,
      });
    });
    const { send, close } = await open(async () => reply(), {
      producer: { owner: () => endpoint, bind },
      connection: transport,
    });
    try {
      const first = send("slow");
      await vi.waitFor(() => expect(requests).toHaveLength(1));
      const failed = await send("failed");
      expect(failed.structuredContent).toMatchObject({
        receipt: {
          status: "unconfirmed",
          event_id: requests[1],
          failure: !status
            ? "transport"
            : status === 200
              ? "invalid_receipt"
              : "http",
          ...(status && { http_status: status }),
        },
      });
      expect(JSON.stringify(failed)).not.toContain("secret");
      expect((await send("failed")).structuredContent).toEqual(
        failed.structuredContent,
      );
      expect(requests).toHaveLength(2);
      expect(bind).toHaveBeenCalledOnce();
      expect((await send("independent")).structuredContent).toMatchObject({
        receipt: { status: "accepted" },
      });
      expect(bind).toHaveBeenCalledTimes(
        [401, 403, 421].includes(status) ? 2 : 1,
      );
      release();
      expect((await first).structuredContent).toMatchObject({
        receipt: { status: "accepted" },
      });
      expect(requests).toHaveLength(3);
    } finally {
      release();
      await close();
    }
  },
);

it("never resubmits an owner write after a lost acknowledgement", async () => {
  const { auth, source, delivered, send, close } = await open(async () =>
    reply(),
  );
  try {
    await vi.waitFor(() => expect(source.liveReaders(dm)).toBe(1));
    delivered.mockRejectedValueOnce(Error("lost ACK"));
    const first = await send("uncertain");
    expect(first.structuredContent).toMatchObject({
      receipt: { status: "unconfirmed" },
    });
    expect((await send("uncertain")).structuredContent).toEqual(
      first.structuredContent,
    );
    expect(auth.bind).toHaveBeenCalledOnce();
    expect(source.calls.filter((c) => c.method === "POST")).toHaveLength(1);
    expect(delivered.mock.calls[0][0]).toMatchObject([{ channel_id: dm }]);
  } finally {
    await close();
  }
});
it("joins pending discovery for an immediate DM without starting another request", async () => {
  let finish!: (value: unknown) => void;
  const pending = new Promise((resolve) => {
    finish = resolve;
  });
  const { auth, send, close } = await open(() => pending);
  try {
    const sending = send("immediate");
    await new Promise((resolve) => setImmediate(resolve));
    expect(auth.bind).not.toHaveBeenCalled();
    finish(reply());
    expect((await sending).structuredContent).toMatchObject({
      receipt: { status: "accepted" },
    });
    expect(auth.bind).toHaveBeenCalledOnce();
    expect(auth.conversations).toHaveBeenCalledOnce();
  } finally {
    await close();
  }
});

it("restores only private missed rows, preserves the live tail and never checkpoints an unread page", async () => {
  let anchor: string | undefined = id(600);
  const remember = vi.fn(
    async (channel: string, topic: number, message: string) => {
      expect([channel, topic]).toEqual([dm, 2]);
      anchor = message;
    },
  );
  const authorize = vi.fn<OwnerHistory["authorize"]>(async (key, before) => ({
    ...identity,
    session: key,
    channel: dm,
    revision: 1,
    page: { before },
    expires: Date.now() + 3000,
    endpoint: new URL(helsinki.owners[0]).hostname + ":9495",
    token: "fixture.dm.proof",
    ca: "local",
  }));
  const history = { authorize, remember, last: () => anchor };
  let finish!: () => void;
  const gate = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const row = (n: number) => ({
    id: id(n),
    sender_id: grant.owner,
    micros: 1796630000000000 + n,
    body: "recovered " + n,
    thread_id: "",
  });
  const run = vi
    .spyOn(original, "nativeRead")
    .mockImplementation(async (raw) => {
      const req = JSON.parse(raw);
      expect(req.channel).toBe(dm);
      if (req.page.before)
        return { messages: [row(601), row(600), row(599)], next: null };
      await gate;
      return {
        messages: [row(603), row(602)],
        next: { micros: row(602).micros, message: id(602) },
      };
    });
  const first = await open(async () => reply(), undefined, rows(), history);
  try {
    await vi.waitFor(() => expect(run).toHaveBeenCalledOnce());
    const initial = (await first.read(dm)).structuredContent!;
    expect(initial).toMatchObject({ history_status: "loading", messages: [] });
    expect((await first.read(general)).isError).toBeFalsy();
    for (const channel_id of [grant.channel, general, id(99)])
      expect(
        (await first.call("read_channel_history", { channel_id })).isError,
      ).toBe(true);
    first.source.push(
      eventDraft({
        event_type: "message.created",
        workspace_id: grant.catalog,
        channel_id: dm,
        event_id: id(703),
        message_id: id(603),
        actor_id: grant.owner,
        occurred_at: 1796630000000603n,
        logical_clock: 1n,
        body_format: "plain",
        body: "live",
      }),
    );
    await vi.waitFor(async () =>
      expect(
        (await first.read(dm, initial.cursor)).structuredContent,
      ).toMatchObject({ messages: [{ body: "live" }] }),
    );
    const cursor = (await first.read(dm)).structuredContent!.cursor;
    const waiter = first.call("read_messages", {
      channel_id: dm,
      after: cursor,
      wait_ms: 3000,
    });
    expect(remember).not.toHaveBeenCalled();
    finish();
    expect((await waiter).structuredContent).toMatchObject({
      history_status: "ready",
      messages: [{ body: "recovered 601" }, { body: "recovered 602" }],
    });
    expect((await first.read(dm)).structuredContent).toMatchObject({
      messages: [
        { body: "recovered 601" },
        { body: "recovered 602" },
        { body: "live" },
      ],
    });
    await vi.waitFor(() => expect(anchor).toBe(id(603)));
    expect(authorize).toHaveBeenCalledTimes(2);
    expect(
      (await first.call("read_channel_history", { channel_id: dm }))
        .structuredContent,
    ).toMatchObject({
      channel_id: dm,
      untrusted: true,
      messages: [{ id: id(603) }, { id: id(602) }],
    });
    expect((await first.read(grant.channel)).structuredContent).toMatchObject({
      messages: [],
    });
  } finally {
    finish();
    await first.close();
    run.mockRestore();
  }
  const secondRun = vi.spyOn(original, "nativeRead").mockResolvedValue({
    messages: [row(605), row(604), row(603)],
    next: null,
  });
  const second = await open(async () => reply(), undefined, rows(), history);
  try {
    await vi.waitFor(async () =>
      expect((await second.list()).conversations).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ role: "owner", history_status: "ready" }),
        ]),
      ),
    );
    expect(anchor).toBe(id(603));
    expect((await second.read(dm)).structuredContent).toMatchObject({
      messages: [{ id: id(604) }, { id: id(605) }],
    });
    await vi.waitFor(() => expect(anchor).toBe(id(605)));
    expect(secondRun).toHaveBeenCalledOnce();
    const previous = (await second.read(dm)).structuredContent!.cursor;
    const primary = (await second.read(grant.channel)).structuredContent!
      .cursor;
    secondRun.mockResolvedValueOnce({
      messages: [row(608), row(607), row(606), row(605)],
      next: null,
    });
    second.source.refreshRequired(dm);
    await vi.waitFor(() => expect(secondRun).toHaveBeenCalledTimes(2));
    expect((await second.read(dm, previous)).isError).toBe(true);
    expect((await second.read(grant.channel, primary)).isError).toBeFalsy();
    const chunk = await second.call("read_messages", {
      channel_id: dm,
      limit: 2,
    });
    expect(chunk.structuredContent).toMatchObject({
      more: true,
      messages: [
        { id: id(606), recovered: true },
        { id: id(607), recovered: true },
      ],
    });
    expect(anchor).toBe(id(605));
    expect(
      (
        await second.read(
          dm,
          (chunk.structuredContent as { cursor: string }).cursor,
        )
      ).structuredContent,
    ).toMatchObject({
      more: false,
      messages: [{ id: id(608), recovered: true }],
    });
    await vi.waitFor(() => expect(anchor).toBe(id(608)));
    expect(second.auth.bind).toHaveBeenCalledOnce();
    expect(second.delivered).not.toHaveBeenCalled();
  } finally {
    await second.close();
    secondRun.mockRestore();
  }
});

it("retains an uncertain private send across a fresh delegated MCP session and never posts it again", async () => {
  const dir = await mkdtemp(join(tmpdir(), "ketju-owner-receipt-"));
  const db = new ReceiptDatabase(dir),
    store = db.scope(grant);
  const posted: string[] = [];
  const socket = {
    origin: endpoint,
    setupNonce: async () => "nonce",
    fetch: async (url: RequestInfo | URL, init?: RequestInit) => {
      expect(url).toBe(endpoint + "/h2/ingest");
      posted.push(new Headers(init?.headers).get("x-boilstream-request-id")!);
      throw Error("acknowledgement lost");
    },
  };
  const attach = () =>
    open(
      async () => reply(),
      {
        producer: { owner: () => endpoint, bind: async () => write() },
        connection: () => socket,
      },
      "provision",
      undefined,
      store,
    );
  try {
    let first: { receipt: unknown };
    const one = await attach();
    try {
      first = (await one.send("dm-once")).structuredContent as {
        receipt: unknown;
      };
      expect(first).toMatchObject({
        receipt: {
          status: "unconfirmed",
          event_id: posted[0],
          batch_request_id: posted[0],
        },
      });
    } finally {
      await one.close();
    }
    const two = await attach();
    try {
      expect((await two.send("dm-once")).structuredContent).toEqual(first);
      await vi.waitFor(async () =>
        expect(
          (
            await two.call("get_send_receipts", {
              channel_id: dm,
              request_id: "dm-once",
            })
          ).structuredContent,
        ).toEqual({ receipts: [first!.receipt] }),
      );
      expect(
        (
          await two.call("get_send_receipts", {
            channel_id: grant.channel,
            request_id: "dm-once",
          })
        ).structuredContent,
      ).toEqual({ receipts: [] });
      expect(posted).toHaveLength(1);
    } finally {
      await two.close();
    }
  } finally {
    await db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("reconciles one lost DM acknowledgement from the new owner's approved history after restart", async () => {
  const dir = await mkdtemp(join(tmpdir(), "ketju-owner-move-"));
  const target = { ...grant, issuer: helsinki.account };
  let database = new ReceiptDatabase(dir);
  const owners = helsinki.owners.map((url) => new URL(url).hostname + ":9495");
  let owner = owners[0];
  const history: OwnerHistory = {
    last: () => undefined,
    remember: async () => {},
    authorize: async (key, before) => ({
      ...identity,
      session: key,
      channel: dm,
      revision: 1,
      page: { before, creation_ids: true },
      expires: Date.now() + 3000,
      endpoint: owner,
      token: "fixture.dm.proof",
      ca: "local",
    }),
  };
  let creation:
    { event_id: string; message_id: string; actor_id: string } | undefined;
  const pages = vi
    .spyOn(original, "nativeRead")
    .mockImplementation(async (raw) => {
      const req = JSON.parse(raw);
      expect(req.channel).toBe(dm);
      expect(req.endpoint).toBe(owner);
      return {
        messages:
          creation && owner === owners[1]
            ? [
                {
                  id: creation.message_id,
                  creation_event_id: creation.event_id,
                  sender_id: creation.actor_id,
                  body: "edited since intake",
                  micros: 1796630000000000,
                  thread_id: "",
                },
              ]
            : [],
        next: null,
      };
    });
  const attach = () =>
    open(
      async () => reply(),
      undefined,
      rows(),
      history,
      database.scope(target),
    );
  try {
    const first = await attach();
    try {
      first.delivered.mockImplementationOnce(async (events) => {
        creation = events[0];
        throw Error("lost acknowledgement after intake");
      });
      const sent = await first.send("owner-move");
      expect(sent.structuredContent).toMatchObject({
        receipt: { status: "unconfirmed", event_id: creation!.event_id },
      });
      expect(
        first.source.calls.filter((c) => c.method === "POST"),
      ).toHaveLength(1);
    } finally {
      await first.close();
    }
    await database.close();
    database = new ReceiptDatabase(dir);
    owner = owners[1];
    const second = await attach();
    try {
      const lookup = () =>
        second.call("get_send_receipts", {
          channel_id: dm,
          request_id: "owner-move",
        });
      await vi.waitFor(async () =>
        expect((await lookup()).structuredContent).toMatchObject({
          receipts: [
            {
              status: "accepted",
              confirmed_by: "approved_history",
              message_id: creation!.message_id,
              event_id: creation!.event_id,
            },
          ],
        }),
      );
      expect(
        (
          await second.call("get_send_receipts", {
            channel_id: grant.channel,
            request_id: "owner-move",
          })
        ).structuredContent,
      ).toEqual({ receipts: [] });
      expect(
        second.source.calls.filter((c) => c.method === "POST"),
      ).toHaveLength(0);
      expect(
        pages.mock.calls.some(
          ([raw]) => JSON.parse(raw).endpoint === owners[1],
        ),
      ).toBe(true);
    } finally {
      await second.close();
    }
  } finally {
    pages.mockRestore();
    await database.close();
    await rm(dir, { recursive: true, force: true });
  }
});
