import {
  fixtureAuthority,
  fixtureConnection,
} from "../../scripts/fixtures/bound-reader";
import { TemporaryCredentialError } from "boilstream-consumer";
// @vitest-environment node
import { expect, it, vi, afterEach } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { typedServerFixture } from "../../scripts/fixtures/typed-server";
import { id } from "../directory/test-fixtures";
import { eventDraft } from "../chat/schema";
import { openDelegatedReader } from "./delegated";

const origin = "https://typed-fixture.test";
const deployment = { endpoint: origin, allowedOrigins: [origin] };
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
const sessionId = id(6).replace("-4000-", "-5000-");
const receipt = () => ({
  ...grant,
  session: sessionId,
  sessionUntil: grant.expires,
});
const ops = () => ({
  producer: fixtureAuthority(grant),
  release: vi.fn(async () => {}),
});
afterEach(() => vi.useRealTimers());
it("delivers a V3 event for the delegated actor and closes the stream on revocation", async () => {
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const auth = ops(),
    lifetime = new AbortController();
  const reader = openDelegatedReader(
    grant,
    receipt(),
    auth,
    deployment,
    fixtureConnection(source.fetch),
    lifetime.signal,
  );
  const host = new Client({ name: "test", version: "1" });
  const [local, remote] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([reader.server.connect(remote), host.connect(local)]);
    const call = async (name: string, args = {}) =>
      host.callTool({ name, arguments: args });
    await vi.waitFor(async () =>
      expect(
        (await call("list_conversations")).structuredContent,
      ).toMatchObject({
        agent: { actor_id: grant.persona },
        conversations: [{ id: grant.channel, ready: true, can_send: false }],
      }),
    );
    const deliver = async (n: number, body: string) => {
      source.push(
        eventDraft({
          event_type: "message.created",
          workspace_id: grant.catalog,
          channel_id: grant.channel,
          event_id: id(n),
          message_id: id(n + 1),
          actor_id: id(9),
          occurred_at: 1796630000000000n,
          logical_clock: 1n,
          body_format: "plain",
          body,
        }),
      );
      await vi.waitFor(async () =>
        expect(
          (await call("read_messages", { channel_id: grant.channel }))
            .structuredContent,
        ).toMatchObject({ messages: [{ body }] }),
      );
    };
    await deliver(7, "Incoming review");
    source.refreshRequired(grant.channel);
    await vi.waitFor(async () => {
      expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(
        2,
      );
      expect(source.liveReaders(grant.channel)).toBe(1);
      expect(
        (await call("read_messages", { channel_id: grant.channel }))
          .structuredContent,
      ).toMatchObject({ messages: [] });
    });
    await deliver(17, "After reset");
    expect((await host.listTools()).tools.map((t) => t.name)).toEqual([
      "list_artifacts","read_artifact",
      "list_conversations",
      "read_app_layout",
      "read_messages",
      "get_send_receipts",
      "create_channel_theme",
    ]);
    expect(source.calls.some((c) => c.path === "/stream/v3")).toBe(true);
    expect(
      source.calls.every(
        (c) =>
          c.method === "GET" &&
          ["/stream/v3", "/stream/owner"].includes(c.path),
      ),
    ).toBe(true);
    lifetime.abort();
    await reader.closed;
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(0));
    expect(auth.release).toHaveBeenCalledTimes(1);
  } finally {
    lifetime.abort();
    await host.close();
    source.close();
  }
});
it.each([1, 10])("keeps %i agents current without idle server requests", async (count) => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout", "setInterval", "clearInterval"] });
  const agents = Array.from({ length: count }, (_, i) => ({
    target: {
      ...grant,
      persona: id(100 + i),
      grant: id(200 + i),
      handle: "agent" + i,
    },
    session: id(300 + i).replace("-4000-", "-5000-"),
    auth: ops(),
    life: new AbortController(),
  }));
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const socket = fixtureConnection(source.fetch);
  const readers = agents.map(({ target, session, auth, life }) => {
    auth.producer = fixtureAuthority(target);
    const reader = openDelegatedReader(
      target,
      { ...receipt(), ...target, session, sessionUntil: target.expires },
      auth,
      deployment,
      socket,
      life.signal,
    );
    const host = new Client({ name: target.handle, version: "1" });
    const [local, remote] = InMemoryTransport.createLinkedPair();
    return { reader, host, local, remote, target };
  });
  try {
    await Promise.all(
      readers.map(async ({ reader, host, local, remote, target }) => {
        await Promise.all([reader.server.connect(remote), host.connect(local)]);
        await vi.waitFor(async () => {
          const list = await host.callTool({
            name: "list_conversations",
            arguments: {},
          });
          expect(list.structuredContent).toMatchObject({
            agent: { actor_id: target.persona },
            conversations: [{ id: grant.channel, ready: true }],
          });
        });
      }),
    );
    expect(source.liveReaders(grant.channel)).toBe(count);
    const requestsAfterSetup = source.calls.length;
    // This fetch fixture uses the heartbeat-based V3 transport. The native
    // SDK negotiates quiet H2 separately on a real TLS connection.
    for (let interval = 0; interval < 6; interval++) {
      source.heartbeat(grant.channel);
      await vi.advanceTimersByTimeAsync(20_000);
    }
    await Promise.all(readers.map(({ host }) =>
      host.callTool({ name: "list_conversations", arguments: {} })));
    expect(source.calls.slice(requestsAfterSetup)).toEqual([]);
    for (const { auth } of agents) {
      expect(auth.producer.bind).toHaveBeenCalledOnce();
      expect(auth.release).not.toHaveBeenCalled();
    }
    agents[0].life.abort();
    await readers[0].reader.closed;
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(count - 1));
    expect(agents[0].auth.release).toHaveBeenCalledOnce();
    source.push(
      eventDraft({
        event_type: "message.created",
        workspace_id: grant.catalog,
        channel_id: grant.channel,
        event_id: id(400),
        message_id: id(401),
        actor_id: grant.owner,
        occurred_at: 1796630000000000n,
        logical_clock: 1n,
        body_format: "plain",
        body: "Still connected?",
      }),
    );
    await Promise.all(
      readers.slice(1).map(async ({ host }) => {
        await vi.waitFor(async () => {
          const result = await host.callTool({
            name: "read_messages",
            arguments: { channel_id: grant.channel },
          });
          expect(result.structuredContent).toMatchObject({
            messages: [{ body: "Still connected?" }],
          });
        });
      }),
    );
    for (const { auth } of agents.slice(1)) {
      expect(auth.release).not.toHaveBeenCalled();
      expect(auth.producer.bind).toHaveBeenCalledOnce();
    }
    expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(
      count,
    );
  } finally {
    agents.forEach(({ life }) => life.abort());
    await Promise.all(readers.map(({ reader }) => reader.closed));
    await Promise.all(readers.map(({ host }) => host.close()));
    source.close();
  }
});
it("refuses a changed or wider receipt before a network read", () => {
  const fetcher = vi.fn();
  for (const patch of [
    { owner: id(2) },
    { persona: id(1) },
    { grant: id(5) },
    { access: "write" },
    { audience: "owner_dm" },
    { issuer: "https://other.example.test" },
    { tenant: 11 },
    { topic: 2 },
    { catalog: id(5) },
    { channel: id(10) },
    { revision: 8 },
    { sessionUntil: Date.now() - 1 },
    { sessionUntil: grant.expires + 1 },
    { token: "1".repeat(128) },
    { ingest_token: "no" },
  ]) {
    expect(() =>
      openDelegatedReader(
        grant,
        { ...receipt(), ...patch },
        ops(),
        deployment,
        fetcher,
        new AbortController().signal,
      ),
    ).toThrow();
  }
  expect(fetcher).not.toHaveBeenCalled();
});
it.each(["approved", "missing", "lost"])(
  "keeps live reads available during %s consent restore",
  async (decision) => {
    const delivered = vi.fn();
    const source = typedServerFixture([], true, [grant.channel], {
      workspaceId: grant.catalog,
      ingestTokenLength: 128,
      onMessages: delivered,
    });
    const lifetime = new AbortController();
    let release!: () => void;
    const restoring = new Promise<void>((done) => (release = done));
    const now = Date.now();
    const posting = vi.fn(
      async (session: string, request: string, action: string) => {
        if (action === "resume") {
          await restoring;
          if (decision === "lost") throw Error("synthetic transport loss");
        }
        if (decision === "missing") return { status: "unavailable" };
        return {
          session,
          request,
          status: "approved",
          revision: 2,
          expires: grant.expires,
          decisionDeadline: now - 1000,
        };
      },
    );
    const producer = fixtureAuthority(grant);
    const reader = openDelegatedReader(
      grant,
      receipt(),
      { ...ops(), remembered: true, posting, producer },
      deployment,
      fixtureConnection(source.fetch),
      lifetime.signal,
    );
    const host = new Client({ name: "restart-test", version: "1" });
    const [local, remote] = InMemoryTransport.createLinkedPair();
    try {
      await Promise.all([reader.server.connect(remote), host.connect(local)]);
      const call = (name: string, args = {}) =>
        host.callTool({ name, arguments: args });
      await vi.waitFor(async () =>
        expect(
          (await call("list_conversations")).structuredContent,
        ).toMatchObject({
          conversations: [{ ready: true, can_send: false }],
        }),
      );
      const send = (request_id: string) =>
        call("send_messages", {
          channel_id: grant.channel,
          messages: [{ request_id, body: "hello" }],
        });
      // A server advertising remembered consent does not mean this read
      // grant has ever requested posting. Reads must not probe that policy.
      expect(posting).not.toHaveBeenCalled();
      const first = send("first");
      const read = await call("read_messages", { channel_id: grant.channel });
      expect(read.isError).not.toBe(true);
      expect((await send("second")).isError).toBe(true);
      expect(delivered).not.toHaveBeenCalled();
      release();
      if (decision !== "approved") {
        expect((await first).isError).toBe(true);
        if (decision === "lost") {
          const refused = await call("posting_permission", {
            action: "request",
          });
          expect(refused.isError).toBe(true);
          expect(refused.content).toMatchObject([
            { text: expect.stringContaining("Do not request approval again") },
          ]);
          expect(posting.mock.calls.map((c) => c[2])).toEqual(["resume"]);
          const status = await call("posting_permission", { action: "status" });
          expect(status.structuredContent).toMatchObject({
            status: "approved",
          });
          expect(
            (await call("list_conversations")).structuredContent,
          ).toMatchObject({
            conversations: [{ ready: true, can_send: true }],
          });
          expect(posting.mock.calls.map((c) => c[2])).toEqual([
            "resume",
            "status",
          ]);
        } else expect(posting.mock.calls.map((c) => c[2])).toEqual(["resume"]);
        expect(delivered).not.toHaveBeenCalled();
        expect(source.calls.some((c) => c.path.startsWith("/ingest/"))).toBe(
          false,
        );
        return;
      }
      expect((await first).structuredContent).toMatchObject({
        receipts: [{ status: "accepted" }],
      });
      expect(posting.mock.calls.map((c) => c[2])).toEqual(["resume"]);
      expect(delivered).toHaveBeenCalledOnce();
    } finally {
      release();
      lifetime.abort();
      await reader.closed;
      await host.close();
      source.close();
    }
  },
);

it.each(["channel", "direct"])(
  "requires owner approval and binds every %s row to the persona while keeping one reader",
  async (kind) => {
    const scope = kind === "direct" ? { audience: "owner_dm" as const } : {};
    const delivered = vi.fn();
    const source = typedServerFixture([], true, [grant.channel], {
      workspaceId: grant.catalog,
      ingestTokenLength: 128,
      onMessages: delivered,
    });
    const now = Date.now();
    let decision = "pending";
    const posting = vi.fn(async (session: string, request: string) => ({
      request,
      session,
      status: decision,
      revision: decision === "pending" ? 1 : decision === "approved" ? 2 : 3,
      expires: now + 900000,
      decisionDeadline: now + 300000,
    }));
    const producer = fixtureAuthority(grant);
    const auth = { ...ops(), posting, producer };
    const lifetime = new AbortController();
    const reader = openDelegatedReader(
      { ...grant, ...scope },
      { ...receipt(), ...scope },
      auth,
      deployment,
      fixtureConnection(source.fetch),
      lifetime.signal,
    );
    const host = new Client({ name: "post-test", version: "1" });
    const [local, remote] = InMemoryTransport.createLinkedPair();
    try {
      await Promise.all([reader.server.connect(remote), host.connect(local)]);
      const call = (name: string, args = {}) =>
        host.callTool({ name, arguments: args });
      const send = (channel = grant.channel, extra = {}) =>
        call("send_messages", {
          channel_id: channel,
          messages: [
            { request_id: "write-1", body: "hello", ...extra },
            { request_id: "write-2", body: "world" },
          ],
        });
      await vi.waitFor(async () =>
        expect(
          (await call("list_conversations")).structuredContent,
        ).toMatchObject({
          conversations: [{ kind, ready: true, can_send: false }],
        }),
      );
      expect(posting).not.toHaveBeenCalled();
      expect((await send()).isError).toBe(true);
      const ask = await call("posting_permission", { action: "request" });
      expect(ask.structuredContent).toMatchObject({ status: "pending" });
      expect((await send()).isError).toBe(true);
      expect(source.calls.some((c) => c.path.startsWith("/ingest/"))).toBe(
        false,
      );
      decision = "approved";
      const receipt = await call("posting_permission", { action: "status" });
      expect(receipt.structuredContent).toMatchObject({ status: "approved" });
      expect(receipt.structuredContent).not.toHaveProperty("token");
      expect((await send(id(33))).isError).toBe(true);
      expect(
        (await send(grant.channel, { actor_id: grant.owner })).isError,
      ).toBe(true);
      expect((await send()).structuredContent).toMatchObject({
        receipts: [{ status: "accepted" }, { status: "accepted" }],
      });
      expect(delivered).toHaveBeenCalledOnce();
      const row = {
        actor_id: grant.persona,
        source_actor_id: grant.persona,
        channel_id: grant.channel,
        workspace_id: grant.catalog,
      };
      expect(delivered.mock.calls[0][0]).toMatchObject([
        { ...row, body: "hello" },
        { ...row, body: "world" },
      ]);
      expect(posting).toHaveBeenCalledTimes(2);
      expect(source.calls.filter((c) => c.method === "POST")).toEqual([
        { method: "POST", path: "/h2/ingest" },
      ]);
      expect(
        producer.bind.mock.calls.filter(([, , op]) => op.op === "post"),
      ).toHaveLength(1);
      decision = "revoked";
      await call("posting_permission", { action: "status" });
      expect((await send()).isError).toBe(true);
      expect(delivered).toHaveBeenCalledOnce();
      expect(source.liveReaders(grant.channel)).toBe(1);
      expect(
        (await call("list_conversations")).structuredContent,
      ).toMatchObject({
        conversations: [{ ready: true, can_send: false }],
      });
    } finally {
      lifetime.abort();
      await reader.closed;
      await host.close();
      source.close();
    }
  },
);

it("expires one session while the same persona keeps its other live reader and receives later arrivals", async () => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const lifetime = new AbortController();
  const first = ops();

  const sibling = { ...grant, grant: id(55) };
  const secondSession = () => ({
    ...receipt(),
    ...sibling,
    session: id(56).replace("-4000-", "-5000-"),
  });
  const second = { ...ops(), producer: fixtureAuthority(sibling) };
  const a = openDelegatedReader(
    grant,
    {
      ...receipt(),

      sessionUntil: Date.now() + 60000,
    },
    first,
    deployment,
    fixtureConnection(source.fetch),
    lifetime.signal,
  );
  const b = openDelegatedReader(
    sibling,
    secondSession(),
    second,
    deployment,
    fixtureConnection(async (url, init) => {
      const headers = new Headers(init?.headers);
      expect(headers.has("authorization")).toBe(false);
      expect(headers.get("x-boilstream-session")).toBe(secondSession().session);
      return source.fetch(url, init);
    }),
    lifetime.signal,
  );
  const host = new Client({ name: "sibling", version: "1" });
  const [local, remote] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([b.server.connect(remote), host.connect(local)]);
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(2));
    for (let i = 0; i < 5; i++) {
      await vi.advanceTimersByTimeAsync(15000);
      source.heartbeat(grant.channel);
    }
    await a.closed;
    expect(first.release).toHaveBeenCalledOnce();
    expect(second.release).not.toHaveBeenCalled();
    expect(source.liveReaders(grant.channel)).toBe(1);
    source.push(
      eventDraft({
        event_type: "message.created",
        workspace_id: grant.catalog,
        channel_id: grant.channel,
        event_id: id(58),
        message_id: id(59),
        actor_id: id(60),
        occurred_at: BigInt(Date.now()) * 1000n,
        logical_clock: 1n,
        body_format: "plain",
        body: "after revocation",
      }),
    );
    await vi.waitFor(async () =>
      expect(
        (
          await host.callTool({
            name: "read_messages",
            arguments: { channel_id: grant.channel },
          })
        ).structuredContent,
      ).toMatchObject({ messages: [{ body: "after revocation" }] }),
    );
    expect(a.valid()).toBe(false);
    expect(b.valid()).toBe(true);
    expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(2);
  } finally {
    lifetime.abort();
    await Promise.all([a.closed, b.closed]);
    await host.close();
    source.close();
  }
  expect(second.release).toHaveBeenCalledOnce();
});

it("fences manual claims and suppresses duplicate acquisitions without stopping V3", async () => {
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const lifetime = new AbortController();
  const item = {
    claim: id(30),
    reference: id(31),
    persona: grant.persona,
    status: "ready",
    revision: 1,
    mine: false,
    expires: 0,
  };
  const held = {
    ...item,
    status: "held",
    mine: true,
    revision: 2,
    expires: Date.now() + 25000,
  };
  const claims = vi
    .fn<import("./claims").ClaimAuthority>()
    .mockResolvedValueOnce({ claims: [item], next: null })
    .mockResolvedValueOnce({ ...held, reference: id(32) })
    .mockResolvedValueOnce({ ...held, persona: id(32) })
    .mockResolvedValueOnce({ ...held, token: "never expose this" })
    .mockResolvedValueOnce(held)
    .mockResolvedValueOnce({
      ...held,
      status: "done",
      revision: 3,
      expires: 0,
    });
  const reader = openDelegatedReader(
    grant,
    receipt(),
    { ...ops(), claims },
    deployment,
    fixtureConnection(source.fetch),
    lifetime.signal,
  );
  const host = new Client({ name: "test", version: "1" });
  const [local, remote] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([reader.server.connect(remote), host.connect(local)]);
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(1));
    const call = (kind: string, revision: number) =>
      host.callTool({
        name: "assignment_claim",
        arguments: { kind, revision, claim: item.claim },
      });
    expect((await call("acquire", 1)).isError).toBe(true);
    expect(claims).not.toHaveBeenCalled();
    expect(
      (await host.callTool({ name: "list_assignments", arguments: {} }))
        .structuredContent,
    ).toEqual({ claims: [item], next: null, channel: grant.channel });
    expect((await call("acquire", 1)).isError).toBe(true);
    expect((await call("acquire", 1)).isError).toBe(true);
    const unsafe = await call("acquire", 1);
    expect(unsafe.isError).toBe(true);
    expect(JSON.stringify(unsafe)).not.toContain("never expose");
    const pair = await Promise.all([call("acquire", 1), call("acquire", 1)]);
    expect(pair.filter((r) => r.isError)).toHaveLength(1);
    expect(pair.find((r) => !r.isError)?.structuredContent).toEqual({
      ...held,
      channel: grant.channel,
    });
    expect((await call("acquire", 1)).isError).toBe(true);
    expect((await call("complete", 2)).structuredContent).toMatchObject({
      status: "done",
    });
    expect(claims).toHaveBeenCalledTimes(6);
    for (const [session] of claims.mock.calls) expect(session).toBe(sessionId);
    expect(source.liveReaders(grant.channel)).toBe(1);
    expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(1);
  } finally {
    lifetime.abort();
    await host.close();
    source.close();
  }
});

it("delivers and deduplicates V3 while a recovered assignment waits for its claim", async () => {
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const lifetime = new AbortController();
  const queue = Array.from({ length: 65 }, (_, i) => ({
    claim: id(1000 + i),
    reference: id(2000 + i),
    persona: grant.persona,
    status: "ready",
    mine: false,
    revision: 1,
    expires: 0,
  }));
  const last = queue[64];
  let resume!: (v: unknown) => void;
  const outstanding = new Promise<unknown>((resolve) => {
    resume = resolve;
  });
  const claims = vi
    .fn<import("./claims").ClaimAuthority>()
    .mockResolvedValueOnce({
      claims: queue.slice(0, 64),
      next: queue[63].claim,
    })
    .mockResolvedValueOnce({ claims: [last], next: null })
    .mockReturnValueOnce(outstanding);
  const auth = { ...ops(), claims };
  const reader = openDelegatedReader(
    grant,
    receipt(),
    auth,
    deployment,
    fixtureConnection(source.fetch),
    lifetime.signal,
  );
  const host = new Client({ name: "load", version: "1" });
  const [local, remote] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([reader.server.connect(remote), host.connect(local)]);
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(1));
    const call = async (name: string, args: Record<string, unknown> = {}) => {
      const response = await host.callTool({ name, arguments: args });
      expect(response.isError).not.toBe(true);
      return response.structuredContent as Record<string, unknown>;
    };
    const { next } = await call("list_assignments");
    expect(next).toBe(queue[63].claim);
    expect((await call("list_assignments", { after: next })).claims).toEqual([
      last,
    ]);
    expect(claims.mock.calls[1][1]).toEqual({ kind: "list", after: next });
    const pending = call("assignment_claim", {
      claim: last.claim,
      kind: "acquire",
      revision: 1,
    });
    await vi.waitFor(() => expect(claims).toHaveBeenCalledTimes(3));
    const page = (after?: unknown) =>
      call("read_messages", { channel_id: grant.channel, after, limit: 25 });
    let { cursor } = await page();
    const seen: string[] = [];
    for (let i = 0; i < 32; i++) {
      const event = eventDraft({
        event_type: "message.created",
        workspace_id: grant.catalog,
        channel_id: grant.channel,
        event_id: id(3000 + i),
        message_id: id(4000 + i),
        actor_id: id(9),
        occurred_at: 1796630000000000n + BigInt(i),
        logical_clock: 1n,
        body_format: "plain",
        body: "Concurrent " + i,
      });
      source.push(event);
      source.push(event);
    }
    await vi.waitFor(async () => {
      const result = await page(cursor);
      cursor = result.cursor;
      for (const row of result.messages as { event_id: string }[])
        seen.push(row.event_id);
      expect(seen).toHaveLength(32);
    });
    expect(new Set(seen)).toEqual(
      new Set(Array.from({ length: 32 }, (_, i) => id(3000 + i))),
    );
    expect((await page(cursor)).messages).toEqual([]);
    expect(source.calls.filter((c) => c.path === "/stream/v3")).toHaveLength(1);
    resume({
      ...last,
      status: "held",
      mine: true,
      revision: 2,
      expires: Date.now() + 25000,
    });
    expect(await pending).toMatchObject({
      claim: last.claim,
      status: "held",
      mine: true,
    });
  } finally {
    resume(null);
    lifetime.abort();
    await host.close();
    source.close();
  }
});

it("keeps month-long retained sessions alive without a timer overflow or idle renewal", async () => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  const timeout = vi.spyOn(globalThis, "setTimeout");
  const source = typedServerFixture([], true, [grant.channel], {
    workspaceId: grant.catalog,
  });
  const life = new AbortController();
  const expires = Date.now() + 30 * 86400000;
  const long = { ...grant, expires };
  const issue = () => ({
    ...receipt(),
    ...long,
    session: id(17).replace("-4000-", "-5000-"),
    sessionUntil: expires,
  });
  const auth = { ...ops(), producer: fixtureAuthority(long) };
  const reader = openDelegatedReader(
    long,
    issue(),
    auth,
    deployment,
    fixtureConnection(source.fetch),
    life.signal,
  );
  try {
    await vi.waitFor(() => expect(source.liveReaders(grant.channel)).toBe(1));
    expect(timeout.mock.calls.some(([, delay]) => delay === 2147483647)).toBe(
      true,
    );
    await vi.advanceTimersByTimeAsync(5000);
    expect(reader.valid()).toBe(true);
    expect(auth.producer.bind).toHaveBeenCalledOnce();
  } finally {
    life.abort();
    await reader.closed;
    source.close();
    timeout.mockRestore();
  }
});
