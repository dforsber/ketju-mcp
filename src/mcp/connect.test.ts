import {
  fixtureAuthority,
  fixtureConnection,
} from "../../scripts/fixtures/bound-reader";
// @vitest-environment node
import { SessionFailure } from "./session-cache";
import { expect, it, vi } from "vitest";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { typedServerFixture } from "../../scripts/fixtures/typed-server";
import { eventDraft } from "../chat/schema";
import { id } from "../directory/test-fixtures";
import { deviceConfig } from "./device-login";
import { openDelegatedReader } from "./delegated";
import { onDemandServer } from "./connect";

const channel = id(5),
  catalog = id(4),
  origin = "https://typed-fixture.test";
const config = deviceConfig.parse({
  access: "delegated",
  profile: "studio",
  handle: "aino",
  owner: id(1),
  persona: id(2),
  tenant: 4,
  channel,
  catalog,
  connect: "on-demand",
  harness: "codex",
  instructions: "Summarize in Finnish.",
});
const grant = {
  issuer: "https://accounts.example.test",
  owner: id(1),
  persona: id(2),
  handle: "aino",
  tenant: 4,
  channel,
  catalog,
  grant: id(3),
  topic: 1,
  revision: 4,
  access: "read",
  expires: Date.now() + 3600000,
} as const;

it("rejects a missing room ID before attempting to attach", async () => {
  const attach = vi.fn();
  const entry = onDemandServer(
    { ...config, channel: "00000000-0000-0000-0000-000000000000" },
    new AbortController(),
    attach,
  );
  const host = new Client({ name: "synthetic-cli", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([entry.server.connect(a), host.connect(b)]);
    for (const name of ["connection_status", "connect_agent"]) {
      const result = await host.callTool({ name, arguments: {} });
      expect(result.structuredContent).toMatchObject({
        state: "unavailable",
        action: expect.stringContaining("channel assignment"),
      });
    }
    expect(attach).not.toHaveBeenCalled();
  } finally {
    await host.close();
    await entry.close();
  }
});

it("pins the operator's principal and rejects an unbound target or wider scope", () => {
  for (const patch of [
    { owner: undefined },
    { persona: undefined },
    { owner: id(2) },
    { access: "write" },
    { host: "localhost" },
  ])
    expect(deviceConfig.safeParse({ ...config, ...patch }).success).toBe(false);
});

it("keeps the original MCP host, one H2 reader and cursor across approval, waits and multiple arrivals", async () => {
  const source = typedServerFixture([], true, [channel], {
    workspaceId: catalog,
  });
  const life = new AbortController();
  let approve!: () => void;
  const approval = new Promise<void>((done) => {
    approve = done;
  });
  const release = vi.fn(async () => {});
  const attach = vi.fn(
    async (
      server: Parameters<typeof openDelegatedReader>[6],
      pending: () => void,
    ) => {
      pending();
      await approval;
      return openDelegatedReader(
        grant,
        {
          ...grant,
          session: id(6).replace("-4000-", "-5000-"),
          sessionUntil: grant.expires,
        },
        { producer: fixtureAuthority(grant), release },
        { endpoint: origin, allowedOrigins: [origin] },
        fixtureConnection(source.fetch),
        life.signal,
        server,
      );
    },
  );
  const entry = onDemandServer(config, life, attach);
  const host = new Client({ name: "synthetic-cli", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = async (name: string, args: Record<string, unknown> = {}) =>
    host.callTool({ name, arguments: args });
  try {
    await Promise.all([entry.server.connect(a), host.connect(b)]);
    expect(host.getInstructions()).toContain(config.instructions);
    expect(attach).not.toHaveBeenCalled();
    expect((await host.listTools()).tools.map((t) => t.name)).toEqual([
      "connect_agent",
      "connection_status",
      "list_artifacts","read_artifact","publish_artifact","update_artifact","restore_artifact","archive_artifact","set_artifact_pin",
      "list_conversations",
      "read_app_layout","suggest_app_view",
      "read_messages",
      "get_send_receipts",
      "create_channel_theme",
      "upload_owner_image",
      "send_owner_dm",
    ]);
    const removed = await call("agent_overlay", { cue: "open" });
    expect(removed.isError).toBe(true);
    expect(removed.content).toEqual([
      { type: "text", text: expect.stringContaining("not found") },
    ]);
    const design = await call("create_channel_theme", {
      motif: "arcade",
      color: "#4466aa",
      overlay: "dots",
    });
    expect(design.structuredContent).toMatchObject({
      recipe: { motif: "arcade", opacity: 20 },
    });
    expect(Array.isArray(design.content) && design.content[1]).toMatchObject({
      type: "resource",
      resource: { mimeType: "image/svg+xml" },
    });
    expect(
      (
        await call("create_channel_theme", {
          motif: "arcade",
          color: "url(https://example.test)",
          overlay: "dots",
        })
      ).isError,
    ).toBe(true);
    expect((await call("list_conversations")).isError).toBe(true);
    expect((await call("read_messages", { channel_id: channel })).isError).toBe(
      true,
    );
    expect(attach).not.toHaveBeenCalled();
    expect((await call("connect_agent", { channel: id(19) })).isError).toBe(
      true,
    );
    expect(attach).not.toHaveBeenCalled();
    await Promise.all([call("connect_agent"), call("connect_agent")]);
    expect(attach).toHaveBeenCalledOnce();
    const pending = await call("connection_status");
    expect(pending.structuredContent).toMatchObject({
      state: "approval_required",
    });
    expect(JSON.stringify(pending)).not.toMatch(
      /token|fingerprint|user_code|device_code|Summarize/,
    );
    expect((await call("read_messages", { channel_id: channel })).isError).toBe(
      true,
    );
    expect(source.calls.length).toBe(0);
    approve();
    await vi.waitFor(async () =>
      expect((await call("connection_status")).structuredContent).toMatchObject(
        { state: "attached" },
      ),
    );
    await vi.waitFor(async () =>
      expect(
        (await call("list_conversations")).structuredContent,
      ).toMatchObject({
        conversations: [{ id: channel, can_send: false, ready: true }],
      }),
    );
    expect((await host.listTools()).tools.map((t) => t.name)).not.toContain(
      "send_messages",
    );
    const read = async (after?: string, wait_ms = 0) =>
      (await call("read_messages", { channel_id: channel, after, wait_ms }))
        .structuredContent as { cursor: string; messages: { body: string }[] };
    let { cursor } = await read();
    for (const n of [10, 11]) {
      expect((await read(cursor, 10)).messages).toEqual([]);
      const page = read(cursor, 1500);
      source.push(
        eventDraft({
          event_type: "message.created",
          workspace_id: catalog,
          channel_id: channel,
          event_id: id(n + 10),
          message_id: id(n),
          actor_id: id(7),
          occurred_at: BigInt(Date.now()) * 1000n,
          logical_clock: 1n,
          body_format: "plain",
          body: "Turn " + n,
        }),
      );
      const visible = await page;
      expect(visible.messages.map((row) => row.body)).toEqual(["Turn " + n]);
      cursor = visible.cursor;
      await call("connect_agent");
      expect(attach).toHaveBeenCalledOnce();
      expect(source.liveReaders(channel)).toBe(1);
    }
    expect(source.calls.every((c) => c.method === "GET")).toBe(true);
  } finally {
    approve();
    await host.close();
    await entry.close();
    source.close();
  }
  expect(release).toHaveBeenCalledOnce();
});

it("keeps denied requests closed without implicit retries or error details", async () => {
  const life = new AbortController(),
    attach = vi.fn(async () => {
      throw Error("private diagnostic");
    });
  const entry = onDemandServer(config, life, attach);
  const host = new Client({ name: "synthetic-cli", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([entry.server.connect(a), host.connect(b)]);
    const initialTools = (await host.listTools()).tools;
    await host.callTool({ name: "connect_agent", arguments: {} });
    const result = await host.callTool({
      name: "connection_status",
      arguments: {},
    });
    expect(result.structuredContent).toMatchObject({ state: "unavailable" });
    expect(JSON.stringify(result)).not.toContain("private diagnostic");
    expect(attach).toHaveBeenCalledOnce();
    expect((await host.listTools()).tools).toEqual(initialTools);
    expect(
      (await host.callTool({ name: "list_conversations", arguments: {} }))
        .isError,
    ).toBe(true);
    expect(attach).toHaveBeenCalledOnce();
  } finally {
    await host.close();
    await entry.close();
  }
});

it.each([true, false])(
  "publishes manual assignment schemas once, while binding only approved sessions (support %s)",
  async (supported) => {
    const source = typedServerFixture([], true, [channel], {
      workspaceId: catalog,
    });
    const life = new AbortController();
    const claims = vi.fn(async () => ({ claims: [], next: null }));
    const attach = vi.fn(
      async (server: Parameters<typeof openDelegatedReader>[6]) =>
        openDelegatedReader(
          grant,
          {
            ...grant,
            session: id(6).replace("-4000-", "-5000-"),
            sessionUntil: grant.expires,
          },
          {
            producer: fixtureAuthority(grant),
            release: vi.fn(),
            ...(supported && { claims }),
          },
          { endpoint: origin, allowedOrigins: [origin] },
          fixtureConnection(source.fetch),
          life.signal,
          server,
        ),
    );
    const entry = onDemandServer(
      { ...config, assignments: "manual" },
      life,
      attach,
    );
    const host = new Client({ name: "cached-host", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = (name: string, args: Record<string, unknown> = {}) =>
      host.callTool({ name, arguments: args });
    try {
      await Promise.all([entry.server.connect(a), host.connect(b)]);
      const initial = (await host.listTools()).tools;
      expect(initial.map((t) => t.name)).toEqual([
        "connect_agent",
        "connection_status",
        "list_artifacts","read_artifact","publish_artifact","update_artifact","restore_artifact","archive_artifact","set_artifact_pin",
        "list_conversations",
        "read_app_layout","suggest_app_view",
        "read_messages",
        "get_send_receipts",
        "create_channel_theme",
        "upload_owner_image",
        "send_owner_dm",
        "list_assignments",
        "assignment_claim",
      ]);
      expect((await call("list_assignments")).isError).toBe(true);
      expect(
        (
          await call("assignment_claim", {
            claim: id(9),
            kind: "acquire",
            revision: 1,
          })
        ).isError,
      ).toBe(true);
      expect(attach).not.toHaveBeenCalled();
      await call("connect_agent");
      await vi.waitFor(async () =>
        expect(
          (await call("connection_status")).structuredContent,
        ).toMatchObject({ state: "attached" }),
      );
      const result = await call("list_assignments");
      if (supported)
        expect(result.structuredContent).toEqual({
          channel,
          claims: [],
          next: null,
        });
      else expect(result.isError).toBe(true);
      expect(claims).toHaveBeenCalledTimes(supported ? 1 : 0);
      expect((await host.listTools()).tools).toEqual(initial);
      expect(attach).toHaveBeenCalledOnce();
    } finally {
      await host.close();
      await entry.close();
      source.close();
    }
  },
);

it.each([true, false])(
  "keeps configured posting tools idle through login until separate permission (support %s)",
  async (supported) => {
    const source = typedServerFixture([], true, [channel], {
      workspaceId: catalog,
    });
    const life = new AbortController();
    const posting = vi.fn(async (session, request) => ({
      session,
      request,
      status: "pending",
      revision: 1,
      expires: Date.now() + 100000,
      decisionDeadline: Date.now() + 50000,
    }));
    const attach = vi.fn(
      async (server: Parameters<typeof openDelegatedReader>[6]) =>
        openDelegatedReader(
          grant,
          {
            ...grant,
            session: id(6).replace("-4000-", "-5000-"),
            sessionUntil: grant.expires,
          },
          {
            producer: fixtureAuthority(grant),
            release: vi.fn(),
            ...(supported && { posting }),
          },
          { endpoint: origin, allowedOrigins: [origin] },
          fixtureConnection(source.fetch),
          life.signal,
          server,
        ),
    );
    const entry = onDemandServer({ ...config, posting: "ask" }, life, attach);
    const host = new Client({ name: "cached-host", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const call = (name: string, args: Record<string, unknown> = {}) =>
      host.callTool({ name, arguments: args });
    const request = () => call("posting_permission", { action: "request" });
    const send = () =>
      call("send_messages", {
        channel_id: channel,
        messages: [{ request_id: "write-1", body: "hello" }],
      });
    try {
      await Promise.all([entry.server.connect(a), host.connect(b)]);
      expect((await host.listTools()).tools.map((t) => t.name)).toEqual([
        "connect_agent",
        "connection_status",
        "list_artifacts","read_artifact","publish_artifact","update_artifact","restore_artifact","archive_artifact","set_artifact_pin",
        "list_conversations",
        "read_app_layout","suggest_app_view",
        "read_messages",
        "get_send_receipts",
        "create_channel_theme",
        "upload_owner_image",
        "send_owner_dm",
        "posting_permission",
        "send_messages",
        "widget_catalog",
        "read_widget",
        "restore_widget",
        "pin_widget",
        "set_widget_pin",
        "act_on_widget",
      ]);
      expect((await request()).isError).toBe(true);
      expect((await send()).isError).toBe(true);
      expect(attach).not.toHaveBeenCalled();
      await call("connect_agent");
      await vi.waitFor(async () =>
        expect(
          (await call("list_conversations")).structuredContent,
        ).toMatchObject({ conversations: [{ ready: true, can_send: false }] }),
      );
      expect(posting).not.toHaveBeenCalled();
      expect((await send()).isError).toBe(true);
      const response = await request();
      if (supported)
        expect(response.structuredContent).toMatchObject({ status: "pending" });
      else expect(response.isError).toBe(true);
      expect(posting).toHaveBeenCalledTimes(supported ? 1 : 0);
      expect((await send()).isError).toBe(true);
      expect(attach).toHaveBeenCalledOnce();
      expect(source.calls.every((c) => c.method === "GET")).toBe(true);
    } finally {
      await host.close();
      await entry.close();
      source.close();
    }
  },
);

it("wakes once for direct prose in an approved stream and reads without granting authority", async () => {
  const source = typedServerFixture([], true, [channel], {
    workspaceId: catalog,
  });
  const life = new AbortController();
  const entry = onDemandServer(
    { ...config, harness: "claude", wake: "mentions" },
    life,
    async (server) =>
      openDelegatedReader(
        grant,
        {
          ...grant,
          session: id(6).replace("-4000-", "-5000-"),
          sessionUntil: grant.expires,
        },
        { producer: fixtureAuthority(grant), release: vi.fn(async () => {}) },
        { endpoint: origin, allowedOrigins: [origin] },
        fixtureConnection(source.fetch),
        life.signal,
        server,
      ),
  );
  const host = new Client({ name: "synthetic-cli", version: "1" }, {
    capabilities: { experimental: { "ai.ketju/channel-activity": {} } }
  });
  const [a, b] = InMemoryTransport.createLinkedPair();
  const call = (name: string, args = {}) =>
    host.callTool({ name, arguments: args });
  const notices: unknown[] = [];
  host.fallbackNotificationHandler = async (notice) => {
    if (notice.method === "notifications/claude/channel")
      notices.push(notice.params);
  };
  try {
    await Promise.all([entry.server.connect(a), host.connect(b)]);
    expect(host.getServerCapabilities()?.experimental).toHaveProperty(
      "claude/channel",
    );
    expect((await call("read_mentions")).isError).toBe(true);
    await call("connect_agent");
    await vi.waitFor(async () =>
      expect(
        (await call("list_conversations")).structuredContent,
      ).toMatchObject({ conversations: [{ ready: true }] }),
    );
    const send = (n: number, body: string, actor = 7, root?: number) =>
      source.push(
        eventDraft({
          event_type: "message.created",
          workspace_id: catalog,
          channel_id: channel,
          event_id: id(n + 50),
          message_id: id(n),
          actor_id: id(actor),
          ...(root && {thread_root_id: id(root), reply_to_id: id(root)}),
          occurred_at: BigInt(Date.now()) * 1000n,
          logical_clock: 1n,
          body_format: "plain",
          body,
        }),
      );
    const activity = call("next_channel_activity");
    const pending = call("wait_for_mention", { wait_ms: 2000 });
    // The local wait is already armed. Neither waiter needs a second H2 stream.
    await vi.waitFor(async () => expect((await call("next_channel_activity")).isError).toBe(true));
    send(10, "@aino2 @here @channel a@aino.fi `@aino`");
    send(11, "@aino self", 2);
    send(12, "Hei @Aino! private-text");
    expect((await pending).structuredContent).toEqual({ cursor: id(12) });
    const first = (await activity).structuredContent as {messages:{id:string,mentioned:boolean}[]};
    const messages = [...first.messages];
    if (messages.length === 1)
      messages.push(...((await call("next_channel_activity")).structuredContent as typeof first).messages);
    expect(messages.map(m => [m.id, m.mentioned])).toEqual([[id(10),false],[id(12),true]]);
    await vi.waitFor(() => expect(notices).toHaveLength(1));
    expect(JSON.stringify(notices)).not.toContain("private-text");
    expect((await call("read_mentions")).structuredContent).toMatchObject({
      messages: [
        { id: id(12), body: "Hei @Aino! private-text", sender_verified: false },
      ],
    });
    expect((await call("read_mentions")).structuredContent).toMatchObject({
      messages: [],
    });
    expect(
      (await call("wait_for_mention", { wait_ms: 1 })).structuredContent,
    ).toEqual({ cursor: null });
    const followup = call("wait_for_mention", { wait_ms: 2000 });
    send(15, "A new topic", 2);
    send(16, "Can you explain?", 7, 15);
    expect((await followup).structuredContent).toEqual({ cursor: id(16) });
    await vi.waitFor(() => expect(notices).toHaveLength(2), { timeout: 500 });
    expect((await call("read_mentions")).structuredContent).toMatchObject({
      messages: [{ id: id(16), thread_root: id(15) }],
    });
    send(17, "Unrelated thread", 7, 10);
    await vi.waitFor(async () => expect((await call("read_messages", {
      channel_id: channel, include_self: true, limit: 1,
    })).structuredContent).toMatchObject({ messages: [{id: id(17)}] }));
    expect((await call("read_mentions")).structuredContent).toMatchObject({messages: []});
    expect((await call("read_messages", {
      channel_id: channel, include_self: true, before_message: id(17), limit: 2,
    })).structuredContent).toMatchObject({messages: [{id: id(15)}, {id: id(16)}]});
    expect((await call("read_messages", {
      channel_id: channel, before_message: id(90),
    })).isError).toBe(true);
    const initialization = host.getInstructions();
    expect(initialization).toContain("list_conversations");
    expect(initialization).toContain("send_owner_dm");
    expect((await call("connection_status")).structuredContent).toMatchObject({
      state:"attached", permissions_tool:"list_conversations"
    });
    // The local harness may be busy when a burst arrives. Drain it on demand.
    for (let n = 100; n < 270; n++) send(n, "burst");
    await vi.waitFor(async () => expect((await call("read_messages", {
      channel_id: channel, limit: 1
    })).structuredContent).toMatchObject({ messages:[{id:id(269)}] }));
    const ids: string[] = [];
    while (!ids.includes(id(269))) {
      const feed = (await call("next_channel_activity")).structuredContent as {
        messages: {id:string}[], dropped:number
      };
      expect(feed.dropped).toBe(0);
      ids.push(...feed.messages.map(m => m.id));
    }
    expect(ids.slice(-170)).toEqual(Array.from({length:170}, (_,i) => id(i + 100)));
    send(300, "@aino first");
    send(301, "@aino second");
    await vi.waitFor(async () => expect((await call("read_messages", {
      channel_id: channel, limit: 1,
    })).structuredContent).toMatchObject({ messages: [{ id: id(301) }] }));
    expect(notices).toHaveLength(3);
    expect((await call("read_mentions")).structuredContent).toMatchObject({
      messages: [{ id: id(300) }, { id: id(301) }],
    });
    expect(source.liveReaders(channel)).toBe(1);
    expect((await host.listTools()).tools.map((t) => t.name)).not.toContain(
      "send_messages",
    );
  } finally {
    await host.close();
    await entry.close();
    source.close();
  }
});

it("ranks local profiles by role and pins the first explicit selection", async () => {
  const second = {
    ...config,
    role: "Finnish support",
    profile: "help",
    handle: "help",
    persona: id(9),
    instructions: "Speak Finnish.",
  };
  const attach = vi.fn().mockRejectedValue(Error());
  const entry = onDemandServer(
    config,
    new AbortController(),
    attach,
    [config, second],
    "studio",
  );
  const host = new Client({ name: "synthetic-cli", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  try {
    await Promise.all([entry.server.connect(a), host.connect(b)]);
    const call = (name: string, args: Record<string, string>) =>
      host.callTool({ name, arguments: args });
    const result = await call("list_agent_profiles", {
      role: "finnish support",
    });
    expect(result.structuredContent).toMatchObject({
      profiles: [
        { profile: "help", match: 3 },
        { profile: "studio", recent: true },
      ],
    });
    expect(JSON.stringify(result)).not.toContain("Speak Finnish.");
    expect((await call("connect_agent", { profile: "unknown" })).isError).toBe(
      true,
    );
    expect(attach).not.toHaveBeenCalled();
    await call("connect_agent", { profile: "help" });
    expect(attach.mock.calls[0][2]).toBe(second);
    expect((await call("connect_agent", { profile: "studio" })).isError).toBe(
      true,
    );
    expect(attach).toHaveBeenCalledTimes(1);
  } finally {
    await host.close();
    await entry.close();
  }
});

it.each(["slow_down", "unauthorized", "session_unavailable"] as const)(
  "reports %s without starting another attachment",
  async (reason) => {
    const attach = vi.fn(async () => {
      throw new SessionFailure(reason);
    });
    const entry = onDemandServer(config, new AbortController(), attach);
    const host = new Client({ name: "synthetic-cli", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    try {
      await Promise.all([entry.server.connect(a), host.connect(b)]);
      await host.callTool({ name: "connect_agent", arguments: {} });
      for (let i = 0; i < 2; i++) {
        expect(
          (await host.callTool({ name: "connection_status", arguments: {} }))
            .structuredContent,
        ).toMatchObject({ state: "unavailable", reason });
      }
      expect(attach).toHaveBeenCalledOnce();
    } finally {
      await host.close();
      await entry.close();
    }
  },
);
