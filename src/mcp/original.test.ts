// @vitest-environment node
import { expect, it, vi, afterEach } from "vitest";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { assignmentTools, prepareAssignmentTools } from "./claims";
import { recoverOriginal } from "./original";
import { id } from "../directory/test-fixtures";
import { deviceConfig } from "../account/machine-config";
import helsinki from "../account/helsinki.json";

const pipe = vi.hoisted(() => vi.fn());
vi.mock("node:child_process", () => ({ execFile: pipe }));
const grant = {
  issuer: helsinki.account,
  owner: id(1),
  persona: id(2),
  handle: "review",
  grant: id(3),
  tenant: 4,
  catalog: id(5),
  channel: id(6),
  topic: 12,
  revision: 1,
  access: "read",
  expires: Date.now() + 100000,
} as const;
const session = id(7);
const args = { claim: id(8), revision: 2 };
const held = () => ({
  ...args,
  reference: id(9),
  expires: Date.now() + 25000,
  originalUntil: Date.now() + 50000,
});
const proof = () => ({
  ...args,
  reference: id(9),
  session,
  persona: grant.persona,
  owner: grant.owner,
  grant: grant.grant,
  catalog: grant.catalog,
  channel: grant.channel,
  tenant: grant.tenant,
  expires: Date.now() + 3000,
  endpoint: "boilstream-0.app.boilstream.com:9495",
  ca: "trust",
  token: "private.synthetic.token",
});
const result = { reference: id(9), message: id(10), body: "Untrusted text" };
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
it("requires a manual profile and every independent scope before opening native Quack", async () => {
  expect(
    deviceConfig.safeParse({
      profile: "agent",
      handle: "review",
      access: "delegated",
      channel: grant.channel,
      catalog: grant.catalog,
      tenant: grant.tenant,
      originals: "on-request",
    }).success,
  ).toBe(false);
  const run = vi.fn(async () => result);
  const signal = new AbortController().signal;
  for (const change of [
    { session: id(90) },
    { claim: id(90) },
    { revision: 3 },
    { reference: id(90) },
    { persona: id(90) },
    { owner: id(90) },
    { grant: id(90) },
    { catalog: id(90) },
    { channel: id(90) },
    { tenant: 99 },
    { expires: Date.now() - 1 },
    { expires: Date.now() + 60000 },
    { endpoint: "boilstream-0.app.boilstream.com:9494" },
    { endpoint: "127.0.0.1:9495" },
    { sql: "SELECT 1" },
  ]) {
    await expect(
      recoverOriginal(
        grant,
        session,
        held(),
        async () => ({ ...proof(), ...change }),
        signal,
        run,
      ),
    ).rejects.toThrow();
  }
  expect(run).not.toHaveBeenCalled();
  expect(
    await recoverOriginal(
      grant,
      session,
      held(),
      async () => proof(),
      signal,
      run,
    ),
  ).toEqual(result);
});
it("discards output on expiry, cancellation and substituted events or unexpected fields", async () => {
  vi.useFakeTimers();
  for (const reason of ["abort", "expiry", "substitution", "secret"]) {
    const life = new AbortController();
    await expect(
      recoverOriginal(
        grant,
        session,
        held(),
        async () => proof(),
        life.signal,
        async () => {
          if (reason === "abort") life.abort();
          if (reason === "expiry") vi.advanceTimersByTime(3100);
          if (reason === "substitution")
            return { ...result, reference: id(90) };
          if (reason === "secret") return { ...result, token: "unexpected" };
          return result;
        },
      ),
    ).rejects.toThrow();
  }
});
it("keeps the original tool inert before a confirmed claim and after release, and hides private failures", async () => {
  const life = new AbortController();
  const server = new McpServer({ name: "test", version: "1" });
  const host = new Client({ name: "test", version: "1" });
  const [a, b] = InMemoryTransport.createLinkedPair();
  prepareAssignmentTools(server, true);
  vi.stubGlobal("__LOCAL_REFERENCE__", true);
  const original = vi
    .fn(async () => proof())
    .mockRejectedValueOnce(Error("private.synthetic.token"));
  let finishLater!: () => void;
  const late = new Promise<void>((resolve) => {
    finishLater = resolve;
  });
  pipe.mockImplementation((path, args, options, done) => {
    expect(path.endsWith("/agent-channels-reference")).toBe(true);
    expect(args).toEqual([]);
    expect(options.env).toEqual({});
    return {
      stdin: {
        on: () => {},
        end: (input: string) => {
          expect(JSON.parse(input).token).toBe("private.synthetic.token");
          const finish = () => done(null, JSON.stringify(result), "");
          if (pipe.mock.calls.length === 1) finish();
          else void late.then(finish);
        },
      },
    };
  });
  const ready = {
    ...held(),
    persona: grant.persona,
    status: "ready",
    mine: false,
    revision: 1,
    expires: 0,
  };
  const read = () =>
    host.callTool({ name: "read_assignment_original", arguments: args });
  const update = (kind: string, revision: number) =>
    host.callTool({
      name: "assignment_claim",
      arguments: { ...args, kind, revision },
    });
  try {
    await Promise.all([server.connect(a), host.connect(b)]);
    const before = (await host.listTools()).tools;
    expect((await read()).isError).toBe(true);
    assignmentTools(
      server,
      grant,
      session,
      async (_, action) =>
        action.kind === "list"
          ? { claims: [ready], next: null }
          : action.kind === "acquire"
            ? { ...ready, ...held(), mine: true, status: "held" }
            : { ...ready, revision: 3 },
      life.signal,
      () => grant.expires,
      original,
    );
    expect((await host.listTools()).tools).toEqual(before);
    await host.callTool({ name: "list_assignments", arguments: {} });
    expect((await read()).isError).toBe(true);
    expect((await update("acquire", 1)).isError).not.toBe(true);
    expect(original).not.toHaveBeenCalled();
    const failure = await read();
    expect(failure.isError).toBe(true);
    expect(JSON.stringify(failure)).not.toContain("private.synthetic.token");
    const ok = await read();
    expect(ok.structuredContent).toMatchObject({
      ...result,
      untrusted: true,
      ...args,
    });
    expect(JSON.stringify(ok)).not.toContain("private.synthetic.token");
    const pending = read();
    await vi.waitFor(() => expect(pipe).toHaveBeenCalledTimes(2));
    expect((await read()).isError).toBe(true);
    expect((await update("release", 2)).isError).not.toBe(true);
    finishLater();
    const stale = await pending;
    expect(stale.isError).toBe(true);
    expect(JSON.stringify(stale)).not.toContain(result.body);
    expect((await read()).isError).toBe(true);
    expect(original).toHaveBeenCalledTimes(3);
  } finally {
    life.abort();
    await host.close();
    await server.close();
  }
});

it.each(["list", "acquire"])(
  "rejects a late %s after observing a newer assignment revision",
  async (late) => {
    const life = new AbortController();
    const server = new McpServer({ name: "test", version: "1" });
    const host = new Client({ name: "test", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    const ready = {
      ...held(),
      persona: grant.persona,
      status: "ready",
      mine: false,
      revision: 1,
      expires: 0,
    };
    const acquired = { ...ready, ...held(), status: "held", mine: true };
    const released = { ...ready, revision: 3 };
    let entered!: () => void;
    let resume!: () => void;
    const waiting = new Promise<void>((done) => {
      entered = done;
    });
    const resumed = new Promise<void>((done) => {
      resume = done;
    });
    let block = false;
    const lookup = vi.fn(async () => {
      throw Error("not available");
    });
    assignmentTools(
      server,
      grant,
      session,
      async (_, action) => {
        const delay = block && action.kind === late;
        const response =
          action.kind === "list"
            ? { claims: [block && !delay ? released : ready], next: null }
            : acquired;
        if (delay) {
          entered();
          await resumed;
        }
        return response;
      },
      life.signal,
      () => grant.expires,
      lookup,
    );
    const list = () =>
      host.callTool({ name: "list_assignments", arguments: {} });
    const take = () =>
      host.callTool({
        name: "assignment_claim",
        arguments: { kind: "acquire", claim: ready.claim, revision: 1 },
      });
    try {
      await Promise.all([server.connect(a), host.connect(b)]);
      expect((await list()).isError).not.toBe(true);
      block = true;
      const delayed = late === "list" ? list() : take();
      await waiting;
      const newer = late === "list" ? await take() : await list();
      expect(newer.isError).not.toBe(true);
      resume();
      const stale = await delayed;
      expect(stale.isError).toBe(true);
      expect(stale.structuredContent).toBeUndefined();
      await host.callTool({
        name: "read_assignment_original",
        arguments: args,
      });
      expect(lookup).toHaveBeenCalledTimes(late === "list" ? 1 : 0);
    } finally {
      resume();
      life.abort();
      await host.close();
      await server.close();
    }
  },
);
