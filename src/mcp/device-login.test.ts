// @vitest-environment node
import { it, expect, vi } from "vitest";
import * as original from "./original";
import { createPublicKey, verify } from "node:crypto";
import { deviceLogin, deviceConfig, deviceVault } from "./device-login";
import helsinki from "../account/helsinki.json";
import { id } from "../directory/test-fixtures";
const exclusive = <T>(fn: () => Promise<T>) => fn();
const config = deviceConfig.parse({
  access: "delegated",
  profile: "build",
  handle: "reviewer",
  tenant: 7,
  catalog: id(1),
  channel: id(2),
});
const issuer = helsinki.account;
const metadata = {
  issuer,
  device_grants: "read-v1",
  device_session: "retained-v1",
  device_h2_live: "bound-v1",
  device_h2_ingest: "bound-v1",
  device_authorization_endpoint: issuer + "/auth/oauth/device",
  token_endpoint: issuer + "/auth/oauth/token",
};
it("requires server support for policy-based room assignments before requesting a code", async () => {
  const vault = {
    exclusive,
    getPassword: vi.fn(async () => null),
    setPassword: vi.fn(),
  };
  const show = vi.fn(),
    signal = new AbortController().signal;
  const transport = vi
    .fn<typeof fetch>()
    .mockResolvedValueOnce(Response.json(metadata))
    .mockResolvedValueOnce(Response.json({...metadata, device_room_policies: "assignment-v1"}))
    .mockResolvedValueOnce(
      Response.json({ error: "private diagnostic" }, { status: 400 }),
    );
  await expect(
    deviceLogin(
      { ...config, channel: id(2).replace("-4000-", "-8000-") },
      vault,
      signal,
      show,
      transport,
    ),
  ).rejects.toThrow(/server does not support/);
  expect(transport).toHaveBeenCalledTimes(1);
  expect(vault.getPassword).not.toHaveBeenCalled();
  await expect(
    deviceLogin({...config, channel: id(2).replace("-4000-", "-8000-")}, vault, signal, show, transport),
  ).rejects.toThrow(/before issuing a code.*workspace owner/);
  expect(transport).toHaveBeenCalledTimes(3);
  expect(show).not.toHaveBeenCalled();
  expect(vault.setPassword).not.toHaveBeenCalled();
});
it("checks capability before retrieving saved credentials or showing pairing", async () => {
  const vault = { exclusive, getPassword: vi.fn(), setPassword: vi.fn() },
    show = vi.fn();
  for (const profile of [
    { issuer },
    { ...metadata, token_endpoint: "https://another.test/token" },
  ]) {
    await expect(
      deviceLogin(config, vault, new AbortController().signal, show, async () =>
        Response.json(profile),
      ),
    ).rejects.toThrow();
  }
  expect(vault.getPassword).not.toHaveBeenCalled();
  expect(show).not.toHaveBeenCalled();
});
it.each([1, 30])(
  "binds the device exchange on restart for %i-day grants and sends only scoped session requests",
  async (days) => {
    let saved: string | null = null;
    let queue = Promise.resolve();
    const vault = {
      exclusive<T>(run: () => Promise<T>) {
        const task = queue.then(run);
        queue = task.then(
          () => {},
          () => {},
        );
        return task;
      },
      getPassword: async () => saved,
      setPassword: async (value: string) => {
        saved = value;
      },
    };
    const grant = {
      issuer,
      owner: id(3),
      persona: id(4),
      handle: "reviewer",
      tenant: config.tenant,
      catalog: config.catalog,
      channel: config.channel,
      topic: 1,
      access: "read",
      grant: id(5),
      revision: 3,
      expires: Date.now() + days * 86400000,
    };
    const lifetime = new AbortController(),
      display = vi.fn();
    const keys = new Set<string>(),
      ids = new Set<string>(),
      ops: string[] = [];
    let acquisition = "";
    let recovery: string | undefined;
    let failure: string | undefined;
    let life = lifetime;
    let polls = 0;
    const transport: typeof fetch = async (input, init) => {
      const path = new URL(String(input)).pathname;
      expect(init?.credentials).toBe("omit");
      expect(init?.redirect).toBe("error");
      const headers = new Headers(init?.headers);
      expect(headers.has("cookie")).toBe(false);
      if (path === "/.well-known/oauth-authorization-server")
        return Response.json({
          ...metadata,
          ...(days === 30 && { device_consent: "days-v1" }),
          device_lease_recovery: recovery,
          device_posting: "session-v1",
          device_claims: "reference-v1",
          device_refill: "original-v1",
        });
      if (path === "/auth/oauth/device") {
        expect((init?.body as URLSearchParams).get("scope")).toBe(
          "stream.read",
        );
        return Response.json({
          user_code: "ABCDEF12",
          verification_uri: issuer + "/chat/helsinki.html",
          device_code: "synthetic-private-code",
          expires_in: 120,
          interval: 1,
        });
      }
      const [head, payload, sig] = headers.get("dpop")!.split(".");
      const decode = (v: string) =>
        JSON.parse(Buffer.from(v, "base64url").toString());
      const { jwk } = decode(head),
        claims = decode(payload);
      expect(jwk.d).toBeUndefined();
      expect(
        verify(
          "sha256",
          Buffer.from(head + "." + payload),
          {
            key: createPublicKey({ format: "jwk", key: jwk }),
            dsaEncoding: "ieee-p1363",
          },
          Buffer.from(sig, "base64url"),
        ),
      ).toBe(true);
      keys.add(jwk.x);
      expect(claims.htu).toBe(issuer + path);
      expect(claims.htm).toBe("POST");
      expect(ids.has(claims.jti)).toBe(false);
      ids.add(claims.jti);
      if (path === "/auth/oauth/token") {
        const form = init?.body as URLSearchParams;
        if (polls++ === 0)
          return Response.json(
            { error: "authorization_pending" },
            { status: 400 },
          );
        if (polls === 2)
          expect(form.get("device_code")).toBe("synthetic-private-code");
        else expect(form.get("grant_type")).toBe("refresh_token");
        return Response.json({
          access_token: "test-access",
          token_type: "DPoP",
          scope: "stream.read",
          expires_in: 240,
          refresh_token: "x".repeat(48),
          grant,
        });
      }
      expect(path).toBe("/auth/oauth/read-session");
      expect(headers.get("authorization")).toBe("DPoP test-access");
      expect(claims.ath).toBeTruthy();
      const body = JSON.parse(String(init?.body));
      ops.push(body.op);
      if (body.op === "attach") {
        acquisition = body.acquisition;
        if (failure === "denied") return new Response(null, { status: 403 });
        if (failure === "server") return new Response(null, { status: 503 });
        if (failure === "cancel") life.abort();
        if (failure === "truncated") return new Response("{");
        if (failure === "timeout")
          throw new DOMException("timeout", "TimeoutError");
        if (failure) throw new TypeError("disconnected");
      }
      if (body.op === "recover") {
        expect(body).toEqual({ op: "recover", acquisition });
        if (failure === "twice") throw new TypeError("disconnected");
        return Response.json({ recovered: true });
      }
      if (body.op === "reference")
        expect(body).toEqual({
          op: "reference",
          session: id(9),
          acquisition,
          claim: id(12),
          revision: 2,
        });
      if (body.op === "claims")
        expect(body).toEqual({
          op: "claims",
          session: id(9),
          acquisition,
          action: { kind: "list" },
        });
      if (body.op === "posting")
        expect(body).toEqual({
          op: "posting",
          session: id(9),
          request: id(10),
          acquisition,
          action: "request",
        });
      return Response.json({ ok: true });
    };
    const first = await deviceLogin(
      config,
      vault,
      lifetime.signal,
      display,
      transport,
    );
    if (days === 30) {
      await expect(
        deviceLogin(config, vault, lifetime.signal, undefined, async () =>
          Response.json(metadata),
        ),
      ).rejects.toThrow();
    }
    expect(first.grant).toEqual(grant);
    expect(display).toHaveBeenCalledOnce();
    expect(JSON.stringify(display.mock.calls)).not.toContain(
      "synthetic-private-code",
    );
    expect(saved).not.toContain("test-access");
    expect(first.posting).toBeUndefined();
    expect(first.claims).toBeUndefined();
    expect(first.original).toBeUndefined();
    const next = await deviceLogin(
      {
        ...config,
        posting: "ask",
        assignments: "manual",
        originals: "on-request",
      },
      vault,
      lifetime.signal,
      display,
      transport,
      true,
    );
    expect(display).toHaveBeenCalledOnce();
    await next.acquire();
    expect(acquisition).toMatch(/^[a-f0-9-]{36}$/);
    await next.posting!(id(9), id(10), "request", lifetime.signal);
    expect(saved).not.toContain(acquisition);
    // Two independent management operations can need an access credential
    // together. The second caller must reuse the first caller's rotation.
    const real = Date.now();
    const clock = vi.spyOn(Date, "now").mockReturnValue(real + 238000);
    try {
      await Promise.all([
        next.claims!(id(9), { kind: "list" }, lifetime.signal),
        next.posting!(id(9), id(10), "request", lifetime.signal),
      ]);
    } finally {
      clock.mockRestore();
    }
    await next.claims!(id(9), { kind: "list" }, lifetime.signal);
    await next.original!(id(9), id(12), 2, lifetime.signal);
    await next.release(id(9), lifetime.signal);
    expect(ops.slice(0, 2)).toEqual(["attach", "posting"]);
    expect(ops.slice(2, 4).sort()).toEqual(["claims", "posting"]);
    expect(ops.slice(4)).toEqual(["claims", "reference", "close"]);
    await next.posting!(id(9), id(10), "request", lifetime.signal);
    expect(keys.size).toBe(1);
    expect(polls).toBe(4);
    await expect(
      deviceLogin(
        { ...config, channel: id(11) },
        vault,
        lifetime.signal,
        undefined,
        transport,
      ),
    ).rejects.toThrow();
    expect(polls).toBe(4);
    const acquisitions = new Set([acquisition]);
    for (const mode of [
      "unsupported",
      "disconnect",
      "timeout",
      "truncated",
      "twice",
      "denied",
      "server",
      "cancel",
    ]) {
      life = new AbortController();
      recovery = mode === "unsupported" ? undefined : "same-access-v1";
      failure = mode;
      const profile = await deviceLogin(
        config,
        vault,
        life.signal,
        undefined,
        transport,
      );
      ops.length = 0;
      const before = polls;
      if (["disconnect", "timeout", "truncated"].includes(mode))
        await expect(profile.acquire()).resolves.toEqual({ recovered: true });
      else await expect(profile.acquire()).rejects.toThrow();
      expect(polls).toBe(before);
      expect(ops).toEqual(
        ["unsupported", "denied", "server", "cancel"].includes(mode)
          ? ["attach"]
          : ["attach", "recover"],
      );
      expect(acquisitions.has(acquisition)).toBe(false);
      acquisitions.add(acquisition);
      expect(saved).not.toContain(acquisition);
    }
  },
  10000,
);

it("serializes concurrent profile operations, including after failed rotation", async () => {
  const { mkdtemp, rm } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const home = await mkdtemp(join(tmpdir(), "agent-channel-test-"));
  const first = deviceVault("reviewer", home),
    second = deviceVault("reviewer", home);
  const order: string[] = [];
  try {
    await first
      .exclusive(async () => {
        throw new Error("declined");
      })
      .catch(() => {});
    await Promise.all(
      [first, second].map((v, i) =>
        v.exclusive(async () => {
          order.push("start" + i);
          await new Promise((resolve) => setTimeout(resolve, 35));
          order.push("end" + i);
        }),
      ),
    );
    expect(order[1]).toBe(order[0].replace("start", "end"));
    expect(order[3]).toBe(order[2].replace("start", "end"));
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});
it.each([
  "access_denied",
  "wide",
  "bearer",
  "rebound",
  "owner",
  "persona",
  "expired",
])("does not save credentials on %s", async (mode) => {
  const vault = {
    exclusive,
    getPassword: async () => null,
    setPassword: vi.fn(),
  };
  let polls = 0;
  const display = vi.fn();
  const mock: typeof fetch = async (input, init) => {
    const path = new URL(String(input)).pathname;
    if (path === "/.well-known/oauth-authorization-server")
      return Response.json(metadata);
    const form = init?.body as URLSearchParams;
    expect(form.get("client_id")).toBe("agent-channels-mcp");
    if (path === "/auth/oauth/device")
      return Response.json({
        user_code: "ABCDEF12",
        verification_uri: issuer + "/chat/helsinki.html",
        device_code: "synthetic-private-code",
        expires_in: 30,
        interval: 1,
      });
    polls++;
    if (mode === "access_denied")
      return Response.json({ error: mode }, { status: 400 });
    return Response.json({
      access_token: "test-access",
      token_type: mode === "bearer" ? "Bearer" : "DPoP",
      scope: mode === "wide" ? "stream.read stream.write" : "stream.read",
      expires_in: 240,
      refresh_token: "x".repeat(48),
      grant: {
        issuer,
        owner: id(3),
        persona: id(4),
        handle: "reviewer",
        tenant: config.tenant,
        catalog: config.catalog,
        channel: mode === "rebound" ? id(8) : config.channel,
        topic: 1,
        access: "read",
        grant: id(5),
        revision: 4,
        expires: Date.now() + (mode === "expired" ? -5000 : 60000),
      },
    });
  };
  await expect(
    deviceLogin(
      {
        ...config,
        owner: mode === "owner" ? id(6) : id(3),
        persona: mode === "persona" ? id(7) : id(4),
      },
      vault,
      new AbortController().signal,
      display,
      mock,
      true,
    ),
  ).rejects.toThrow();
  expect(polls).toBe(1);
  expect(vault.setPassword).not.toHaveBeenCalled();
});

it("starts ten scoped agents from one saved computer without re-pairing or replacing its credentials", async () => {
  const keys = await crypto.subtle.generateKey(
    { name: "ECDSA", namedCurve: "P-256" },
    true,
    ["sign", "verify"],
  );
  const parent = {
    issuer,
    owner: id(3),
    persona: id(4),
    handle: config.handle,
    grant: id(5),
    tenant: config.tenant,
    catalog: config.catalog,
    channel: config.channel,
    topic: 1,
    revision: 4,
    access: "read",
    expires: Date.now() + 3600000,
  };
  const secret = "X".repeat(64);
  const saved = JSON.stringify({
    grant: parent,
    refresh: secret,
    key: JSON.stringify(await crypto.subtle.exportKey("jwk", keys.privateKey)),
  });
  const vault = {
    exclusive,
    getPassword: vi.fn(async (): Promise<string | null> => saved),
    setPassword: vi.fn(),
  };
  const targets = Array.from({ length: 10 }, (_, i) => ({
    ...parent,
    persona: id(100 + i),
    grant: id(200 + i),
    handle: "agent" + i,
  }));
  const display = vi.fn();
  const used = new Set<string>();
  const transport: typeof fetch = async (input, init) => {
    const path = new URL(String(input)).pathname;
    if (path === "/.well-known/oauth-authorization-server")
      return Response.json({
        ...metadata,
        device_computers: "scoped-v1",
        device_session: "retained-v1",
        device_h2_live: "bound-v1",
      });
    expect(path).toBe("/auth/oauth/token");
    const params = init?.body as URLSearchParams;
    expect(params.get("grant_type")).toBe("refresh_token");
    expect(params.get("refresh_token")).toBe(secret);
    const requested = params.get("assignment")!;
    expect(new Headers(init?.headers).get("dpop")).toBeTruthy();
    used.add(requested);
    return Response.json({
      access_token: "access",
      token_type: "DPoP",
      scope: "stream.read",
      expires_in: 240,
      grant: targets.find((t) => t.grant === requested),
    });
  };
  const configs = targets.map((t, i) =>
    deviceConfig.parse({
      ...config,
      profile: "local" + i,
      connect: "on-demand",
      owner: t.owner,
      persona: t.persona,
      handle: t.handle,
      computer: {
        profile: config.profile,
        pairing: parent.grant,
        grant: t.grant,
      },
    }),
  );
  const login = (cfg: typeof config) =>
    deviceLogin(
      cfg,
      vault,
      new AbortController().signal,
      display,
      transport,
      true,
    );
  const agents = await Promise.all(configs.map(login));
  expect(agents.map((a) => a.grant)).toEqual(targets);
  expect(used.size).toBe(10);
  const first = configs[0];
  // One-scan enrollment has no parent conversation. It can only prove
  // possession when requesting the specifically assigned child grant.
  const paired = {
    scope: "machine.pair", issuer, owner: parent.owner, tenant: parent.tenant,
    catalog: parent.catalog, grant: parent.grant, expires: parent.expires,
  };
  const root = { grant: paired, refresh: secret, key: JSON.parse(saved).key };
  vault.getPassword.mockResolvedValueOnce(JSON.stringify(root));
  expect((await login(first)).grant).toEqual(targets[0]);
  for (const diff of [{ owner: id(93) }, { tenant: 11 }, { catalog: id(94) }, { expires: 1 }]) {
    vault.getPassword.mockResolvedValueOnce(JSON.stringify({ ...root, grant: { ...paired, ...diff } }));
    await expect(login(first)).rejects.toThrow();
  }
  vault.getPassword.mockResolvedValueOnce(JSON.stringify(root));
  await expect(login({ ...first, computer: undefined })).rejects.toThrow();
  vault.getPassword.mockResolvedValueOnce(JSON.stringify(root));
  await expect(login({
    ...first, computer: { ...first.computer!, grant: paired.grant },
  })).rejects.toThrow();
  expect(used.has(paired.grant)).toBe(false);
  await expect(
    login({ ...first, computer: configs[1].computer }),
  ).rejects.toThrow();
  await expect(
    login({ ...first, computer: { ...first.computer!, pairing: id(99) } }),
  ).rejects.toThrow();
  vault.getPassword.mockResolvedValueOnce(null);
  await expect(login(first)).rejects.toThrow();
  expect(display).not.toHaveBeenCalled();
  expect(vault.setPassword).not.toHaveBeenCalled();
});

it("reuses only the machine proof across retained sessions and fails closed after offline withdrawal", async () => {
  const { sessionPosting } = await import("./posting");
  const { channelPage } = await import("./channel-history");
  const keys = await crypto.subtle.generateKey(
    { name: "ECDSA", namedCurve: "P-256" },
    true,
    ["sign", "verify"],
  );
  const profile = deviceConfig.parse({
    ...config,
    owner: id(3),
    persona: id(4),
    posting: "ask",
    history: "on-request",
    connect: "on-demand",
  });
  const grant = {
    issuer,
    owner: id(3),
    persona: id(4),
    handle: profile.handle,
    tenant: profile.tenant,
    catalog: profile.catalog,
    channel: profile.channel,
    topic: 1,
    access: "read",
    grant: id(5),
    revision: 3,
    expires: Date.now() + 29 * 86400000,
  };
  const saved = JSON.stringify({
    grant,
    refresh: "X".repeat(64),
    key: JSON.stringify(await crypto.subtle.exportKey("jwk", keys.privateKey)),
  });
  const vault = {
    exclusive,
    getPassword: async () => saved,
    setPassword: vi.fn(),
  };
  const display = vi.fn();
  const run = vi.fn(async () => ({ messages: [], next: null }));
  const acquisitions = new Set<string>();
  const expires = Date.now() + 7 * 86400000;
  for (const n of [1, 2, 3]) {
    const withdrawn = n === 3;
    const session = id(100 + n).replace("-4000-", "-5000-");
    const calls: string[] = [];
    let acquisition: string | undefined;
    const transport: typeof fetch = async (input, init) => {
      const path = new URL(String(input)).pathname;
      if (path === "/.well-known/oauth-authorization-server")
        return Response.json({
          ...metadata,
          device_session: "retained-v1",
          device_h2_live: "bound-v1",
          device_consent: "days-v1",
          device_history: "page-v1",
          ...(n === 2 && { device_history_creation_ids: true }),
          device_posting: "session-v1",
        });
      if (path === "/auth/oauth/token") {
        expect((init?.body as URLSearchParams).get("grant_type")).toBe(
          "refresh_token",
        );
        return Response.json({
          access_token: "access-" + n,
          token_type: "DPoP",
          scope: "stream.read",
          expires_in: 240,
          grant,
        });
      }
      expect(path).toBe("/auth/oauth/read-session");
      expect(new Headers(init?.headers).get("authorization")).toBe(
        "DPoP access-" + n,
      );
      const body = JSON.parse(String(init?.body));
      calls.push(body.action ?? body.op);
      if (body.op === "attach") {
        acquisition = body.acquisition;
        acquisitions.add(body.acquisition);
        return Response.json({ session });
      }
      expect(body.session).toBe(session);
      if (body.op === "close") return new Response(null, { status: 204 });
      expect(body.acquisition).toBe(acquisition);
      if (body.op === "history") {
        expect(body.creation_ids).toBe(n === 2 ? true : undefined);
        if (withdrawn) return new Response(null, { status: 403 });
        const { owner, persona, tenant, channel, catalog } = grant;
        return Response.json({
          session,
          grant: grant.grant,
          owner,
          persona,
          tenant,
          channel,
          catalog,
          revision: 1,
          page: { before: null },
          expires: Date.now() + 3000,
          endpoint: "boilstream-0.app.boilstream.com:9495",
          ca: "trust",
          token: "private.synthetic.token",
        });
      }
      expect(body.op).toBe("posting");
      if (withdrawn) return Response.json({ status: "unavailable" });
      return Response.json({
        session,
        request: body.request,
        status: "approved",
        revision: 2,
        decisionDeadline: expires - 7 * 86400000,
        expires,
      });
    };
    const life = new AbortController();
    const login = await deviceLogin(
      profile,
      vault,
      life.signal,
      display,
      transport,
      true,
    );
    expect(login.remembered).toBe(true);
    expect(await login.acquire()).toEqual({ session });
    const gate = sessionPosting(
      session,
      login.posting!,
      life.signal,
      () => grant.expires,
      grant.expires,
    );
    await gate.resume();
    const page = channelPage(
      login.grant,
      session,
      null,
      login.history!,
      life.signal,
      grant.expires,
      run,
    );
    if (withdrawn) {
      await expect(page).rejects.toThrow();
      expect(gate.allowed()).toBe(false);
    } else {
      await expect(page).resolves.toMatchObject({ channel_id: grant.channel });
      expect(gate.allowed()).toBe(true);
    }
    await login.release(session, life.signal);
    life.abort();
    expect(gate.allowed()).toBe(false);
    expect(calls).toEqual(["attach", "resume", "history", "close"]);
  }
  expect(acquisitions.size).toBe(3);
  expect(run).toHaveBeenCalledTimes(2);
  expect(display).not.toHaveBeenCalled();
  expect(vault.setPassword).not.toHaveBeenCalled();
});

it("resumes a retained session and posting decision without a second attach or owner prompt", async () => {
  const { sessionPosting } = await import("./posting");
  const pair = await crypto.subtle.generateKey(
    { name: "ECDSA", namedCurve: "P-256" },
    true,
    ["sign", "verify"],
  );
  const grant = {
    issuer,
    owner: id(3),
    persona: id(4),
    handle: config.handle,
    tenant: config.tenant,
    catalog: config.catalog,
    channel: config.channel,
    topic: 1,
    access: "read",
    grant: id(5),
    revision: 1,
    expires: Date.now() + 86400000,
  };
  const key = JSON.stringify(
    await crypto.subtle.exportKey("jwk", pair.privateKey),
  );
  const records = new Map<number, string>();
  const vault = {
    exclusive,
    getPassword: async () =>
      JSON.stringify({ grant, key, refresh: "X".repeat(64) }),
    setPassword: vi.fn(),
    sessions: {
      read: async (slot: number) => records.get(slot) ?? null,
      write: async (slot: number, value: string) => {
        records.set(slot, value);
      },
    },
  };
  const scope = { ...config, posting: "ask" as const };
  const calls: string[] = [];
  const session = id(44).replace("-4000-", "-5000-");
  let acquisition = "",
    posting = "",
    failure = 0;
  let advertised = true;
  const proofs = new Set<string>();
  const transport: typeof fetch = async (input, init) => {
    const path = new URL(String(input)).pathname;
    if (path.startsWith("/.well-known/"))
      return Response.json({
        ...metadata,
        device_session: "retained-v1",
        device_h2_live: "bound-v1",
        device_consent: "days-v1",
        device_posting: "session-v1",
        device_h2_ingest: "bound-v1",
        ...(advertised && {
          device_conversations: "inline-v1",
          device_owner_history: "page-v1",
          device_history_creation_ids: true,
        }),
      });
    const proof = new Headers(init?.headers).get("dpop")!;
    expect(proof).toBeTruthy();
    expect(proofs.has(proof)).toBe(false);
    proofs.add(proof);
    if (path.endsWith("/token"))
      return Response.json({
        access_token: "test-access",
        token_type: "DPoP",
        scope: "stream.read",
        expires_in: 240,
        grant,
      });
    const body = JSON.parse(String(init?.body));
    calls.push(body.action ?? body.op);
    if (body.op === "history" && body.role === "owner") {
      expect(String(input)).toBe(issuer + "/auth/oauth/read-session");
      expect(body).toEqual({
        op: "history",
        creation_ids: true,
        role: "owner",
        session,
        acquisition,
        before: null,
      });
      return Response.json({ ok: true });
    }
    if (body.op === "conversations") {
      expect(String(input)).toBe(issuer + "/auth/oauth/read-session");
      expect(init?.method).toBe("POST");
      expect(init?.credentials).toBe("omit");
      expect(new Headers(init?.headers).get("authorization")).toBe(
        "DPoP test-access",
      );
      expect(body).toEqual({ op: "conversations", session, acquisition });
      if (failure)
        return Response.json(
          { error: failure === 409 ? "owner_pair_unavailable" : "slow_down" },
          { status: failure },
        );
      return Response.json(
        { ok: true },
        { headers: { "x-boilstream-owner": helsinki.owners[1] } },
      );
    }
    if (failure)
      return Response.json(
        { error: failure === 429 ? "slow_down" : "invalid_token" },
        { status: failure },
      );
    if (body.op === "attach") acquisition = body.acquisition;
    else expect(body.session).toBe(session);
    expect(body.acquisition).toBe(acquisition);
    if (body.op === "posting") {
      if (body.action === "resume") posting = body.request;
      expect(body.request).toBe(posting);
      return Response.json({
        session,
        request: posting,
        status: "approved",
        revision: 2,
        decisionDeadline: deadline,
        expires: grant.expires,
      });
    }
    return Response.json({
      ...grant,
      session,
      sessionUntil: grant.expires,
    });
  };
  const deadline = Date.now() + 90000;
  for (let n = 0; n < 2; n++) {
    const life = new AbortController();
    const native = vi
      .spyOn(original, "localReference")
      .mockReturnValue(n === 1);
    const login = await deviceLogin(
      scope,
      vault,
      life.signal,
      undefined,
      transport,
    );
    native.mockRestore();
    await login.acquire();
    if (n === 0) expect(login.ownerHistory).toBeUndefined();
    else
      await expect(
        login.ownerHistory!.authorize(session, null, life.signal),
      ).resolves.toEqual({ ok: true });
    expect(login.postingRequest).toBe(n === 0 ? undefined : posting);
    const gate = sessionPosting(
      session,
      login.posting!,
      life.signal,
      () => grant.expires,
      grant.expires,
      login.postingRequest,
    );
    await gate.resume();
    expect(gate.allowed()).toBe(true);
    const timers = vi.spyOn(AbortSignal, "timeout");
    try {
      await expect(login.conversations!(session, life.signal)).resolves.toEqual(
        {
          ok: true,
        },
      );
      expect(timers).toHaveBeenCalledWith(30_000);
    } finally {
      timers.mockRestore();
    }
    const origin = helsinki.owners[1];
    const nonce = Buffer.alloc(32, 1).toString("base64url");
    const bindFetch: typeof fetch = async (input, init) => {
      expect(input).toBe(origin + "/h2/bind");
      expect(init?.body).toBeUndefined();
      const headers = new Headers(init?.headers);
      expect(headers.get("authorization")).toBe("DPoP test-access");
      const [head, payload, sig] = headers.get("dpop")!.split(".");
      expect(
        await crypto.subtle.verify(
          { name: "ECDSA", hash: "SHA-256" },
          pair.publicKey,
          new Uint8Array(Buffer.from(sig, "base64url")),
          new TextEncoder().encode(head + "." + payload),
        ),
      ).toBe(true);
      expect(
        JSON.parse(Buffer.from(payload, "base64url").toString()),
      ).toMatchObject({
        htu: origin + "/h2/bind",
        htm: "POST",
        nonce,
        boilstream: { session, acquisition, operation: { op: "owner_send" } },
      });
      return Response.json({ bound: true });
    };
    const current = { origin, setupNonce: async () => nonce, fetch: bindFetch };
    expect(login.producer?.owner()).toBe(origin);
    await expect(
      login.producer!.bind(current, session, { op: "owner_send" }, life.signal),
    ).resolves.toEqual({ bound: true });
    await expect(
      login.producer!.bind(
        { ...current, origin: helsinki.owners[0] },
        session,
        { op: "owner_send" },
        life.signal,
      ),
    ).rejects.toThrow();
    if (n === 1) {
      for (const [status, reason] of [
        [400, "unsupported_conversations"],
        [401, "unauthorized"],
        [409, "owner_pair_unavailable"],
        [429, "slow_down"],
        [503, "session_unavailable"],
      ] as const) {
        failure = status;
        await expect(
          login.conversations!(session, life.signal),
        ).rejects.toMatchObject({ reason });
      }
      failure = 0;
    }
    life.abort();
    await login.release(session, AbortSignal.timeout(1000));
    await login.dispose();
  }
  expect(calls).toEqual([
    "attach",
    "resume",
    "conversations",
    "resume",
    "history",
    "status",
    ...Array(6).fill("conversations"),
  ]);
  expect(Object.keys(JSON.parse(records.get(0)!)).sort()).toEqual([
    "acquisition",
    "grant",
    "posting",
    "session",
    "until",
  ]);
  // A restarting owner can reject a saved resume temporarily. The retry
  // signs the same session/acquisition again and never opens a second slot.
  let failOnce = true;
  const beforeRetry = calls.length;
  const resumed = await deviceLogin(scope, vault, new AbortController().signal, undefined,
    async (input, init) => {
      if (String(input).endsWith("/auth/oauth/read-session") && JSON.parse(String(init?.body)).op === "resume" && failOnce) {
        const requested=JSON.parse(String(init?.body));
        expect(requested).toMatchObject({session,acquisition});
        failOnce=false;
        return new Response(null,{status:503});
      }
      return transport(input,init);
    });
  await resumed.acquire();
  expect(failOnce).toBe(false);
  expect(calls.slice(beforeRetry)).toEqual(["resume"]);
  await resumed.dispose();
  const prior = calls.length;
  advertised = false;
  for (const [code, reason] of [
    [401, "unauthorized"],
    [429, "slow_down"],
  ] as const) {
    failure = code;
    const login = await deviceLogin(
      scope,
      vault,
      new AbortController().signal,
      undefined,
      transport,
    );
    expect(login.conversations).toBeUndefined();
    await expect(login.acquire()).rejects.toMatchObject({ reason });
    await login.dispose();
  }
  records.clear();
  failure = 503;
  const uncertain = await deviceLogin(
    scope,
    vault,
    new AbortController().signal,
    undefined,
    transport,
  );
  await expect(uncertain.acquire()).rejects.toMatchObject({
    reason: "session_unavailable",
  });
  await uncertain.dispose();
  expect(calls.slice(prior)).toEqual(["resume", "resume", "attach"]);
  // A refused resume must not leave a synthetic request to probe on
  // subsequent read-only reconnects. A lost response must keep its ID.
  for (const [status, saved] of [
    [401, false],
    [503, true],
  ] as const) {
    records.clear();
    failure = 0;
    const life = new AbortController();
    const reader = await deviceLogin(
      scope,
      vault,
      life.signal,
      undefined,
      transport,
    );
    await reader.acquire();
    failure = status;
    const gate = sessionPosting(
      session,
      reader.posting!,
      life.signal,
      () => grant.expires,
      grant.expires,
    );
    const before = calls.length;
    await expect(gate.control("request")).rejects.toThrow();
    expect(calls.slice(before)).toEqual(["resume"]);
    expect(gate.allowed()).toBe(false);
    expect(!!reader.postingRequest).toBe(saved);
    await reader.dispose();
  }
  expect(vault.setPassword).not.toHaveBeenCalled();
});

it("only an explicit new pairing can replace expired consent, after matching owner approval", async () => {
  const target = { ...config, owner: id(3), persona: id(4) };
  const grant = {
    issuer, owner: target.owner, persona: target.persona, handle: target.handle,
    tenant: target.tenant, catalog: target.catalog, channel: target.channel,
    topic: 1, access: "read", grant: id(5), revision: 3, expires: Date.now() - 5000,
  };
  const expired = JSON.stringify({ grant, key: "old-key", refresh: "r".repeat(48) });
  let stored = expired;
  const vault = {
    exclusive, getPassword: async () => stored,
    setPassword: vi.fn(async (value: string) => { stored = value; }),
  };
  const signal = new AbortController().signal;
  const display = vi.fn();
  const next = { ...grant, grant: id(6), expires: Date.now() + 29 * 86400000 };
  let approved = false;
  const transport: typeof fetch = async (input, init) => {
    const path = new URL(String(input)).pathname;
    if (path === "/.well-known/oauth-authorization-server")
      return Response.json({ ...metadata, device_consent: "days-v1", device_decision: "event-v1" });
    if (path === "/auth/oauth/device")
      return Response.json({
        user_code: "ABCDEF12", verification_uri: issuer + "/chat/helsinki.html",
        device_code: "test-device", expires_in: 60, interval: 1,
      });
    expect((init?.body as URLSearchParams).has("refresh_token")).toBe(false);
    expect(stored).toBe(expired);
    if (!approved) return Response.json({ error: "access_denied" }, { status: 400 });
    return Response.json({
      access_token: "new-access", token_type: "DPoP", scope: "stream.read",
      expires_in: 240, refresh_token: "n".repeat(48), grant: next,
    });
  };
  await expect(deviceLogin(target, vault, signal, undefined, transport))
    .rejects.toMatchObject({ reason: "grant_expired" });
  await expect(deviceLogin(target, vault, signal, display, transport, true))
    .rejects.toMatchObject({ reason: "grant_expired" });
  await expect(deviceLogin({ ...target, owner: id(7) }, vault, signal, display, transport))
    .rejects.toThrow();
  expect(display).not.toHaveBeenCalled();
  await expect(deviceLogin(target, vault, signal, display, transport)).rejects.toThrow();
  expect(display).toHaveBeenCalledOnce();
  expect(vault.setPassword).not.toHaveBeenCalled();
  approved = true;
  await deviceLogin(target, vault, signal, display, transport);
  expect(vault.setPassword).toHaveBeenCalledOnce();
  expect(JSON.parse(stored).grant).toEqual(next);
  expect(JSON.parse(stored).key).not.toBe("old-key");
  await expect(deviceLogin(target, vault, signal, display, transport))
    .rejects.toThrow("Profile already paired");
  expect(display).toHaveBeenCalledTimes(2);
});

it.each([1,100,1000])("shares only public discovery across %i simultaneous logins", async count=>{
  const vault={exclusive,getPassword:vi.fn(async()=>null),setPassword:vi.fn()};
  const transport=vi.fn<typeof fetch>(async()=>Response.json(metadata));
  const controls=Array.from({length:count},()=>new AbortController());
  const attempts=controls.map((c,i)=>deviceLogin({...config,tenant:i+1},vault,c.signal,undefined,transport));
  if(count>1)controls[0].abort();
  const results=await Promise.allSettled(attempts);
  expect(transport).toHaveBeenCalledOnce();
  expect(vault.getPassword).toHaveBeenCalledTimes(count===1?1:count-1);
  if(count>1)expect(results[0]).toMatchObject({status:"rejected",reason:{name:"AbortError"}});
  expect(results.at(-1)).toMatchObject({status:"rejected",reason:{reason:"pairing_required"}});
  await expect(deviceLogin(config,vault,new AbortController().signal,undefined,transport)).rejects.toMatchObject({reason:"pairing_required"});
  expect(transport).toHaveBeenCalledTimes(2);
});
it("aborts discovery only when the last user disconnects and isolates transports",async()=>{
 const vault={exclusive,getPassword:vi.fn(async()=>null),setPassword:vi.fn()};
 const a=new AbortController(),b=new AbortController();
 const transport=vi.fn<typeof fetch>((_,opts)=>new Promise((_,reject)=>{
   opts!.signal!.addEventListener("abort",()=>reject(opts!.signal!.reason));
 }));
 const pending=Promise.allSettled([a,b].map(c=>deviceLogin(config,vault,c.signal,undefined,transport)));
 await vi.waitFor(()=>expect(transport).toHaveBeenCalled());
 await expect(deviceLogin(config,vault,new AbortController().signal,undefined,async()=>Response.json(metadata))).rejects.toMatchObject({reason:"pairing_required"});
 a.abort();
 expect(transport.mock.calls[0][1]?.signal?.aborted).toBe(false);
 b.abort();
 await pending;
 expect(transport.mock.calls[0][1]?.signal?.aborted).toBe(true);
});
