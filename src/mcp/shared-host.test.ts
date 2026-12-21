// @vitest-environment node
import { it, expect, vi } from "vitest";
import { once } from "node:events";
import { createSecureServer, type ServerHttp2Stream } from "node:http2";
import { execFileSync } from "node:child_process";
import { createHttp2Fetch } from "boilstream-consumer/native";
import { transportPools } from "./shared-host";
import type { ReadGrant } from "./delegated";
import { reserveSession } from "./session-cache";

const grant = {
  issuer: "https://identity.test",
  owner: crypto.randomUUID(),
  catalog: crypto.randomUUID(),
  tenant: 7,
  grant: crypto.randomUUID(),
  persona: crypto.randomUUID(),
  expires: Date.now() + 60000,
} as ReadGrant;

function tlsFixture() {
  const pem = execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=IP:127.0.0.1",
      "-days",
      "1",
      "-keyout",
      "-",
      "-out",
      "-",
    ],
    { stdio: ["ignore", "pipe", "ignore"] },
  );
  const cert = pem.subarray(pem.indexOf("-----BEGIN CERTIFICATE"));
  return { key: pem, cert };
}

it("receives two live feeds and completes nine writes with a tenth receipt stalled on the same socket", async () => {
  const tls = tlsFixture();
  const server = createSecureServer({
    ...tls,
    settings: { maxConcurrentStreams: 12 },
  });
  const feeds: ServerHttp2Stream[] = [];
  const writes = new Map<string, ServerHttp2Stream>();
  let connections = 0;
  server.on("session", () => connections++);
  server.on("stream", (stream, h) => {
    stream.on("error", () => {});
    if (h[":path"] === "/stream/v3") {
      feeds.push(stream);
      stream.respond({ ":status": 200 });
      stream.write("ready");
      return;
    }
    let body = "";
    stream.setEncoding("utf8");
    stream.on("data", (part) => {
      body += part;
    });
    stream.on("end", () => {
      writes.set(body, stream);
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const origin =
    "https://127.0.0.1:" + (server.address() as { port: number }).port;
  const client = transportPools((options) =>
    createHttp2Fetch({ ...options, ca: tls.cert, allowedOrigins: [origin] }),
  )(grant);
  const signal = AbortSignal.timeout(3000);
  const read = async (reader: ReadableStreamDefaultReader<Uint8Array>) =>
    new TextDecoder().decode((await reader.read()).value);
  try {
    const readers = await Promise.all(
      [0, 1].map(async () =>
        (
          await client
            .connection(origin)
            .fetch(origin + "/stream/v3", { signal })
        ).body!.getReader(),
      ),
    );
    expect(await Promise.all(readers.map(read))).toEqual(["ready", "ready"]);
    const replies = Array.from({ length: 10 }, (_, i) =>
      client
        .connection(origin)
        .fetch(origin + "/h2/ingest", {
          method: "POST",
          body: String(i),
          signal,
        })
        .then((res) => res.text()),
    );
    const done = Promise.allSettled(replies);
    await vi.waitFor(() => expect(writes.size).toBe(10));
    // No HTTP response has been sent yet. Keep the first request open.
    for (const feed of feeds) feed.write("during");
    expect(await Promise.all(readers.map(read))).toEqual(["during", "during"]);
    for (let i = 9; i > 0; i--) writes.get(String(i))!.end("receipt-" + i);
    expect(await Promise.all(replies.slice(1))).toEqual(
      Array.from({ length: 9 }, (_, i) => "receipt-" + (i + 1)),
    );
    expect(writes.get("0")!.headersSent).toBe(false);
    writes.get("0")!.end("receipt-0");
    expect(await replies[0]).toBe("receipt-0");
    await done;
    expect(connections).toBe(1);
  } finally {
    await client.close();
    server.close();
  }
});

it.each([1, 3])(
  "multiplexes six agents with %i streams each and a finite write on one verified H2 connection",
  async (count) => {
    const capacity = 6 * count;
    const { key: pem, cert } = tlsFixture();
    const server = createSecureServer({
      key: pem,
      cert,
      settings: { maxConcurrentStreams: capacity + 1 },
    });
    let connections = 0;
    server.on("session", () => connections++);
    const writes: { path: string; session: ServerHttp2Stream["session"] }[] =
      [];
    const feeds = new Map<string, ServerHttp2Stream>();
    server.on("stream", (stream, h) => {
      stream.on("error", () => {});
      if (h[":path"] === "/stream/v3") {
        feeds.set(String(h["x-boilstream-session"]), stream);
        stream.respond({ ":status": 200 });
        stream.write(h["x-boilstream-session"]);
      } else {
        writes.push({ path: String(h[":path"]), session: stream.session });
        stream.respond({ ":status": 204 });
        stream.end();
      }
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const origin =
      "https://127.0.0.1:" + (server.address() as { port: number }).port;
    const create = vi.fn((options: Parameters<typeof createHttp2Fetch>[0]) =>
      createHttp2Fetch({
        ...options,
        ca: cert,
        allowedOrigins: [origin],
        maxPending: capacity,
      }),
    );
    const take = transportPools(create);
    const clients = Array.from({ length: 6 }, () =>
      take({
        ...grant,
        persona: crypto.randomUUID(),
        grant: crypto.randomUUID(),
      }),
    );
    const signals = clients.map(() => new AbortController());
    const quiet = take({ ...grant, tenant: 11 });
    try {
      const streams = await Promise.all(
        Array.from({ length: capacity }, (_, i) =>
          clients[i % 6].connection(origin).fetch(origin + "/stream/v3", {
            headers: { "x-boilstream-session": "agent-" + i },
            signal: signals[i % 6].signal,
          }),
        ),
      );
      for (const [i, res] of streams.entries()) {
        const bytes = await res.body!.getReader().read();
        expect(new TextDecoder().decode(bytes.value)).toBe("agent-" + i);
      }
      // One persona fills every waiting slot with live subscriptions.
      // Another can still use the one available request stream.
      const overflow = Array.from(
        { length: capacity },
        () => new AbortController(),
      );
      const queued = Promise.allSettled(
        overflow.map(({ signal }) =>
          clients[0].connection(origin).fetch(origin + "/stream/v3", {
            headers: { "x-boilstream-session": "overflow" },
            signal,
          }),
        ),
      );
      const pool = create.mock.results[0].value;
      expect(pool.stats().pending).toBe(capacity);
      const response = await clients[1]
        .connection(origin)
        .fetch(origin + "/h2/ingest", {
          method: "POST",
          body: "finite",
          signal: AbortSignal.timeout(2000),
        });
      expect(response.status).toBe(204);
      expect(connections).toBe(1);
      expect(writes[0].session).toBe(feeds.get("agent-1")!.session);
      expect(pool.stats().pending).toBe(capacity);
      // Same origin, owner and catalog. Only the tenant differs.
      const peer = quiet.connection(origin);
      const reader = (
        await peer.fetch(origin + "/stream/v3", {
          headers: { "x-boilstream-session": "quiet" },
        })
      ).body!.getReader();
      const read = async () =>
        new TextDecoder().decode((await reader.read()).value);
      expect(await read()).toBe("quiet");
      expect(connections).toBe(2);
      // Cancel all but one queued read. GOAWAY must retire the last
      // one locally, without opening it under the replacement's identity.
      overflow.slice(1).forEach((c) => c.abort());
      const retiring = clients[0].connection(origin);
      expect(pool.stats().pending).toBe(1);
      feeds.get("agent-1")!.session!.goaway();
      const [retired, ...cancelled] = await queued;
      expect(retired).toMatchObject({
        status: "rejected",
        reason: { code: "connection_retired" },
      });
      for (const result of cancelled) {
        expect(result).toMatchObject({
          status: "rejected",
          reason: { name: "AbortError" },
        });
      }
      expect(pool.stats().pending).toBe(0);
      expect(pool.stats().draining).toBe(1);
      await expect(
        retiring.fetch(origin + "/h2/ingest", {
          method: "POST",
          body: "stale",
        }),
      ).rejects.toMatchObject({ code: "connection_retired" });
      const replacement = clients[1].connection(origin);
      expect(replacement).not.toBe(retiring);
      expect(clients[2].connection(origin)).toBe(replacement);
      expect(quiet.connection(origin)).toBe(peer);
      const posted = peer.fetch(origin + "/h2/ingest", {
        method: "POST",
        body: "quiet",
      });
      feeds.get("quiet")!.write("still live");
      expect(await read()).toBe("still live");
      expect((await posted).status).toBe(204);
      const setup = await replacement.fetch(origin + "/h2/bind", {
        method: "POST",
      });
      expect(setup.status).toBe(204);
      expect(writes.map((w) => w.path)).toEqual([
        "/h2/ingest",
        "/h2/ingest",
        "/h2/bind",
      ]);
      expect(writes[1].session).toBe(feeds.get("quiet")!.session);
      expect(writes[2].session).not.toBe(writes[0].session);
      expect(writes[2].session).not.toBe(writes[1].session);
      expect(feeds.has("overflow")).toBe(false);
      expect(connections).toBe(3);
      expect(pool.stats().accepting).toBe(1);
      // The reader owns its subscriptions. Releasing the pool reference
      // must leave other callers and their streams untouched.
      signals[0].abort();
      await clients[0].close();
      expect(() => clients[0].connection(origin)).toThrow();
      await vi.waitFor(() => expect(pool.stats().active).toBe(5 * count));
      expect(connections).toBe(3);
      expect(create).toHaveBeenCalledTimes(2);
      for (const change of [
        { owner: "another" },
        { catalog: "another" },
        { issuer: "https://other.test" },
      ]) {
        const other = take({ ...grant, ...change });
        await other.close();
      }
      expect(create).toHaveBeenCalledTimes(5);
      expect(pool.stats().active).toBe(5 * count);
    } finally {
      signals.forEach((c) => c.abort());
      await quiet.close();
      await Promise.all(clients.map((c) => c.close()));
      server.close();
    }
  },
);
it("reserves independent slot bindings beyond four and resumes only an available matching one", async () => {
  const values = new Map<number, string>();
  const store = {
    read: async (i: number) => values.get(i) ?? null,
    write: async (i: number, v: string) => {
      values.set(i, v);
    },
  };
  const slots = await Promise.all(
    Array.from({ length: 6 }, () => reserveSession(grant, store)),
  );
  expect(new Set(slots.map((s) => s.acquisition)).size).toBe(6);
  const one = slots[5],
    session = "00000000-0000-5000-8000-000000000001";
  await one.bind(session, grant.expires);
  await one.dispose();
  const next = await reserveSession(grant, store);
  expect(next.saved?.session).toBe(session);
  expect(next.acquisition).toBe(one.acquisition);
  await next.dispose();
  await Promise.all(slots.map((s) => s.dispose()));
  const other = await reserveSession(
    { ...grant, grant: crypto.randomUUID() },
    store,
  );
  expect(other.saved).toBeUndefined();
  await other.dispose();
});

it("reclaims a failed reservation without stealing a live session", async () => {
  const read = vi.fn(async (_i: number): Promise<string | null> => null);
  const store = { read, write: vi.fn() };
  const first = await reserveSession(grant, store);
  read.mockRejectedValueOnce(Error("locked"));
  await expect(reserveSession(grant, store)).rejects.toThrow("locked");
  const second = await reserveSession(grant, store);
  expect(read.mock.calls.map(([slot]) => slot)).toEqual([0, 1, 1]);
  await first.dispose();
  await first.dispose();
  const replacement = await reserveSession(grant, store);
  expect(read).toHaveBeenLastCalledWith(0);
  await second.dispose();
  await replacement.dispose();
});

it("forgets saved sessions beyond gaps and preserves other profiles", async () => {
  const { mkdtemp, rm } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { join } = await import("node:path");
  const home = await mkdtemp(join(tmpdir(), "mcp-slot-test-"));
  const keys = new Map<string, string>();
  vi.doMock("@napi-rs/keyring", () => ({
    AsyncEntry: class {
      key: string;
      constructor(service: string, account: string) {
        this.key = service + "/" + account;
      }
      async getPassword() {
        return keys.get(this.key) ?? null;
      }
      async setPassword(v: string) {
        keys.set(this.key, v);
      }
      async deleteCredential() {
        return keys.delete(this.key);
      }
    },
  }));
  try {
    const { deviceVault } = await import("./device-login");
    const a = deviceVault("first", home),
      b = deviceVault("second", home);
    await a.sessions.write(0, "legacy");
    await b.sessions.write(6, "separate");
    await Promise.all([
      a.sessions.write(9, "high"),
      a.sessions.write(5, "low"),
    ]);
    const reopened = deviceVault("first", home);
    expect(await reopened.sessions.read(9)).toBe("high");
    await reopened.forget();
    for (const slot of [0, 5, 9])
      expect(await reopened.sessions.read(slot)).toBeNull();
    expect(await b.sessions.read(6)).toBe("separate");
    await b.forget();
    expect(keys.size).toBe(0);
  } finally {
    vi.doUnmock("@napi-rs/keyring");
    await rm(home, { force: true, recursive: true });
  }
});

it("persists only the scoped owner marker per slot without racing a posting decision", async () => {
  const values = new Map<number, string>();
  const store = {
    read: async (n: number) => values.get(n) ?? null,
    write: async (n: number, s: string) => {
      values.set(n, s);
    },
  };
  const dm = crypto.randomUUID(),
    post = crypto.randomUUID(),
    message = crypto.randomUUID();
  const ticket = () => {
    const parts = crypto.randomUUID().split("-");
    parts[2] = "5" + parts[2].slice(1);
    return parts.join("-");
  };
  const a = await reserveSession(grant, store);
  const b = await reserveSession(grant, store);
  try {
    await a.bind(ticket(), grant.expires);
    await b.bind(ticket(), grant.expires);
    await Promise.all([
      a.posting(post),
      a.rememberOwnerMessage(dm, 77, message),
    ]);
    expect(a.saved?.posting).toBe(post);
    expect(a.lastOwnerMessage(dm, 77)).toBe(message);
    expect(b.lastOwnerMessage(dm, 77)).toBeUndefined();
  } finally {
    await a.dispose();
    await b.dispose();
  }
  const c = await reserveSession(grant, store);
  try {
    expect(c.lastOwnerMessage(dm, 77)).toBe(message);
    expect(c.lastOwnerMessage(dm, 78)).toBeUndefined();
    expect(c.lastOwnerMessage(crypto.randomUUID(), 77)).toBeUndefined();
    expect(c.saved?.posting).toBe(post);
  } finally {
    await c.dispose();
  }
  const other = await reserveSession(
    { ...grant, persona: crypto.randomUUID() },
    store,
  );
  try {
    expect(other.lastOwnerMessage(dm, 77)).toBeUndefined();
  } finally {
    await other.dispose();
  }
});
