import { fork } from "node:child_process";
import { once } from "node:events";
import { localReference } from "./original";
import { chmod, lstat, mkdir, readdir, unlink } from "node:fs/promises";
import { createConnection, createServer, type Socket } from "node:net";
import { homedir } from "node:os";
import { join } from "node:path";
import lockfile from "proper-lockfile";
import { createHttp2Fetch } from "boilstream-consumer/native";
import helsinki from "../account/helsinki.json";
import type { ReadGrant } from "./delegated";
import type { DeviceConfig } from "./device-login";

// Only SDK transport state is shared. The SDK keeps independent H2 sessions
// per exact TLS origin, with capacity reserved for finite requests.
export function transportPools(create = createHttp2Fetch) {
  const pools = new Map<
    string,
    { pool: ReturnType<typeof create>; users: number }
  >();
  return (g: ReadGrant) => {
    const key = JSON.stringify([g.issuer, g.owner, g.tenant, g.catalog]);
    let group = pools.get(key);
    if (!group) {
      group = {
        pool: create({ allowedOrigins: helsinki.owners }),
        users: 0,
      };
      pools.set(key, group);
    }
    const target = group;
    target.users++;
    const life = new AbortController();
    return {
      connection(origin: string) {
        life.signal.throwIfAborted();
        return target.pool.connection(origin);
      },
      async close() {
        if (life.signal.aborted) return;
        life.abort();
        if (--target.users === 0) {
          pools.delete(key);
          await target.pool.close();
        }
      },
    };
  };
}
export const usePool = transportPools();

// This endpoint accepts only MCP sessions, never arbitrary URLs, HTTP requests
// or raw credentials. Use the user's private directory, not shared temp space.
async function endpoint() {
  const dir = join(homedir(), ".agent-channels");
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const st = await lstat(dir);
  if (!st.isDirectory() || st.uid !== process.getuid?.() || st.mode & 0o077)
    throw Error("Private profile directory required");
  const path = join(dir, ".gateway");
  if (Buffer.byteLength(path) > 102) throw Error("Local socket path too long");
  return path;
}
const protocol = "ketju-mcp/1";
async function existing(path: string) {
  const st = await lstat(path).catch((e: NodeJS.ErrnoException) => {
    if (e.code !== "ENOENT") throw e;
  });
  if (
    st &&
    (!st.isSocket() || st.uid !== process.getuid?.() || st.mode & 0o077)
  )
    throw Error("Unsafe local endpoint");
  return !!st;
}
async function dial(path: string) {
  if (!(await existing(path))) return;
  const socket = createConnection(path);
  try {
    await once(socket, "connect");
    return socket;
  } catch (e) {
    socket.destroy();
    if (
      !["ENOENT", "ECONNREFUSED"].includes(
        (e as NodeJS.ErrnoException).code ?? "",
      )
    )
      throw e;
  }
}
async function exclusive(path: string) {
  return lockfile.lock(path, {
    realpath: false,
    stale: 15000,
    retries: { retries: 48, minTimeout: 40, maxTimeout: 350, randomize: true },
  });
}
async function clearStale(path: string) {
  if (await existing(path)) await unlink(path);
  const dir = join(homedir(), ".agent-channels");
  for (const entry of await readdir(dir)) {
    if (!/^\.mcp-[a-zA-Z0-9_-]{10}$/.test(entry)) continue;
    const old = await dial(join(dir, entry));
    if (old) {
      old.destroy();
      throw Error("Drain legacy MCP adapters before starting Ketju Host");
    }
  }
}
async function connect() {
  const path = await endpoint();
  const live = await dial(path);
  if (live) return live;
  const unlock = await exclusive(path);
  try {
    const current = await dial(path);
    if (current) return current;
    // The supervisor alone may restart its gateway, including during upgrades.
    if (
      await lstat(join(homedir(), ".agent-channels", ".host.lock")).catch(
        (e: NodeJS.ErrnoException) => {
          if (e.code !== "ENOENT") throw e;
        },
      )
    )
      throw Error("Managed gateway unavailable");
    await clearStale(path);
    const env: NodeJS.ProcessEnv = {};
    for (const name of [
      "HOME",
      "PATH",
      "LANG",
      "TMPDIR",
      "XDG_RUNTIME_DIR",
      "DBUS_SESSION_BUS_ADDRESS",
    ])
      if (process.env[name]) env[name] = process.env[name];
    const host = fork(process.argv[1], ["--local-mcp-host"], {
      detached: true,
      execArgv: [],
      env,
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(Error("Local MCP startup timeout")),
          10000,
        );
        host.once("message", (m) => {
          clearTimeout(timer);
          m === "ready" ? resolve() : reject(Error());
        });
        host.once("error", (e) => {
          clearTimeout(timer);
          reject(e);
        });
        host.once("exit", () => {
          clearTimeout(timer);
          reject(Error("Local MCP startup failed"));
        });
      });
      const socket = await dial(path);
      if (!socket) throw Error("Local MCP unavailable");
      return socket;
    } finally {
      if (host.connected) host.disconnect();
      host.unref();
    }
  } finally {
    await unlock();
  }
}

export async function forwardStdio(profiles: DeviceConfig[]) {
  const socket = await connect();
  const finish = () => socket.destroy();
  process.once("SIGTERM", finish);
  process.once("SIGINT", finish);
  process.stdin.once("error", finish);
  process.stdout.once("error", finish);
  try {
    const hello = (await introduction(socket)) as {
      protocol?: string;
      native?: boolean;
    };
    if (
      hello?.protocol !== protocol ||
      (profiles.some((p) => p.originals || p.history) && hello.native !== true)
    ) {
      console.error(
        "Incompatible Ketju gateway. Upgrade the host or enable its native reader.",
      );
      throw Error("Gateway incompatible");
    }
    socket.write(JSON.stringify({ protocol, profiles }) + "\n");
    process.stdin.pipe(socket);
    socket.pipe(process.stdout, { end: false });
    await once(socket, "close");
  } finally {
    socket.destroy();
    process.stdin.unpipe(socket);
    process.stdin.pause();
  }
}

async function introduction(socket: Socket) {
  let bytes = Buffer.alloc(0);
  socket.setTimeout(10000, () => socket.destroy());
  for await (const part of socket.iterator({ destroyOnReturn: false })) {
    bytes = Buffer.concat([bytes, part]);
    const end = bytes.indexOf(10);
    if ((end < 0 ? bytes.length : end) > 512 * 1024) throw Error();
    if (end < 0) continue;
    socket.setTimeout(0);
    if (end + 1 < bytes.length) socket.unshift(bytes.subarray(end + 1));
    return JSON.parse(bytes.toString("utf8", 0, end)) as unknown;
  }
  throw Error("Missing MCP introduction");
}

export async function serveLocalHost(
  run: (profiles: unknown, socket: Socket) => Promise<void>,
) {
  const managed = process.argv[2] === "--ketju-gateway";
  if (
    (!managed && !process.send) ||
    process.argv.length !== 3 ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === "0"
  )
    throw Error();
  const path = await endpoint();
  process.umask(0o077);
  let idle: ReturnType<typeof setTimeout>;
  let retiring = false;
  const active = new Set<Socket>();
  const retire = () => {
    if (!managed && server.listening && !active.size && !retiring) {
      retiring = true;
      idle = setTimeout(() => {
        retiring = false;
        if (!active.size) server.close();
      }, 10000);
    }
  };
  const server = createServer((socket) => {
    if (active.size >= 128) {
      socket.destroy();
      return;
    }
    active.add(socket);
    socket.write(JSON.stringify({ protocol, native: localReference() }) + "\n");
    socket.on("error", () => socket.destroy());
    void introduction(socket)
      .then((value) => {
        const config = value as { protocol?: string; profiles?: unknown };
        if (config?.protocol !== protocol || socket.destroyed) throw Error();
        clearTimeout(idle);
        retiring = false;
        return run(config.profiles, socket);
      })
      .catch(() => {})
      .finally(() => {
        socket.destroy();
        active.delete(socket);
        retire();
      });
  });
  const stop = () => {
    clearTimeout(idle);
    server.close();
    for (const socket of active) socket.destroy();
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  const release = managed ? await exclusive(path) : undefined;
  try {
    if (managed) {
      if (!(await existing(join(homedir(), ".agent-channels", ".host"))))
        throw Error();
      const prior = await dial(path);
      if (prior) {
        prior.destroy();
        throw Error("Gateway already running");
      }
      await clearStale(path);
    }
    server.listen(path);
    await once(server, "listening");
    await chmod(path, 0o600);
    retire();
    if (managed) {
      process.stdin.once("end", stop);
      process.stdin.once("error", stop);
      process.stdin.resume();
      process.stdout.write(protocol + "\n");
    } else process.send!("ready");
  } finally {
    await release?.();
  }
}
