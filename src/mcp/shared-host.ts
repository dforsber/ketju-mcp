import { fork } from "node:child_process";
import { once } from "node:events";
import { hash } from "node:crypto";
import { chmod, lstat, mkdir, readFile, unlink } from "node:fs/promises";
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
  // Key the host by the running connector build. The portable and native
  // launchers can coexist, including two builds with the same package version.
  const build = hash("sha256", await readFile(process.argv[1]), "base64url");
  const path = join(dir, ".mcp-" + build.slice(0, 10));
  if (Buffer.byteLength(path) > 102) throw Error("Local socket path too long");
  return path;
}
async function dial(path: string) {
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
async function connect() {
  const path = await endpoint();
  const live = await dial(path);
  if (live) return live;
  const unlock = await lockfile.lock(path, {
    realpath: false,
    stale: 15000,
    retries: { retries: 12, minTimeout: 40, maxTimeout: 350, randomize: true },
  });
  try {
    const current = await dial(path);
    if (current) return current;
    const stale = await lstat(path).catch((e: NodeJS.ErrnoException) => {
      if (e.code !== "ENOENT") throw e;
    });
    if (stale) {
      if (!stale.isSocket() || stale.uid !== process.getuid?.()) throw Error();
      await unlink(path);
    }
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
    socket.write(JSON.stringify(profiles) + "\n");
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
  if (
    !process.send ||
    process.argv.length !== 3 ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === "0"
  )
    throw Error();
  const path = await endpoint();
  process.umask(0o077);
  let idle: ReturnType<typeof setTimeout>;
  const active = new Set<Socket>();
  const retire = () => {
    if (server.listening && !active.size)
      idle = setTimeout(() => server.close(), 10000);
  };
  const server = createServer((socket) => {
    clearTimeout(idle);
    active.add(socket);
    socket.on("error", () => socket.destroy());
    void introduction(socket)
      .then((config) => run(config, socket))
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
  server.listen(path);
  await once(server, "listening");
  await chmod(path, 0o600);
  retire();
  process.send("ready");
}
