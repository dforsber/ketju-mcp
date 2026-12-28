import { localReceipts } from "./receipt-store";
import { selectionHint } from "./profile-store";
import { localReference } from "./original";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import type { Socket } from "node:net";
import { forwardStdio, serveLocalHost, usePool } from "./shared-host";
import helsinki from "../account/helsinki.json";
import {
  deviceConfig,
  deviceLogin,
  deviceVault,
  PairingRejected,
  type Challenge,
} from "./device-login";
import { onDemandServer } from "./connect";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { openDelegatedReader } from "./delegated";

export function runLocalHost() {
  return serveLocalHost((value, socket) => runDevice(value, undefined, socket));
}
export async function runDevice(
  value: unknown,
  mode?: string,
  socket?: Socket,
) {
  const pair = mode === "--pair";
  const profiles = (Array.isArray(value) ? value : [value]).map((item) =>
    deviceConfig.parse(item),
  );
  const config = profiles[0];
  if (
    !config ||
    profiles.length > 32 ||
    (profiles.length > 1 &&
      (mode ||
        profiles.some(
          (c) =>
            c.connect !== "on-demand" ||
            c.owner !== config.owner ||
            c.harness !== config.harness,
        ) ||
        new Set(profiles.map((c) => c.profile)).size !== profiles.length))
  )
    throw Error("Invalid profile selection");
  // The chosen gateway advertises its native reader during negotiation.
  if (!mode && !socket) return forwardStdio(profiles);
  for (const config of profiles)
    if ((config.originals || config.history) && !localReference())
      throw Error(
        "History and original recovery require the private native build",
      );
  const control = new AbortController();
  const stop = () => control.abort();
  if (mode && (!process.stdin.isTTY || !process.stdout.isTTY))
    throw Error("Operator terminal required");
  for (const env of [
    "AGENT_CHANNELS_PASSWORD",
    "AGENT_CHANNELS_MFA",
    "AGENT_CHANNELS_INVITE",
  ])
    delete process.env[env];
  if (socket) {
    socket.once("end", stop);
    socket.once("close", stop);
    socket.once("error", stop);
    if (socket.destroyed) return;
  } else {
    process.once("SIGINT", stop);
    process.once("SIGTERM", stop);
  }
  try {
    if (mode && config.computer)
      throw Error("Manage the paired computer from its original profile.");
    const vault = deviceVault(
      config.computer?.profile ?? config.profile,
      undefined,
      config.profile,
    );
    if (mode === "--forget") {
      await vault.forget();
      console.log(
        "Local profile cleared. Revoke the machine separately in Profile → Agents.",
      );
      return;
    }
    let display: ((challenge: Challenge) => void) | undefined;
    if (pair || mode === "--show-code") {
      const { default: qr } = await import("qrcode-generator");
      display = ({ code, verification, fingerprint, expires }) => {
        const image = qr(0, "M");
        image.addData(code);
        image.make();
        console.log(image.createASCII(1, 4));
        if (!config.audience)
          console.log("May also include owner DM replies, DM history and additional workspace readers. Check the approval details.");
        console.log(verification + " · Agents → Connect an agent → Review code");
        console.log(
          config.profile +
            " · " +
            config.handle +
            " · channel reads · key " +
            fingerprint,
        );
        console.log(
          "Compare code " +
            code +
            " · expires " +
            new Date(expires).toLocaleTimeString(),
        );
      };
    }
    if (mode === "--show-code") {
      display!(await vault.challenge(config));
      return;
    }
    if (pair) {
      await deviceLogin(config, vault, control.signal, display);
      console.log(
        "Machine paired for read-only access. Restart MCP with the same profile.",
      );
      return;
    }
    const allowedOrigins = [...helsinki.owners];
    if (!socket) throw Error();
    const transport = new StdioServerTransport(socket, socket, {
      maxBufferSize: 128 * 1024,
    });
    const hint =
      profiles.length > 1
        ? await selectionHint(profiles).catch(() => undefined)
        : undefined;
    const attach = async (
      server?: McpServer,
      pending?: () => void,
      selected = config,
    ) => {
      const config = selected;
      const vault = deviceVault(
        config.computer?.profile ?? config.profile,
        undefined,
        config.profile,
        config.computer?.pairing,
      );
      const show =
        pending &&
        (async (item: Challenge) => {
          await vault.display(item, config);
          pending();
        });
      const session = await deviceLogin(
        config,
        vault,
        control.signal,
        show,
        undefined,
        !!pending,
      );
      control.signal.throwIfAborted();
      let pool: ReturnType<typeof usePool> | undefined;
      const dispose = async () => {
        try {
          await session.dispose();
        } finally {
          await pool?.close();
        }
      };
      try {
        const receipt = await session.acquire();
        control.signal.throwIfAborted();
        pool = usePool(session.grant);
        const reader = openDelegatedReader(
          session.grant,
          receipt,
          session,
          { endpoint: allowedOrigins[0], allowedOrigins },
          pool.connection,
          control.signal,
          server,
          localReceipts.scope(session.grant),
        );
        if (reader.valid())
          void hint?.save(config.profile).catch(() => undefined);
        void reader.closed.then(dispose).catch(() => {});
        return reader;
      } catch (error) {
        await dispose();
        throw error;
      }
    };
    if (config.connect === "on-demand") {
      const host = onDemandServer(
        config,
        control,
        attach,
        profiles,
        hint?.recent,
      );
      try {
        await host.server.connect(transport);
        socket.resume();
        if (!control.signal.aborted)
          await new Promise<void>((done) =>
            control.signal.addEventListener("abort", () => done(), {
              once: true,
            }),
          );
      } finally {
        await host.close();
      }
    } else {
      const reader = await attach();
      try {
        await reader.server.connect(transport);
        socket.resume();
        await reader.closed;
      } finally {
        stop();
        await reader.closed;
      }
    }
  } catch (error) {
    if (!control.signal.aborted) {
      console.error(
        error instanceof PairingRejected
          ? error.message
          : "Helsinki read-only pairing unavailable. Check server support, machine approval and protected storage.",
      );
      if (!socket) process.exitCode = 1;
    }
  } finally {
    stop();
  }
}
