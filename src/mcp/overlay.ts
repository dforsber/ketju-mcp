import { randomUUID } from "node:crypto";
import { createServer, type ServerResponse } from "node:http";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";

// One local preview per MCP session. A one-way stream, no browser commands,
// model-supplied URLs, scripts, file paths or DM messages.
export async function overlayPreview(html: Buffer) {
  const key = "/" + randomUUID() + "/";
  let host = "",
    listener: ServerResponse | undefined,
    last = -Infinity;
  const http = createServer((request, response) => {
    response.setHeader("Cache-Control", "no-store");
    response.setHeader("Referrer-Policy", "no-referrer");
    response.setHeader("X-Frame-Options", "DENY");
    response.setHeader(
      "Content-Security-Policy",
      "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; connect-src 'self'; base-uri 'none'; form-action 'none'",
    );
    if (
      request.method !== "GET" ||
      !host ||
      request.headers.host !== host ||
      (request.headers.origin && request.headers.origin !== "http://" + host)
    ) {
      response.writeHead(403).end();
      return;
    }
    if (request.url === key) {
      response
        .writeHead(200, { "Content-Type": "text/html; charset=utf-8" })
        .end(html);
      return;
    }
    if (
      request.url !== key + "events" ||
      request.headers.accept !== "text/event-stream"
    ) {
      response.writeHead(404).end();
      return;
    }
    listener?.end();
    listener = response;
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.write(": connected\n\n");
    response.once("close", () => {
      if (listener === response) listener = undefined;
    });
  });
  await new Promise<void>((resolve, reject) => {
    http.once("error", reject);
    http.listen(0, "127.0.0.1", resolve);
  });
  const at = http.address();
  if (!at || typeof at === "string") throw Error("preview");
  host = "127.0.0.1:" + at.port;
  http.unref();
  const close = () => {
    listener?.end();
    listener = undefined;
    http.close();
    http.closeAllConnections();
    clearTimeout(expiry);
  };
  const expiry = setTimeout(close, 30 * 60_000).unref();
  return {
    url: "http://" + host + key,
    close,
    active: () => http.listening,
    send(cue: string) {
      if (!listener || listener.destroyed || listener.writableEnded)
        return "not_connected";
      const now = performance.now();
      if (now - last < 800) return "rate_limited";
      last = now;
      listener.write("data: " + JSON.stringify(cue) + "\n\n");
      return "sent";
    },
  };
}
export function prepareOverlay(server: McpServer) {
  let preview: Promise<Awaited<ReturnType<typeof overlayPreview>>> | undefined;
  const previous = server.server.onclose;
  server.server.onclose = () => {
    void preview?.then(
      (p) => p.close(),
      () => {},
    );
    previous?.();
  };
  server.registerTool(
    "agent_overlay",
    {
      description:
        "Only on user request, open a private 30-minute local preview and show its URL to the user. After they enable agent cues, signal an expression or play a message effect. No remote delivery, audio or chat messages. Never post the URL.",
      inputSchema: z.strictObject({
        cue: z.enum([
          "open",
          "close",
          "Neutral",
          "Wants to speak",
          "Happy",
          "Sad",
          "Angry",
          "Scared",
          "Frustrated",
          "Busy",
          "Focused",
          "Agree",
          "Thanks",
          "Celebrate",
          "Funny",
          "Wow",
          "Done",
          "Love",
          "Great work",
        ]),
      }),
      annotations: { openWorldHint: false, destructiveHint: false },
    },
    async ({ cue }) => {
      try {
        if (cue === "open") {
          if (preview && !(await preview).active()) preview = undefined;
          preview ??= readFile(
            join(dirname(process.argv[1]), "channel-themes.html"),
          ).then(overlayPreview);
          return { content: [{ type: "text", text: (await preview).url }] };
        }
        const surface = await preview;
        if (cue === "close") {
          surface?.close();
          preview = undefined;
        }
        return {
          content: [
            {
              type: "text",
              text:
                cue === "close"
                  ? "closed"
                  : (surface?.send(cue) ?? "not_connected"),
            },
          ],
        };
      } catch {
        preview = undefined;
        return {
          isError: true,
          content: [
            {
              type: "text",
              text: "Local gallery unavailable. Build the gallery and MCP together.",
            },
          ],
        };
      }
    },
  );
}
