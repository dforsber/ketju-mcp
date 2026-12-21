import { receipt } from "./ingest-receipt";
// Synthetic transport fixture, used only by tests. Production uses BoilStream.
import { tableFromArrays, tableFromIPC, tableToIPC } from "@uwdata/flechette";
import { createTypedConnection } from "../../src/chat/connection";
import { chatSchemaIPC, decodeChatEvents, encodeChatEvents } from "../../src/chat/codec";
import type { ChatEvent } from "../../src/chat/schema";
import { decodeDirectoryTable, directoryExtractionOptions, encodeDirectoryEvents, type DirectoryEvent, type DirectoryScope } from "../../src/directory/events";

const prefix = `l1.${"a".repeat(32)}.${"0".repeat(15)}1.${"0".repeat(15)}2.`;
const ready = prefix + "3.0000000000000000";
const pad = (n: number) => (n + 7) & ~7;
export function frame(
  kind: number,
  cursor = "",
  payload: Uint8Array = new Uint8Array(),
) {
  const encoded = new TextEncoder().encode(cursor);
  const bytes = new Uint8Array(16 + pad(encoded.length) + pad(payload.length));
  const view = new DataView(bytes.buffer);
  view.setUint32(0, 0x42534631);
  bytes[4] = kind;
  view.setUint16(6, encoded.length);
  view.setUint32(8, payload.length);
  bytes.set(encoded, 16);
  bytes.set(payload, 16 + pad(encoded.length));
  return bytes;
}
function replay(sequence: number) {
  const bytes = new Uint8Array(sequence ? 75 : 58),
    view = new DataView(bytes.buffer);
  view.setBigUint64(16, 1n);
  if (sequence) {
    view.setUint16(56, 1);
    view.setBigUint64(59, 1n);
    view.setBigUint64(67, BigInt(sequence));
  }
  return (
    "r1." +
    btoa(String.fromCharCode(...bytes))
      .replaceAll("+", "-")
      .replaceAll("/", "_")
      .replace(/=+$/, "")
  );
}
export function typedServerFixture(
  seed: ChatEvent[] = [],
  governed = false,
  channelIds = ["general", "research"],
  options: {
    origin?: string;
    wire?: { writable: boolean };
    workspaceId?: string;
    viewer?: "alice" | "bob";
    streamTokenLength?: 64 | 128;
    ingestTokenLength?: 64 | 128;
    directPeers?: ReadonlyMap<string, string>;
    onMessages?: (events: readonly ChatEvent[]) => Promise<void>;
    persistentHistory?: boolean;
    onLiveOpen?: (channel: string, offer: string | null) => void;
    directory?: {
      topicId: number;
      scope: DirectoryScope;
      rows: DirectoryEvent[];
      firstOpen?: boolean;
      publicCreation?: boolean;
    };
  } = {},
) {
  const origin = options.wire ? location.origin : options.origin ?? "https://typed-fixture.test";
  if (options.persistentHistory && !governed)
    throw Error("Governed fixture required");
  const workspaceId = options.workspaceId ?? "work",
    directory = options.directory;
  const directoryId = "__directory__";
  // Syntax fixtures only. Native server tests prove cryptographic admission.
  let nonce = 0;
  const opaque = (kind: string, length: number) => {
    const bytes = new Uint8Array(length);
    new DataView(bytes.buffer).setUint32(0, ++nonce);
    return (
      kind +
      "." +
      btoa(Array.from(bytes, (b) => String.fromCharCode(b)).join(""))
        .replaceAll("+", "-")
        .replaceAll("/", "_")
        .replace(/=+$/, "")
    );
  };
  const privateReady = opaque("g1i", 37);
  const cuts = new Map<string, { channel: string; sequence: number }>();
  const markers = new Map<string, { channel: string; sequence: number }>();
  const calls: { method: string; path: string }[] = [];
  const schema = chatSchemaIPC();
  const topicFor = (id: string, i: number, peer?: string, name = id) => ({
    topicId: i + 1,
    channel: {
      id,
      name,
      ...(peer && {
        kind: "direct" as const,
        members: ["alice", peer],
      }),
      description: peer ? "" : "Typed Arrow integration fixture",
      role: "writer" as const,
    },
    ...(options.wire && { canSubmit: () => !!options.wire?.writable }),
    endpoint: origin,
    streamToken: (i + 1)
      .toString(16)
      .padStart(options.streamTokenLength ?? 64, "0"),
    ingestToken: (i + 100)
      .toString(16)
      .padStart(options.ingestTokenLength ?? 64, "0"),
  });
  const topics = channelIds.map((id, i) =>
    topicFor(id, i, options.directPeers?.get(id)),
  );
  if (directory)
    topics.push({
      topicId: directory.topicId,
      channel: {
        id: directoryId,
        name: "directory",
        description: "Directory fixture",
        role: "writer",
      },
      endpoint: origin,
      streamToken: directory.topicId.toString(16).padStart(64, "0"),
      ingestToken: (directory.topicId + 99).toString(16).padStart(64, "0"),
    });
  const directoryFields = directory
    ? tableFromIPC(
        encodeDirectoryEvents(directory.rows.slice(0, 1), directory.scope),
      ).schema.fields
    : [];
  const directorySchema = directory
    ? tableToIPC(
        tableFromArrays(
          Object.fromEntries(directoryFields.map((f) => [f.name, []])),
          {
            types: Object.fromEntries(
              directoryFields.map((f) => [f.name, f.type]),
            ),
          },
        ),
        {},
      )!
    : schema;
  const failNext = new Set<string>();
  const streams = new Map<
    string,
    Map<ReadableStreamDefaultController<Uint8Array>, boolean>
  >();
  const rows = new Map(
    topics.map((t) => [
      t.channel.id,
      t.channel.id === directoryId
        ? directory!.firstOpen
          ? []
          : directory!.rows
        : seed.filter((e) => e.channel_id === t.channel.id),
    ]),
  );
  const sequences = new Map(
    topics.map((t) => [t.channel.id, rows.get(t.channel.id)!.length]),
  );
  let release: (() => void) | undefined;
  let waiting = false;
  let pageGate: Promise<void> | undefined;
  const publish = (channel: string, payload: Uint8Array) => {
    const sequence = sequences.get(channel)! + 1;
    sequences.set(channel, sequence);
    const marker = governed
      ? opaque("g1l", 37)
      : prefix + `0.${sequence.toString(16).padStart(16, "0")}`;
    if (governed) markers.set(marker, { channel, sequence });
    for (const [stream, live] of streams.get(channel) ?? []) {
      const cursor = live ? marker : opaque("g1r", 4438);
      if (!live) cuts.set(cursor, { channel, sequence });
      stream.enqueue(frame(4, cursor, payload));
    }
  };
  const push = (event: ChatEvent) => {
    const channel = event.channel_id!;
    const payload = encodeChatEvents([event], {
      workspaceId,
      channelId: channel,
    });
    (rows.get(channel)! as ChatEvent[]).push(event);
    publish(channel, payload);
  };
  const references = new WeakMap<
    Response,
    { session: string; sequence: number }
  >();
  let requestSequence = 0;
  const local = new Map<string, { events: ChatEvent[]; cut: string }>();
  const fetcher: typeof fetch = async (input, init) => {
    const url = new URL(String(input)),
      method = init?.method ?? "GET";
    calls.push({ method, path: url.pathname });
    if (url.origin !== origin) throw Error("Unexpected fixture authority");
    const headers = new Headers(init?.headers);
    const bound = url.pathname === "/h2/ingest" && method === "POST";
    const ingest = bound
      ? topics.find(
          (t) => t.topicId === Number(headers.get("x-boilstream-topic")),
        )
      : topics.find((t) => url.pathname === "/ingest/" + t.ingestToken);
    if (ingest && options.wire) {
      const kind = method === "GET" ? "route" : init?.body ? "send" : "prepare";
      performance.mark(kind + "-start");
      const response = await fetch(input, init);
      if (kind === "send") {
        const json = response.json.bind(response);
        response.json = async () => {
          const ack = await json();
          performance.mark("send-end");
          return ack;
        };
      } else performance.mark(kind + "-end");
      return response;
    }
    if (ingest) {
      if (
        ingest.channel.id === directoryId &&
        !directory?.firstOpen &&
        !directory?.publicCreation
      )
        return new Response(null, { status: 403 });
      if (method === "GET")
        return Response.json({
          protocol: "boilstream-http-ingest-route-v1",
          endpoint: origin,
        });
      if (
        ingest.channel.id === directoryId &&
        (directory?.firstOpen || directory?.publicCreation)
      ) {
        const payload = init!.body as Uint8Array;
        const events = decodeDirectoryTable(
          tableFromIPC(payload, directoryExtractionOptions),
          directory.scope,
        );
        if (events.length !== 1) throw Error("Expected one directory event");
        (rows.get(directoryId)! as DirectoryEvent[]).push(events[0]);
        publish(directoryId, payload);
        return receipt(init);
      }
      const events = decodeChatEvents(init!.body as Uint8Array, {
        workspaceId,
        channelId: ingest.channel.id,
      });
      if (options.onMessages) await options.onMessages(events);
      events.forEach(push);
      return receipt(init, events.length);
    }
    const token = headers.get("authorization")?.replace(/^Bearer /, "");
    const session = headers.get("x-boilstream-session");
    const topic = session
      ? url.pathname === "/stream/v3" &&
        !token &&
        topics.find(
          (t) => t.topicId === Number(headers.get("x-boilstream-topic")),
        )
      : topics.find((t) => t.streamToken === token);
    if (!topic) return new Response(null, { status: 401 });
    if (url.pathname === "/stream/owner")
      return Response.json({
        protocol: "boilstream-http-stream-route-v1",
        endpoint: origin,
      });
    if (url.pathname === "/stream/coverage" && governed && method === "POST") {
      const request = JSON.parse(String(init?.body));
      const cut = cuts.get(request.history);
      if (
        !cut ||
        cut.channel !== topic.channel.id ||
        !Array.isArray(request.live) ||
        request.live.length > 2048
      )
        return new Response(null, { status: 403 });
      const values = request.live.map((marker: string) => markers.get(marker));
      if (
        values.some(
          (value: { channel: string } | undefined) =>
            !value || value.channel !== cut.channel,
        )
      )
        return new Response(null, { status: 403 });
      return Response.json({
        covered: values.map(
          (value: { sequence: number }) => value.sequence <= cut.sequence,
        ),
      });
    }
    const live = url.pathname === "/stream/v3",
      channel = topic.channel.id;
    if (!live && url.pathname !== "/stream/snapshot")
      throw Error("Unexpected fixture path");
    if (!live && options.persistentHistory && channel !== directoryId)
      throw Error("Chat attempted a snapshot");
    if (live)
      options.onLiveOpen?.(channel, headers.get("x-boilstream-handover"));
    if (live && failNext.delete(channel))
      return new Response(null, { status: 503 });
    const requested = headers.get("Last-Event-ID");
    const resumed = requested
      ? (live ? markers : cuts).get(requested)
      : undefined;
    if (requested && (!resumed || resumed.channel !== channel))
      return new Response(null, { status: 403 });
    let controller: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({
      start(c) {
        controller = c;
        if (live) {
          const current = streams.get(channel) ?? new Map();
          current.set(c, true);
          streams.set(channel, current);
          c.enqueue(frame(8, governed ? privateReady : ready));
          c.enqueue(
            frame(1, "", channel === directoryId ? directorySchema : schema),
          );
        } else {
          c.enqueue(
            frame(
              1,
              requested ?? "",
              channel === directoryId ? directorySchema : schema,
            ),
          );
          const events = rows.get(channel)!;
          if (resumed) {
            const current = streams.get(channel) ?? new Map();
            current.set(c, false);
            streams.set(channel, current);
            for (let i = resumed.sequence; i < events.length; i++) {
              const cursor = opaque("g1r", 4438);
              cuts.set(cursor, { channel, sequence: i + 1 });
              c.enqueue(
                frame(
                  4,
                  cursor,
                  encodeChatEvents([events[i] as ChatEvent], {
                    workspaceId,
                    channelId: channel,
                  }),
                ),
              );
            }
            return;
          }
          if (options.persistentHistory && channel !== directoryId)
            throw Error("Unexpected full H2 snapshot");
          for (let i = 0; i < events.length; i += 100)
            c.enqueue(
              frame(
                2,
                "",
                channel === directoryId
                  ? encodeDirectoryEvents(
                      events.slice(i, i + 100) as DirectoryEvent[],
                      directory!.scope,
                    )
                  : encodeChatEvents(events.slice(i, i + 100) as ChatEvent[], {
                      workspaceId,
                      channelId: channel,
                    }),
              ),
            );
          const cut = governed
            ? opaque("g1r", 4438)
            : replay(sequences.get(channel)!);
          if (governed)
            cuts.set(cut, { channel, sequence: sequences.get(channel)! });
          c.enqueue(frame(3, cut));
        }
      },
      cancel() {
        streams.get(channel)?.delete(controller);
      },
    });
    const response = new Response(body, {
      headers: {
        "content-type": "application/vnd.boilstream.arrow-stream",
        "x-boilstream-stream-version": live ? "3" : "1",
        ...(governed
          ? { "x-boilstream-live-identity": privateReady }
          : !live
            ? { "x-boilstream-live-identity": ready }
            : {}),
      },
    });
    references.set(response, { session: "1", sequence: ++requestSequence });
    return response;
  };
  const connection = createTypedConnection(
    {
      prepareIngest: !!options.wire,
      workspaceId,
      ...(options.persistentHistory
        ? {
            history: (_topic: number, channel: string) => ({
              reference: (response: Response) => references.get(response),
              uploadAttachment: async (
                stream: { session: string; sequence: number },
                catalog: string,
                file: File,
              ) => {
                if (
                  catalog !== workspaceId ||
                  !stream.session ||
                  !stream.sequence ||
                  channel !== "general"
                )
                  throw Error("wrong scope");
                calls.push({ method: "UPLOAD", path: file.name });
                if (
                  !["shared.txt", "reply.txt"].includes(file.name) ||
                  (await file.text()) !== "verified payload"
                )
                  throw Error("private diagnostic detail");
                return file.name === "shared.txt"
                  ? "00000000-0000-4000-8000-000000000057"
                  : "00000000-0000-4000-8000-000000000058";
              },
              saveAttachment: async (
                _stream: unknown,
                file: ChatEvent["attachments"][number],
              ) => {
                calls.push({ method: "SAVE", path: file.attachment_id });
                throw Error("private diagnostic detail");
              },
              resume: async () => local.get(channel)?.cut,
              read: async (
                _stream: unknown,
                before?: { micros: string; message: string },
                _signal?: AbortSignal,
                after?: { micros: string; message: string },
                limit = 20,
              ) => {
                let saved = local.get(channel);
                if (channel === "general" && pageGate) {
                  waiting = true;
                  await pageGate;
                  waiting = false;
                }
                if (!saved || (!before && !after)) {
                  const cut = opaque("g1r", 4438);
                  cuts.set(cut, { channel, sequence: sequences.get(channel)! });
                  saved = {
                    events: [...rows.get(channel)!] as ChatEvent[],
                    cut,
                  };
                  local.set(channel, saved);
                }
                const creations = saved.events
                  .filter(
                    (event) =>
                      event.event_type === "message.created" &&
                      (!after ||
                        event.occurred_at > BigInt(after.micros) ||
                        (event.occurred_at === BigInt(after.micros) &&
                          event.message_id! > after.message)) &&
                      (!before ||
                        event.occurred_at < BigInt(before.micros) ||
                        (event.occurred_at === BigInt(before.micros) &&
                          event.message_id! < before.message)),
                  )
                  .sort((a, b) =>
                    a.occurred_at < b.occurred_at
                      ? -1
                      : a.occurred_at > b.occurred_at
                        ? 1
                        : a.message_id!.localeCompare(b.message_id!),
                  );
                const selected = after
                  ? creations.slice(0, limit)
                  : creations.slice(-limit);
                const ids = new Set(selected.map((event) => event.message_id));
                const events = saved.events.filter((event) =>
                  ids.has(event.message_id),
                );
                const table = tableFromIPC(
                  events.length
                    ? encodeChatEvents(events, {
                        workspaceId,
                        channelId: channel,
                      })
                    : schema,
                );
                const first = selected[0];
                table.schema.metadata = new Map([
                  ["agent_channels.view", `fixture-${channel}`],
                  [
                    "agent_channels.history",
                    JSON.stringify({
                      cut: saved.cut,
                      exhausted: !after && creations.length <= limit,
                      atLatest: after ? creations.length <= limit : !before,
                      oldest: first
                        ? {
                            micros: first.occurred_at.toString(),
                            message: first.message_id,
                          }
                        : null,
                    }),
                  ],
                ]);
                return tableToIPC(table, {})!;
              },
              append: async (
                _stream: unknown,
                bytes: Uint8Array,
                marker: string,
              ) => {
                const saved = local.get(channel);
                if (!saved || !marker.startsWith("g1l."))
                  throw Error("Invalid V3 append");
                // Append the live payload without advancing the verified page cut.
                const ids = new Set(saved.events.map((e) => e.event_id));
                const events = decodeChatEvents(bytes, {
                  workspaceId,
                  channelId: channel,
                });
                saved.events.push(
                  ...events.filter((e) => !ids.has(e.event_id)),
                );
                calls.push({ method: "CACHE", path: channel });
              },
            }),
          }
        : {}),
      person: {
        id: options.viewer ?? "alice",
        name: options.viewer === "bob" ? "Bob" : "Alice",
        initials: options.viewer === "bob" ? "BO" : "AL",
        kind: "human",
        avatarUrl: "/avatars/mika.svg",
      },
      profiles: [
        {
          id: options.viewer === "bob" ? "alice" : "bob",
          name: options.viewer === "bob" ? "Alice" : "Bob",
          initials: options.viewer === "bob" ? "AL" : "BO",
          kind: "human",
          avatarUrl: "/avatars/atlas.svg",
        },
      ],
      environment: "Typed transport fixture",
      allowedOrigins: [origin],
      topics,
    },
    fetcher,
  );
  return {
    connection,
    fetch: fetcher,
    calls,
    addDirect(id: string, peer: string, name: string) {
      if (rows.has(id) || directory) throw Error("Unexpected DM topic");
      const topic = topicFor(id, topics.length, peer, name);
      connection.replaceTopics([...topics, topic]);
      topics.push(topic);
      rows.set(id, []);
      sequences.set(id, 0);
    },
    holdBackfill() {
      pageGate = new Promise<void>((resolve) => {
        release = resolve;
      });
    },
    get waitingForBackfill() {
      return waiting;
    },
    releaseBackfill() {
      release?.();
      pageGate = undefined;
    },
    interruptWith503(channel: string) {
      failNext.add(channel);
      const group = streams.get(channel);
      for (const [stream, live] of group ?? []) {
        if (!live) continue;
        group?.delete(stream);
        stream.error(new TypeError("Stream interrupted"));
      }
    },
    refreshRequired(channel: string) {
      for (const [stream, live] of streams.get(channel) ?? [])
        if (live) stream.enqueue(frame(6));
    },
    heartbeat(channel: string) {
      for (const [stream, live] of streams.get(channel) ?? [])
        if (live) stream.enqueue(frame(5));
    },
    liveReaders(channel: string) {
      return Array.from(streams.get(channel)?.values() ?? []).filter(Boolean)
        .length;
    },
    push,
    close() {
      for (const group of streams.values()) {
        for (const stream of group.keys()) stream.close();
        group.clear();
      }
    },
  };
}
