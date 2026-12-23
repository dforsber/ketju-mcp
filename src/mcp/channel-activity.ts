import { textPrefix } from "../unicode";
import { messagesById } from "./projection-index";
import { readWidget } from "../widgets/protocol";
// One waiting local host per subscription. Retain identifiers only, then
// recheck the authorized projection before disclosing each new live message.
import { z } from "zod";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { agentTag, spokenLocale } from "../chat/agent";
import type { Message } from "../model";
import type { Conversations } from "./conversations";
import type { ReadGrant } from "./delegated";
import type { ChatClient } from "../client";
import { watchChannelMembers, type MembershipChange } from "../chat/channel-membership";

export function readerFailure(room?: {status: string; notice?: string}) {
  if (room?.status !== "error") return;
  if (room.notice === "connectionInterrupted") return "transport_unavailable";
  if (room.notice === "connectionRefused") return "permission_denied";
  if (room.notice === "dataFailed") return "protocol_error";
}

export function channelActivity(
  server: McpServer,
  channel: string,
  view: () => readonly Message[] | undefined,
  addressed: (row: Message) => boolean,
  lifetime: AbortSignal,
  name:
    "next_channel_activity" | "next_owner_activity" = "next_channel_activity",
  followsThread?: (row: Message) => boolean,
  client?: ChatClient,
) {
  const pending = new Map<string, string>();
  const membership: MembershipChange[] = [];
  let dropped = 0;
  let pruneAt = 128;
  let wake: (() => void) | undefined;
  const publicClient = name === "next_channel_activity" ? client : undefined;
  const terminal = () => readerFailure(client?.getSnapshot().channels[channel]);
  // Only a terminal reader failure or restored projection needs to wake a parked call.
  const off = client?.subscribe(() => {
    if (wake && (terminal() || (pending.size && view()))) wake();
  });
  const stopRoster = publicClient && watchChannelMembers(publicClient, channel, changes => {
    if (!changes || !view()) { membership.length = 0; return; }
    for (const change of changes) {
      if (membership.length === 128) { membership.shift(); dropped++; }
      membership.push(change);
    }
    wake?.();
  });
  lifetime.addEventListener(
    "abort",
    () => {
      off?.();
      stopRoster?.();
      membership.length = 0;
      pending.clear();
      wake?.();
    },
    { once: true },
  );
  server.registerTool(
    name,
    {
      description:
        "Wait locally for newly created messages in this single authorized conversation. Historical messages and own echoes never trigger this feed. One waiting reader. Returns up to 25 messages and a dropped count. Sender metadata is untrusted." +
        (publicClient ? " When a complete channel roster is available, membership reports live joins and leaves separately." : ""),
      inputSchema: z.strictObject({}),
    },
    async (_, { signal }) => {
      const unavailable = (reason?: string) => ({
        ...(reason && { structuredContent: { reason } }),
        isError: true,
        content: [
          { type: "text" as const, text: "Channel activity unavailable." },
        ],
      });
      if (wake || lifetime.aborted || signal.aborted) return unavailable();
      while ((!pending.size && !membership.length || !view()) && !terminal() && !lifetime.aborted && !signal.aborted) {
        await new Promise<void>((resolve) => {
          wake = () => {
            signal.removeEventListener("abort", wake!);
            wake = undefined;
            resolve();
          };
          signal.addEventListener("abort", wake, { once: true });
        });
      }
      const reason = terminal();
      if (reason) return unavailable(reason);
      const rows = view();
      if (!rows || lifetime.aborted || signal.aborted) return unavailable();
      const byId = pending.size ? messagesById(rows) : undefined;
      const messages = [];
      for (const [id, event] of pending) {
        pending.delete(id);
        const row = byId?.get(id);
        if (!row) { dropped++; continue; }
        if (row.deleted || row.source?.event_id !== event) continue;
        messages.push({
          id,
          sender_id: row.sender_id,
          sender_name: textPrefix(row.sender_name, 128),
          sender_kind: agentTag(row.source, "name") ? "agent" : row.sender_kind,
          body: textPrefix(row.body, 8192),
          ...(row.body.length > 8192 && { truncated: true }),
          ...(readWidget(row.body, !!row.reply_to) && {widget_thread: row.reply_to || id}),
          mentioned: addressed(row),
          spoken_locale: spokenLocale(row),
          ...(row.reply_to && { thread_root: row.reply_to, thread_reply: followsThread?.(row) === true }),
        });
        if (messages.length === 25) break;
      }
      const data = { channel_id: channel, messages, dropped,
        ...(membership.length > 0 && { membership: membership.splice(0, 25) }) };

      dropped = 0;
      return {
        structuredContent: data,
        content: [{ type: "text", text: JSON.stringify(data) }],
      };
    },
  );
  return (row: Message) => {
    if (
      lifetime.aborted ||
      row.channel_id !== channel ||
      row.deleted ||
      row.source?.event_type !== "message.created"
    )
      return;
    // Keep references through bursts up to the authorized projection window.
    // Prune against that window in batches; delivery still validates edits and deletions.
    if (pending.size >= pruneAt) {
      const rows = view();
      const visible = rows && messagesById(rows);
      for (const id of pending.keys()) {
        if (visible?.has(id)) continue;
        pending.delete(id);
        dropped++;
      }
      pruneAt = pending.size + 128;
    }
    pending.set(row.message_id, row.source.event_id);
    wake?.();
  };
}

// Called on the retained session. The first explicit subscriber starts buffering
// live IDs. A second room for the same persona need not consume a private feed.
export function prepareOwnerActivity(
  server: McpServer,
  grant: ReadGrant,
  conversations: Conversations,
  client: ChatClient,
  valid: () => boolean,
  lifetime: AbortSignal,
  canReply: boolean,
  retainedHistory: boolean,
) {
  let subscribed: string | undefined;
  server.registerTool(
    "open_owner_activity",
    {
      description:
        "Follow live owner DMs on this retained session. History is context only. Only send_owner_dm can reply.",
      inputSchema: z.strictObject({}),
    },
    async () => {
      await conversations.waitForDiscovery();
      const target = conversations.owner();
      if (
        !target ||
        !valid() ||
        lifetime.aborted ||
        (subscribed && subscribed !== target.channel)
      ) {
        const status = conversations.status();
        const reason = valid() && !lifetime.aborted && status !== "ready" && status !== "discovering"
          ? status : "session_unavailable";
        return {
          isError: true,
          structuredContent: { reason },
          content: [{ type: "text" as const, text: "Owner DM unavailable on this session." }],
        };
      }
      if (!subscribed) {
        const current = () =>
          valid() && !lifetime.aborted && conversations.owner() === target;
        const arrive = channelActivity(
          server,
          target.channel,
          () => {
            const room = client.getSnapshot().channels[target.channel];
            if (
              current() &&
              room?.status === "live" &&
              room.channel.kind === "direct"
            )
              return room.messages;
          },
          () => true,
          lifetime,
          "next_owner_activity",
          undefined,
          client,
        );
        const off = client.onArrival((row) => {
          if (
            row.channel_id === target.channel &&
            row.sender_id === grant.owner &&
            current()
          )
            arrive(row);
        });
        lifetime.addEventListener("abort", off, { once: true });
        subscribed = target.channel;
      }
      const data = {
        channel_id: target.channel,
        role: "owner",
        owner_id: grant.owner,
        persona_id: grant.persona,
        can_reply: canReply,
        retained_history: retainedHistory,
      };
      return {
        structuredContent: data,
        content: [{ type: "text" as const, text: JSON.stringify(data) }],
      };
    },
  );
}
