import {suggestionKey, type ViewSuggestion} from "../layout/protocol";
import { typingTool } from "./typing-tool";
import { imageInput, uploadImage } from "./image-upload";
import { richFields, richBody, existingImage } from "./rich-message";
import type { Message } from "../model";
import type { Conversations } from "./conversations";
import { SessionFailure } from "./session-cache";
import { attachSpell } from "../chat/spells";
import { effectFields } from "./message-effect";
import { randomUUID } from "node:crypto";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { agentLabel } from "../chat/agent";
import { encodeChatEvents } from "../chat/codec";
import { eventDraft, type AttributeValue } from "../chat/schema";
import type { ReadGrant } from "./delegated";
import type { SendReceipts } from "./receipt-store";
import { Outbox } from "./outbox";

const input = z.strictObject({
  request_id: z.string().regex(agentLabel),
  thread_root: z.uuid().optional(),
  ...effectFields,
  ...richFields,
  body: z
    .string()
    .min(1)
    .max(8192)
    .refine((v) => !!v.trim() && !/[\uD800-\uDFFF]/u.test(v)),
});

type Slot = {
  upload?: (
    input: z.infer<typeof imageInput>,
    signal: AbortSignal,
  ) => Promise<string>;
  send?: (
    message: z.infer<typeof input> & { view?: ViewSuggestion; widgetChannel?: string; widgetParent?: string },
    signal: AbortSignal,
    artifact?: import("../chat/schema").Attachment,
  ) => ReturnType<Outbox["enqueue"]>;
};
const slots = new WeakMap<McpServer, Slot>();
export function prepareOwnerMessage(server: McpServer) {
  const prior = slots.get(server);
  if (prior) return prior;
  const slot: Slot = {};
  slots.set(server, slot);
  server.registerTool(
    "upload_owner_image",
    {
      description:
        "Upload one PNG, JPEG, GIF or WebP up to 512 KiB to the retained owner DM when the server advertises topic assets. Returns image_id for send_owner_dm. Never retry an uncertain upload.",
      inputSchema: imageInput,
      annotations: { readOnlyHint: false },
    },
    async (input, { signal }) => {
      try {
        if (!slot.upload) throw Error();
        const image_id = await slot.upload(input, signal);
        return {
          structuredContent: { image_id },
          content: [{ type: "text", text: JSON.stringify({ image_id }) }],
        };
      } catch {
        return {
          isError: true,
          content: [
            {
              type: "text",
              text: "Image upload unavailable or unconfirmed. Verify the server supports bound topic assets. Do not retry.",
            },
          ],
        };
      }
    },
  );
  server.registerTool(
    "send_owner_dm",
    {
      description:
        "Send one private message to this approved agent's owner only. No public fallback. Requires an attached agent and server support. Pass the originating thread_root for a threaded reply. Use a unique request_id. Check an uncertain send after restart with get_send_receipts on the owner conversation.",
      inputSchema: input,
      annotations: { readOnlyHint: false, destructiveHint: false },
    },
    async (message, { signal }) => {
      try {
        if (!slot.send) throw Error();
        const [receipt] = await slot.send(message, signal);
        if (receipt.status === "not_sent") {
          const action = receipt.reason
            ? new SessionFailure(receipt.reason).message
            : "No unique private conversation. Ask the owner to open this agent’s private DM in Agents. No message was sent.";
          return {
            structuredContent: {
              receipt,
              action,
              reason: receipt.reason ?? "owner_pair_unavailable",
            },
            content: [{ type: "text", text: action }],
          };
        }
        return {
          structuredContent: { receipt },
          content: [{ type: "text", text: JSON.stringify(receipt) }],
        };
      } catch {
        return {
          isError: true,
          content: [
            {
              type: "text",
              text: "Owner message unavailable. Check the connection, server support and private conversation. Never send it to a public channel.",
            },
          ],
        };
      }
    },
  );
  return slot;
}

export function attachOwnerMessage(
  server: McpServer,
  grant: ReadGrant,
  life: AbortSignal,
  valid: () => boolean,
  conversations: Conversations,
  writer: import("./bound-access").BoundAccess,
  rows: (channel: string) => readonly Message[],
  typingEnabled = false,
  receipts?: SendReceipts,
) {
  const slot = prepareOwnerMessage(server);
  if (typingEnabled) typingTool(server).owner = (id) => {
    const target = conversations.owner();
    if (!target || target.channel !== id) return;
    const active = () => valid() && !life.aborted && conversations.owner() === target;
    if (!active()) throw Error();
    const scope = {workspaceId: grant.catalog, channelId: id};
    return {scope, actor: grant.persona, send: async (event, signal) => {
      const result = await writer.send({ requestId: event.event_id, bytes: encodeChatEvents([event], scope),
        rows: 1, signal: AbortSignal.any([signal, life]), active });
      return result === true;
    }};
  };
  const uploads = new Map<
    string,
    { channel: string; file: import("../chat/schema").Attachment }
  >();
  let uploading = false;
  slot.upload = async (input, request) => {
    if (uploading) throw Error("Upload busy");
    uploading = true;
    try {
      const signal = AbortSignal.any([
        request,
        life,
        AbortSignal.timeout(60000),
      ]);
      await conversations.waitForDiscovery();
      const target = conversations.owner();
      if (!valid() || !target || signal.aborted)
        throw Error("Owner unavailable");
      const { control, active } = await writer.assetControl(signal);
      const file = await uploadImage(
        input,
        grant.catalog,
        control,
        () => valid() && conversations.owner() === target && active(),
        signal,
      );
      if (uploads.size >= 32) uploads.delete(uploads.keys().next().value!);
      uploads.set(file.attachment_id, { channel: target.channel, file });
      return file.attachment_id;
    } finally {
      uploading = false;
    }
  };
  const outbox = new Outbox(async (channel, target, events, signal) => {
    if (!valid() || signal.aborted) return { reason: "session_unavailable" };
    if (conversations.owner() !== target || events.some(e => e.channel_id !== channel))
      return { reason: "owner_pair_unavailable" };
    const active = () => valid() && conversations.owner() === target;
    return writer.send({
        requestId: events[0].event_id,
        bytes: encodeChatEvents(events, { workspaceId: grant.catalog, channelId: channel }),
        rows: events.length,
        signal,
        active,
    });
  }, 1, receipts); // Private sends are independent single-message calls.
  let stamp = 0n;
  slot.send = async (message, signal, artifact) => {
    if (!valid() || signal.aborted) throw Error();
    await conversations.waitForDiscovery();
    if (!valid() || signal.aborted) throw Error();
    const target = conversations.owner();
    if (!target) {
      const status = conversations.status();
      const reason = status === "discovering" || status === "ready" ? "session_unavailable" : status;
      const event_id = randomUUID();
      return [{
        status: "not_sent",
        reason,
        code: reason,
        request_id: message.request_id,
        message_id: randomUUID(),
        event_id,
        batch_request_id: event_id,
      }];
    }
    if (message.widgetChannel && target.channel !== message.widgetChannel)
      throw Error("Owner conversation changed");
    const thread = message.thread_root ?? message.widgetParent;
    const channel = conversations.owner()?.channel;
    if (message.thread_root && (!channel || !rows(channel).some(row =>
      row.channel_id === channel && !row.deleted &&
      (row.reply_to === message.thread_root || (!row.reply_to && row.message_id === message.thread_root)))))
      throw Error("Unknown thread in owner conversation");
    const result = await outbox.enqueue(
      target.channel,
      target,
      [message],
      signal,
      ({ request_id }) => {
        const now = BigInt(Date.now()) * 1000n;
        stamp = now > stamp ? now : stamp + 1n;
        const attributes = attachSpell(
          new Map<string, AttributeValue>(),
          message.effect ?? message.spell,
        );
        if (message.view) attributes.set(suggestionKey, {
          kind:5,json:JSON.stringify(message.view),text:null,number:null,integer:null,boolean:null
        });
        for (const [key, text] of Object.entries({
          name: grant.handle,
          request_id,
          kind: "message",
        }))
          attributes.set("agent." + key, {
            kind: 1,
            text,
            number: null,
            integer: null,
            json: null,
            boolean: null,
          });
        return eventDraft({
          workspace_id: grant.catalog,
          channel_id: target.channel,
          actor_id: grant.persona,
          message_id: randomUUID(),
          event_id: randomUUID(),
          event_type: "message.created",
          logical_clock: 1n,
          occurred_at: stamp,
          ...(artifact ? {body:message.body,body_format:"plain"} : richBody(message, "plain")),
          ...(message.widgetChannel && {channel_id: message.widgetChannel}),
          ...(thread && channel && {channel_id: channel, thread_root_id: thread, reply_to_id: thread}),
          attachments: (() => {
            if (artifact) return [artifact];
            if (!message.image_id) return [];
            const channel = conversations.owner()?.channel;
            if (!channel) throw Error("Owner unavailable");
            const ready = uploads.get(message.image_id);
            return ready?.channel === channel
              ? [ready.file]
              : existingImage(rows(channel), message.image_id);
          })(),
          attributes,
        });
      },
    );
    if (!valid() || conversations.owner() !== target) throw Error("Owner conversation changed");
    return result;
  };
  life.addEventListener(
    "abort",
    () => {
      slot.upload = undefined;
      uploads.clear();
      slot.send = undefined;
      outbox.close();
    },
    { once: true },
  );
}
