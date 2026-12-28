import { typingPolicyEnabled } from "../chat/typing-policy";
import { prepareOwnerActivity } from "./channel-activity";
import {
  boundAccess,
  type SessionAuthority,
  type DestinationLookup,
  type AccessMode,
} from "./bound-access";
import { attachOwnerMessage } from "./owner-message";
import { z } from "zod";
import { validateDeployment, type DataDeployment } from "../account/channels";
import { consumer } from "../account/directory-workspace";
import {
  checkEntries,
  projection,
  retainedConversations,
  type Discover,
} from "./conversations";
import {
  createTypedConnection,
  type AuthorizedChatTopic,
} from "../chat/connection";
import { ChatClient } from "../client";
import { attachMentions } from "./mentions";
import { recoveringReaders } from "../stream/recovery";
import {
  sessionPosting,
  preparePostingTool,
  type PostAuthority,
} from "./posting";
import {
  attachHistory,
  ownerReader,
  type OwnerHistory,
} from "./channel-history";
import { OwnerInbox } from "./owner-inbox";
import { assignmentTools, type ClaimAuthority } from "./claims";
import type { SendReceipts } from "./receipt-store";
import { agentServer } from "./server";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";

// A machine grant pins one primary resource and one dedicated principal.
// Existing resources arrive with the lease. Only a missing pair needs provisioning.
const uuid = z.string().uuid();
const positive = z.number().int().positive().safe();
export const readGrant = z
  .strictObject({
    issuer: z
      .string()
      .refine(
        (value) =>
          URL.canParse(value) &&
          new URL(value).protocol === "https:" &&
          new URL(value).origin === value,
      ),
    owner: uuid,
    persona: uuid,
    handle: z.string().regex(/^[a-z][a-z0-9_-]{0,30}$/),
    grant: uuid,
    tenant: positive,
    catalog: uuid,
    channel: uuid,
    topic: positive.max(0xffffffff),
    revision: positive,
    access: z.literal("read"),
    audience: z.literal("owner_dm").optional(),
    expires: positive,
  })
  .refine((value) => value.persona !== value.owner);
export type ReadGrant = z.infer<typeof readGrant>;
const receipt = z.strictObject({
  ...readGrant.shape,
  session: uuid,
  sessionUntil: positive,
  conversations: projection.optional(),
});
type LeaseOps = {
  producer: SessionAuthority;
  conversations?: Discover;
  remembered?: boolean;
  postingRequest?: string;
  posting?: PostAuthority;
  claims?: ClaimAuthority;
  history?: import("./channel-history").HistoryAuthority;
  ownerHistory?: OwnerHistory;
  original?: import("./original").OriginalAuthority;
  release: (session: string, signal: AbortSignal) => Promise<void>;
};

export function validateLease(
  grant: ReadGrant,
  value: unknown,
  session?: string,
) {
  const lease = receipt.parse(value);
  const now = Date.now();
  if (
    lease.sessionUntil > grant.expires ||
    lease.session[14] !== "5" ||
    lease.audience !== grant.audience ||
    Object.keys(grant).some(
      (key) => grant[key as keyof ReadGrant] !== lease[key as keyof ReadGrant],
    ) ||
    (session !== undefined && lease.session !== session) ||
    lease.sessionUntil <= now
  )
    throw Error("Delegated lease unavailable");
  if (lease.conversations && grant.audience)
    throw Error("Unexpected conversation access");
  if (Array.isArray(lease.conversations))
    checkEntries(grant, lease.sessionUntil, lease.conversations);
  return lease;
}

export function openDelegatedReader(
  expected: ReadGrant,
  initial: unknown,
  authority: LeaseOps,
  deployment: DataDeployment,
  connect: (
    origin: string,
  ) => import("boilstream-consumer/native").Http2Connection,
  signal: AbortSignal,
  connected?: McpServer,
  receipts?: SendReceipts,
) {
  signal.throwIfAborted();
  validateDeployment(deployment);
  const grant = readGrant.parse(expected);
  const lease = validateLease(grant, initial);
  const lifetime = new AbortController();
  const valid = () =>
    !lifetime.signal.aborted && Date.now() < lease.sessionUntil;
  const initialAccess = lease.conversations;
  if (initialAccess && !authority.conversations)
    throw Error("Unexpected conversation capability");
  const producer = authority.producer;
  if (!producer || !connect) throw Error("H2 connection required");
  const release = (session: string) =>
    authority.release(session, AbortSignal.timeout(4000));
  const posting =
    authority.posting &&
    sessionPosting(
      lease.session,
      authority.posting,
      lifetime.signal,
      () => lease.sessionUntil,
      authority.remembered ? grant.expires : undefined,
      authority.postingRequest,
    );
  const access = (target: DestinationLookup, op: AccessMode) =>
    boundAccess(
      grant,
      lease.session,
      producer,
      connect,
      lifetime.signal,
      target,
      op,
    );
  const primaryWriter = posting && access(() => grant, posting.approval);
  const conversationAccess = (owner: DestinationLookup) =>
    producer.ownerSend
      ? access(owner, "owner_send")
      : access(() => grant, "conversations");
  // Only a missing pair needs a separate primary bind while it is provisioned.
  const owner = Array.isArray(initialAccess)
    ? initialAccess.find((row) => row.role === "owner")
    : undefined;
  let ownerWriter = owner && conversationAccess(() => owner);
  let readPrimary = (ownerWriter ?? access(() => grant, "live")).reader(grant);
  const primary: AuthorizedChatTopic = {
    channel: {
      id: grant.channel,
      name: grant.audience ? "Owner" : grant.channel,
      kind: grant.audience ? "direct" : "channel",
      ...(grant.audience && {
        visibility: "private" as const,
        members: [grant.owner, grant.persona],
      }),
      role: posting ? "writer" : "reader",
      description: "",
    },
    topicId: grant.topic,
    endpoint: deployment.endpoint,
    submitBound: primaryWriter?.send,
    canSubmit: posting?.allowed,
    getBinding: (context) => readPrimary(context),
  };
  const typingEnabled = typingPolicyEnabled(process.env.KETJU_TYPING_WORKSPACES, grant.issuer, grant.catalog);
  const connection = createTypedConnection({
    workspaceId: grant.catalog,
    typingEvents: typingEnabled,
    person: {
      id: grant.persona,
      kind: "agent",
      name: grant.handle,
      initials: grant.handle.slice(0, 2).toUpperCase(),
    },
    environment: deployment.endpoint,
    allowedOrigins: deployment.allowedOrigins,
    liveOnly: true,
    topics: [primary],
  });
  const client = new ChatClient(
    connection,
    recoveringReaders(consumer, "delegated"),
  );
  let revision = 0;
  const conversations =
    initialAccess &&
    authority.conversations &&
    retainedConversations(
      grant,
      lease.session,
      () => lease.sessionUntil,
      deployment.endpoint,
      initialAccess,
      authority.conversations,
      lifetime.signal,
      (extra) => {
        // Keep the open stream. Future dials share the validated conversation
        // binding, including when the primary opened before provisioning.
        if (ownerWriter) readPrimary = ownerWriter.reader(grant);
        connection.replaceTopics([primary, ...extra]);
        const channels = connection.channels;
        client.applyWorkspace({
          revision: ++revision,
          channels,
          directory: channels,
          people: [],
          invitations: [],
          workspaceRole: "agent",
        });
      },
      (target) => (context) => {
        if (!ownerWriter) throw Error("Missing session binding");
        return ownerWriter.reader(target)(context);
      },
    );
  if (conversations && !ownerWriter)
    ownerWriter = conversationAccess(conversations.owner);
  // Only fully validated pages reach this hook. Local storage failure leaves
  // receipts uncertain and does not prevent the agent from reading its page.
  const observePage: import("./channel-history").ObservePage | undefined =
    receipts && (page => receipts.confirmHistory(page.channel_id, page.messages).catch(() => {}));
  let privateInbox: OwnerInbox | undefined;
  const server = agentServer(
    client,
    { name: grant.handle },
    new Map([[grant.channel, posting ? "write" : "read"]]),
    valid,
    posting
      ? {
          canPost: posting.allowed,
          repliesOnly: posting.repliesOnly,
          restoring: posting.restoring,
          restoreForSend: posting.resume,
        }
      : "delegated-read",
    connected,
    conversations,
    (channel) => {
      const owner = conversations?.owner();
      if (!authority.ownerHistory || !owner || channel !== owner.channel)
        return;
      const reader = ownerReader(
        grant,
        lease.session,
        authority.ownerHistory,
        owner,
        lease.sessionUntil,
      );
      privateInbox = new OwnerInbox(
        channel,
        reader,
        () => valid() && conversations?.owner() === owner,
        (id) => client.hasMessageEvidence(channel, id),
        observePage,
      );
      return privateInbox;
    },
    receipts,
    channel => conversations?.owner()?.channel === channel
      ? (producer.ownerSend ? ownerWriter : undefined)
      : channel === grant.channel ? primaryWriter : undefined,
  );
  if (conversations)
    prepareOwnerActivity(server, grant, conversations, client, valid, lifetime.signal, !!(producer.ownerSend && ownerWriter), !!authority.ownerHistory);
  if (conversations && producer.ownerSend && ownerWriter)
    attachOwnerMessage(
      server,
      grant,
      lifetime.signal,
      valid,
      conversations,
      ownerWriter,
      channel=>client.getSnapshot().channels[channel]?.messages ?? [],
      typingEnabled,
      receipts,
    );
  if (!grant.audience && (authority.history || authority.ownerHistory))
    attachHistory(
      server,
      grant,
      lease.session,
      authority.history,
      lifetime.signal,
      () => lease.sessionUntil,
      (channel, before) =>
        privateInbox?.channel === channel
          ? privateInbox.page(before)
          : undefined,
      observePage,
    );
  if (!grant.audience && authority.claims)
    assignmentTools(
      server,
      grant,
      lease.session,
      authority.claims,
      lifetime.signal,
      () => lease.sessionUntil,
      authority.original,
    );
  if (posting) {
    const slot = preparePostingTool(server);
    slot.current = async (action) => {
      const result = await posting.control(action);
      primaryWriter?.prepare();
      return result;
    };
    lifetime.signal.addEventListener(
      "abort",
      () => {
        slot.current = undefined;
      },
      { once: true },
    );
  }
  let deadline: ReturnType<typeof setTimeout>;
  let resolve!: () => void;
  const closed = new Promise<void>((finish) => {
    resolve = finish;
  });
  function stop() {
    if (lifetime.signal.aborted) return;
    lifetime.abort();
    signal.removeEventListener("abort", stop);
    clearTimeout(deadline);
    client.close();
    void Promise.allSettled([server.close(), release(lease.session)]).then(() =>
      resolve(),
    );
  }
  function schedule() {
    clearTimeout(deadline);
    const remaining = lease.sessionUntil - Date.now();
    deadline =
      remaining > 2147483647
        ? setTimeout(schedule, 2147483647)
        : setTimeout(stop, Math.max(0, remaining));
  }
  const onClose = server.server.onclose;
  server.server.onclose = () => {
    onClose?.();
    stop();
  };
  signal.addEventListener("abort", stop, { once: true });
  schedule();
  try {
    attachMentions(server, client, grant, valid, lifetime.signal);
    // Discovery advertises a server capability, not a posting decision.
    // Only an existing per-session request needs checking on attach.
    if (authority.postingRequest)
      void posting?.resume()?.then(() => primaryWriter?.prepare());
    client.observeAll();
    conversations?.start();
  } catch (e) {
    stop();
    throw e;
  }
  return { server, closed, valid };
}
