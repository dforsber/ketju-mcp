import { attachSpell } from "./spells";
import type { Channel, Person } from "../model";
import type { Connection } from "../transport";
import { encodeChatEvents } from "./codec";
import { eventDraft, type ChatEvent, type TopicScope } from "./schema";

import { prepareIngest, maxSubscriptions, trustedOwnerOrigins, isCapability, resolveCapability, submitArrowToOwner, ownerHint, streamRouting, type AuthorizedTopic, type TokenContext } from "../stream/transport";

type TopicAccess =
  | (AuthorizedTopic & { getBinding?: never })
  | {
      endpoint: string;
      getBinding: import("../stream/history").BoundReader;
      streamToken?: never;
      ingestToken?: never;
      canSubmit?: () => boolean;
    };
export type AuthorizedChatTopic = TopicAccess & {
  submitBound?: (
    write: import("../stream/transport").ArrowWrite,
  ) => Promise<boolean>;
  topicId: number;
  channel: Channel;
};
type TopicBinding = AuthorizedChatTopic & {
  lifetime: AbortController;
  route: {
    acknowledged: { owner?: string };
    preparation?: {
      cancel: AbortController;
      done: Promise<void>;
      take?: (token: string) => string | undefined;
    };
  };
};
export type TypedConnection = Connection & {
  /** Apply before the workspace snapshot. Restart returned subscribed IDs through
   * the existing SDK manager; display-only updates return no invalidations. */
  replaceTopics(next: readonly AuthorizedChatTopic[]): readonly string[];
};
/** Hydrated by the authenticated account/control-plane adapter. Capabilities are
 * not a substitute for publisher provenance; actor_id remains descriptive.
 */
export type TypedSession = {
  typingEvents?: boolean;
  workspaceId: string;
  person: Person;
  profiles?: Person[];
  environment: string;
  allowedOrigins: string[];
  topics: AuthorizedChatTopic[];
  /** Plain messages only for the public visitor composer. */
  textOnly?: boolean;
  liveOnly?: boolean;
  /** Opt in only on deployments supporting bodyless H2 preparation. */
  prepareIngest?: boolean;
  messageMutationWindowMs?: number;
  history?: (
    topic: number,
    channel: string,
    lifetime: AbortSignal,
  ) => import("./history").HistoryStore;
};
export function createTypedConnection(
  session: TypedSession,
  fetcher: typeof fetch = globalThis.fetch,
): TypedConnection {
  const allowed = trustedOwnerOrigins(session.allowedOrigins);
  const workspaceId = session.workspaceId,
    person = { ...session.person },
    actorId = person.id;
  if (!workspaceId || !person.id)
    throw Error("Invalid authorized topic session");
  let closed = false;
  let topics = new Map<string, TopicBinding>();
  // Validate the entire update before replacing bindings or aborting any stream.
  const prepareTopics = (next: readonly AuthorizedChatTopic[]) => {
    if (closed || next.length > maxSubscriptions)
      throw Error("Invalid authorized topic session");
    const result = new Map<string, TopicBinding>(),
      ids = new Set<number>();
    for (const t of next) {
      const old = topics.get(t.channel.id);
      if (
        !t.channel.id ||
        result.has(t.channel.id) ||
        ids.has(t.topicId) ||
        !Number.isInteger(t.topicId) ||
        t.topicId < 1 ||
        t.topicId > 0xffffffff ||
        (old && old.topicId !== t.topicId) ||
        !allowed.has(t.endpoint) ||
        (t.getBinding
          ? !session.liveOnly ||
            typeof t.getBinding !== "function" ||
            t.streamToken !== undefined ||
            t.ingestToken !== undefined
          : !isCapability(t.streamToken)) ||
        (t.ingestToken !== undefined && !isCapability(t.ingestToken))
      )
        throw Error("Invalid authorized topic session");
      ids.add(t.topicId);
      const unchanged =
        old &&
        old.endpoint === t.endpoint &&
        old.getBinding === t.getBinding &&
        old.streamToken === t.streamToken &&
        old.ingestToken === t.ingestToken &&
        old.submitBound === t.submitBound &&
        old.canSubmit === t.canSubmit &&
        old.channel.role === t.channel.role;
      // Display updates share the lifetime; authority/route changes close the old
      // transport. Caller-owned descriptors cannot mutate this retained binding.
      result.set(t.channel.id, {
        ...t,
        channel: Object.freeze({ ...t.channel }),
        lifetime: unchanged ? old.lifetime : new AbortController(),
        route: unchanged ? old.route : { acknowledged: {} },
      });
    }
    return result;
  };
  topics = prepareTopics(session.topics);
  const active = (topic: TopicBinding) =>
    !closed && !topic.lifetime.signal.aborted;
  const resolveToken = (
    value: AuthorizedTopic["streamToken"],
    topic: TopicBinding,
    context?: TokenContext,
  ) => resolveCapability(value, () => active(topic), context);
  const lookup = (channel: Channel) => {
    const topic = topics.get(channel.id);
    if (closed || !topic) throw Error("accessDenied");
    return topic;
  };
  const scope = (channel: Channel): TopicScope => ({
    workspaceId,
    channelId: lookup(channel).channel.id,
  });
  // Native/browser network errors can contain the complete request URL.
  const ingestFetch: typeof fetch = async (input, init) => {
    try {
      return await fetcher(input, init);
    } catch {
      init?.signal?.throwIfAborted();
      throw Error("Ingest transport unavailable");
    }
  };
  // A candidate belongs to one composition and one credential. It confers
  // no authority. The ordinary send resolves its own current access again.
  function prepareSend(id: string, signal: AbortSignal): Promise<void> {
    const topic = topics.get(id);
    if (
      !topic ||
      topic.channel.role === "reader" ||
      !topic.ingestToken ||
      !topic.canSubmit?.() ||
      !active(topic) ||
      signal.aborted ||
      topic.route.acknowledged.owner
    )
      return Promise.resolve();
    const { route, ingestToken, canSubmit } = topic;
    if (route.preparation) return route.preparation.done;
    const cancel = new AbortController();
    const scope = AbortSignal.any([
      signal,
      topic.lifetime.signal,
      cancel.signal,
    ]);
    const deadline = AbortSignal.any([scope, AbortSignal.timeout(3000)]);
    const attempt: NonNullable<TopicBinding["route"]["preparation"]> = {
      cancel,
      done: Promise.resolve(),
    };
    route.preparation = attempt;
    scope.addEventListener(
      "abort",
      () => {
        if (route.preparation === attempt) route.preparation = undefined;
        attempt.take = undefined;
      },
      { once: true },
    );
    const valid = () =>
      route.preparation === attempt &&
      !deadline.aborted &&
      active(topic) &&
      canSubmit();
    attempt.done = (async () => {
      const token = await resolveCapability(ingestToken, valid);
      // A fresh admitted route needs no speculative discovery or empty POST.
      if (ownerHint(ingestToken, allowed, false)) return;
      const current = () =>
        typeof ingestToken === "string" ||
        (ingestToken.current?.(token) ?? true);
      const owner = await prepareIngest(
        {
          endpoint: topic.endpoint,
          allowed,
          token,
          signal: deadline,
          active: () => valid() && current(),
        },
        ingestFetch,
        (destination) => {
          // A racing send can already use validated metadata. This is not a
          // successful preparation, and expires with the in-flight request.
          attempt.take = (value) =>
            value === token && valid() && current() ? destination : undefined;
        },
      );
      attempt.take = undefined;
      if (!owner || !valid() || !current()) return;
      const expires = performance.now() + 15000;
      attempt.take = (value) =>
        value === token && performance.now() < expires && current()
          ? owner
          : undefined;
      // Release the credential even if the user never sends this draft.
      const timer = setTimeout(() => {
        attempt.take = undefined;
      }, 15000);
      scope.addEventListener("abort", () => clearTimeout(timer), {
        once: true,
      });
    })().catch(() => {
      attempt.take = undefined; /* Never log credential-bearing fetch errors. */
    });
    return attempt.done;
  }
  const sendEvents = async (
    channel: Channel,
    events: readonly ChatEvent[],
    signal: AbortSignal,
  ) => {
    const topic = lookup(channel);
    if (
      topic.channel.role === "reader" ||
      (!topic.ingestToken && !topic.submitBound) ||
      (session.textOnly && (events.length !== 1 || events.some(event =>
        event.event_type !== "message.created" || event.body_format !== "plain" ||
        !event.body?.trim() || event.body.length > 4000 ||
        event.thread_root_id || event.reply_to_id || event.attributes.size ||
        event.attachments.length || event.mentions.length))) ||
      events.some((event) => event.actor_id !== actorId)
    )
      throw Error("accessDenied");
    signal = AbortSignal.any([signal, topic.lifetime.signal]);
    signal.throwIfAborted();
    // Bind the checked event to the original topic before the first await.
    // Callers may reuse the event or channel while a credential is pending.
    // The first event identifies this atomic group. Never regroup a retry.
    const requestId = events[0]?.event_id;
    const rows = events.length;
    const bytes = encodeChatEvents(events, {
      workspaceId,
      channelId: topic.channel.id,
    });
    const writable = () => active(topic) && (topic.canSubmit?.() ?? true);
    if (topic.submitBound) {
      if (!writable() || !requestId) throw Error("accessDenied");
      return topic.submitBound({
        bytes,
        rows,
        requestId,
        signal,
        active: writable,
      });
    }
    if (!topic.ingestToken) throw Error("accessDenied");
    const { route, ingestToken: provider } = topic;
    const attempt = route.preparation;
    // Do not wait for speculative vending, discovery, response or cleanup.
    const ingestToken = await resolveCapability(provider, writable);
    const current = () =>
      writable() &&
      (typeof provider === "string" ||
        (provider.current?.(ingestToken) ?? true));
    const owner = attempt?.take?.(ingestToken) ?? ownerHint(provider, allowed);
    // Detach before sending. Let any pending HTTP exchange finish without
    // resetting the stream. A late discovery cannot start a prepare POST.
    if (attempt && route.preparation === attempt) {
      route.preparation = undefined;
      void attempt.done.then(() => attempt.cancel.abort());
    }
    return submitArrowToOwner(
      {
        endpoint: topic.endpoint,
        route: route.acknowledged,
        discoveredOwner: owner,
        allowed,
        token: ingestToken,
        bytes,
        requestId,
        rows,
        signal,
        active: current,
      },
      ingestFetch,
    );
  };
  const sendEvent = (channel: Channel, event: ChatEvent, signal: AbortSignal) =>
    sendEvents(channel, [event], signal);
  const connection: TypedConnection = {
    typed: {
      ...(session.typingEvents && { typingEvents: true }),
      ...(session.prepareIngest && { prepareSend }),
      liveOnly: session.liveOnly,
      messageMutationWindowMs: session.messageMutationWindowMs,
      scope,
      sendEvent,
      sendEvents,
      ...(session.history
        ? {
            history: (channel: Channel) => {
              const topic = lookup(channel);
              return session.history!(
                topic.topicId,
                topic.channel.id,
                topic.lifetime.signal,
              );
            },
          }
        : {}),
    },
    person,
    profiles: [
      person,
      ...(session.profiles ?? []).filter((p) => p.id !== person.id),
    ],
    channels: [...topics.values()].map((t) => t.channel),
    environment: session.environment,
    configured: true,
    replaceTopics(next) {
      const replacement = prepareTopics(next);
      const invalidated: string[] = [];
      for (const [id, topic] of topics)
        if (replacement.get(id)?.lifetime !== topic.lifetime) {
          topic.lifetime.abort(Error("accessDenied"));
          if (replacement.has(id)) invalidated.push(id);
        }
      topics = replacement;
      connection.channels = [...topics.values()].map((t) => t.channel);
      return invalidated;
    },
    stream(channel) {
      const topic = lookup(channel);
      const url = topic.endpoint + "/stream/v3";
      if (topic.getBinding) {
        const getBinding = topic.getBinding;
        return {
          url,
          options: {
            ownerRouting: { allowedOrigins: [...allowed] },
            async getBinding(context) {
              if (!active(topic)) throw Error("accessDenied");
              const bound = await getBinding(context);
              if (!active(topic) || bound.topic !== topic.topicId)
                throw Error("accessDenied");
              return bound;
            },
          },
        };
      }
      const credential = topic.streamToken;
      return {
        url,
        options: {
          onTransportLost: () => {
            topic.route.preparation?.cancel.abort();
            topic.route.acknowledged = {};
          },
          fetch: (input, init) => {
            const signal =
              init?.signal ??
              (input instanceof Request ? input.signal : undefined);
            return fetcher(input, {
              ...init,
              signal: signal
                ? AbortSignal.any([signal, topic.lifetime.signal])
                : topic.lifetime.signal,
            });
          },
          getToken: (context) => resolveToken(credential, topic, context),
          ownerRouting: streamRouting(topic.streamToken, allowed),
        },
      };
    },
    async send(channel, row, signal, attachments = []) {
      if (row.channel_id !== channel.id) throw Error("accessDenied");
      if (session.textOnly && (attachments.length || row.spell || row.reply_to || row.also_in_channel === "true"))
        throw Error("accessDenied");
      const milliseconds = Date.parse(row.sent_at);
      if (!Number.isFinite(milliseconds))
        throw Error("Invalid message timestamp");
      return sendEvent(
        channel,
        eventDraft({
          event_id: crypto.randomUUID(),
          event_type: "message.created",
          workspace_id: workspaceId,
          channel_id: channel.id,
          actor_id: actorId,
          occurred_at: BigInt(milliseconds) * 1000n,
          logical_clock: 1n,
          message_id: row.message_id,
          body: row.body,
          mentions: session.textOnly ? [] : row.mentions ?? [],
          attachments,
          body_format: session.textOnly ? "plain" : "markdown-v1",
          thread_root_id: row.reply_to || null,
          reply_to_id: row.reply_to || null,
          attributes: attachSpell(
            row.also_in_channel === "true"
              ? new Map([
                  [
                    "chat.also_in_channel",
                    {
                      kind: 4,
                      boolean: true,
                      text: null,
                      integer: null,
                      number: null,
                      json: null,
                    },
                  ],
                ])
              : new Map(),
            row.spell,
          ),
        }),
        signal,
      );
    },
    close() {
      closed = true;
      for (const topic of topics.values())
        topic.lifetime.abort(Error("accessDenied"));
      topics.clear();
    },
  };
  return connection;
}
