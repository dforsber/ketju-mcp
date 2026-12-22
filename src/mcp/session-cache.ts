import { z } from "zod";
import { randomUUID } from "node:crypto";
import type { ReadGrant } from "./delegated";

export class SessionFailure extends Error {
  constructor(
    readonly reason:
      | "transport_unavailable"
      | "request_timeout"
      | "session_limit"
      | "permission_denied"
      | "pairing_required"
      | "invalid_grant"
      | "grant_expired"
      | "scope_mismatch"
      | "refresh_unconfirmed"
      | "conflict"
      | "protocol_error"
      | "slow_down"
      | "owner_pair_unavailable"
      | "unsupported_conversations"
      | "unauthorized"
      | "session_unavailable",
    readonly httpStatus?: number,
    readonly operation?: string,
  ) {
    super(
      {
        transport_unavailable: "Could not reach Helsinki.",
        request_timeout: "Helsinki did not respond before the request deadline.",
        session_limit: "The server's concurrent session limit was reached.",
        permission_denied: "The server denied this operation for the current grant.",
        pairing_required: "This profile has no saved machine credential.",
        invalid_grant: "The server rejected the saved grant. Review this machine in Agents.",
        grant_expired: "The machine grant expired. Review its expiry in Agents.",
        scope_mismatch: "The saved grant does not match the requested profile or conversation.",
        refresh_unconfirmed: "The credential refresh outcome is unknown. No credentials were resubmitted.",
        conflict: "The server reported a session conflict.",
        protocol_error: "The response did not match the negotiated protocol.",
        slow_down:
          "Request capacity reached. Keep the existing session and wait before another request.",
        owner_pair_unavailable:
          "The server could not confirm the private owner conversation. No message was sent.",
        unsupported_conversations:
          "The server rejected conversation discovery. Check server support.",
        unauthorized:
          "The server rejected this session. Check the existing machine and agent access before reconnecting.",
        session_unavailable:
          "Session status could not be confirmed. No new session was requested automatically.",
      }[reason],
    );
  }
}

// No bearer or message content. The server requires a new signed proof and
// validates the session, acquisition and current permission on every resume.
const record = z.strictObject({
  grant: z.string().uuid(),
  acquisition: z.uuidv4(),
  session: z.uuid({ version: "v5" }),
  until: z.number().int().safe().positive(),
  posting: z.uuidv4().optional(),
  ownerCursor: z
    .strictObject({
      owner: z.uuid(),
      tenant: z.int().positive(),
      persona: z.uuid(),
      catalog: z.uuid(),
      channel: z.uuid(),
      topic: z.int().positive(),
      message: z.uuid(),
    })
    .optional(),
});
type Record = z.infer<typeof record>;
export type SessionStore = {
  read(slot: number): Promise<string | null>;
  write(slot: number, value: string): Promise<void>;
};

// One process owns the user socket. Concurrent readers of the same grant
// reserve distinct slots. No profile lock is held for the life of a stream.
const slotsByGrant = new Map<string, { next: number; free: number[] }>();
export async function reserveSession(grant: ReadGrant, store: SessionStore) {
  const slots = slotsByGrant.get(grant.grant) ?? {
    next: 0,
    free: [] as number[],
  };
  slotsByGrant.set(grant.grant, slots);
  const slot = slots.free.pop() ?? slots.next++;
  function release() {
    slots.free.push(slot);
    if (slots.free.length === slots.next) slotsByGrant.delete(grant.grant);
  }
  let current: Record | undefined;
  let priorCursor: Record["ownerCursor"];
  let closed = false;
  let writing = Promise.resolve();
  try {
    const raw = await store.read(slot);
    const cached = raw ? record.parse(JSON.parse(raw)) : undefined;
    if (cached?.grant === grant.grant) priorCursor = cached.ownerCursor;
    if (
      cached &&
      cached.grant === grant.grant &&
      cached.until > Date.now() &&
      cached.until <= grant.expires
    )
      current = cached;
  } catch (error) {
    release();
    throw error;
  }
  const acquisition = current?.acquisition ?? randomUUID();
  // Posting approval and reads can finish concurrently. Merge inside the
  // serialized write, never against a stale copy of the other field.
  async function save(change: (previous?: Record) => Record) {
    if (closed) throw Error("Session closed");
    const update = writing.then(async () => {
      const next = change(current);
      if (next === current) return;
      await store.write(slot, JSON.stringify(record.parse(next)));
      current = next;
    });
    writing = update.catch(() => {});
    await update;
  }
  function modify(change: (previous: Record) => Record) {
    return save((previous) => {
      if (!previous) throw Error("Session missing");
      return change(previous);
    });
  }
  return {
    acquisition,
    get saved() {
      return current;
    },
    async bind(session: string, until: number) {
      if (current && (current.session !== session || until > current.until))
        throw Error("Session changed");
      if (current?.until === until) return;
      await save((previous) => ({
        ownerCursor: priorCursor,
        ...previous,
        grant: grant.grant,
        session,
        until,
        acquisition,
      }));
    },
    async posting(posting?: string) {
      await modify((previous) =>
        previous.posting === posting ? previous : { ...previous, posting },
      );
    },
    lastOwnerMessage(channel: string, topic: number) {
      const pos = current?.ownerCursor;
      if (
        pos &&
        pos.owner === grant.owner &&
        pos.tenant === grant.tenant &&
        pos.persona === grant.persona &&
        pos.catalog === grant.catalog &&
        pos.channel === channel &&
        pos.topic === topic
      )
        return pos.message;
    },
    async rememberOwnerMessage(
      channel: string,
      topic: number,
      message: string,
    ) {
      const { owner, persona, tenant, catalog } = grant;
      await modify((previous) => ({
        ...previous,
        ownerCursor: {
          owner,
          persona,
          tenant,
          catalog,
          channel,
          topic,
          message,
        },
      }));
    },
    async dispose() {
      if (closed) return;
      closed = true;
      try {
        await writing;
      } finally {
        release();
      }
    },
  };
}
