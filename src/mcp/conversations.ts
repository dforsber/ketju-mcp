import { z } from "zod";
import { starterId } from "../account/home";
import type { AuthorizedChatTopic } from "../chat/connection";
import type { ReadGrant } from "./delegated";
import { SessionFailure } from "./session-cache";

const entry = z.strictObject({
  role: z.enum(["primary", "owner", "read_only"]),
  channel: z
    .string()
    .uuid()
    .refine((id) => id === id.toLowerCase()),
  topic: z.number().int().positive().max(0xffffffff),
});
const entries = z.array(entry).min(2).max(3);
export const projection = z.union([
  entries,
  z.literal("provision"),
  z.literal("unavailable"),
]);
const reply = z.strictObject({
  session: z.string().uuid(),
  grant: z.string().uuid(),
  owner: z.string().uuid(),
  persona: z.string().uuid(),
  tenant: z.number().int().positive().safe(),
  catalog: z.string().uuid(),
  conversations: entries,
});
type Conversation = z.infer<typeof entry>;
type Role = Exclude<Conversation["role"], "primary">;
type Binding = Pick<Conversation, "channel" | "topic">;
export type Discover = (
  session: string,
  signal: AbortSignal,
) => Promise<unknown>;

export function validateConversations(
  grant: ReadGrant,
  session: string,
  until: number,
  raw: unknown,
) {
  const data = reply.safeParse(raw);
  if (
    !data.success ||
    data.data.session !== session ||
    (["grant", "owner", "persona", "tenant", "catalog"] as const).some(
      (k) => data.data[k] !== grant[k],
    )
  )
    throw Error("Invalid conversation authority");
  return checkEntries(grant, until, data.data.conversations);
}

export function checkEntries(
  grant: ReadGrant,
  until: number,
  rows: Conversation[],
) {
  const now = Date.now();
  const primary = rows.find((row) => row.role === "primary");
  const general = starterId(grant.catalog, "general");
  if (
    grant.audience ||
    until <= now ||
    until > grant.expires ||
    primary?.channel !== grant.channel ||
    primary.topic !== grant.topic ||
    !rows.some((row) => row.role === "owner") ||
    (["role", "channel", "topic"] as const).some(
      (k) => new Set(rows.map((r) => r[k])).size !== rows.length,
    ) ||
    rows.some(
      (row) =>
        (row.role === "read_only" && row.channel !== general) ||
        (row.role === "owner" && row.channel === general),
    )
  )
    throw Error("Invalid conversation binding");
  return rows;
}

export function retainedConversations(
  grant: ReadGrant,
  session: string,
  until: () => number,
  endpoint: string,
  initial: z.infer<typeof projection>,
  discover: Discover,
  signal: AbortSignal,
  apply: (topics: AuthorizedChatTopic[]) => void,
  reader: (target: Binding) => import("../stream/history").BoundReader,
) {
  const roles = new Map<string, Role>();
  let owner: Binding | undefined;
  let failure: SessionFailure["reason"] | undefined;
  const active = () => !signal.aborted && Date.now() < until();
  function topicFor(role: Role, binding: Binding): AuthorizedChatTopic {
    return {
      channel: {
        id: binding.channel,
        role: "reader",
        description: "",
        ...(role === "owner"
          ? {
              name: "Owner",
              kind: "direct" as const,
              visibility: "private" as const,
              members: [grant.owner, grant.persona],
            }
          : {
              name: "general",
              kind: "channel" as const,
              visibility: "public" as const,
            }),
      },
      endpoint,
      topicId: binding.topic,
      getBinding: reader(binding),
    };
  }
  async function load() {
    try {
      if (initial === "unavailable")
        throw new SessionFailure("owner_pair_unavailable");
      const rows =
        initial === "provision"
          ? validateConversations(
              grant,
              session,
              until(),
              await discover(session, signal),
            )
          : initial;
      if (!active()) throw Error();
      const topics: AuthorizedChatTopic[] = [];
      for (const role of ["owner", "read_only"] as const) {
        const row = rows.find((candidate) => candidate.role === role);
        if (!row) continue;
        if (role === "owner") owner = row;
        roles.set(row.channel, role);
        topics.push(topicFor(role, row));
      }
      apply(topics);
    } catch (error) {
      failure =
        error instanceof SessionFailure && [500, 502, 503, 504].includes(error.httpStatus ?? 0)
          ? "transport_unavailable"
          : error instanceof SessionFailure ? error.reason : "session_unavailable";
    }
  }
  let flight: Promise<void> | undefined;
  let loaded = false;
  return {
    roles: roles as ReadonlyMap<string, Role>,
    start() {
      if (!flight)
        flight = load().finally(() => {
          loaded = true;
        });
    },
    async waitForDiscovery() {
      await flight;
    },
    status: () => failure ?? (loaded ? "ready" : "discovering"),
    owner: () => (active() && !failure ? owner : undefined),
  };
}
export type Conversations = ReturnType<typeof retainedConversations>;
