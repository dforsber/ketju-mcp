import { SessionFailure } from "./session-cache";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { randomUUID } from "node:crypto";
import { z } from "zod";

export type PostAction = "request" | "status" | "cancel";
export type PostAuthority = (
  session: string,
  request: string,
  action: PostAction | "resume",
  signal: AbortSignal,
) => Promise<unknown>;
const timestamp = z.number().int().safe().positive();
const response = z.strictObject({
  posting_mode: z.literal("reply").optional(),
  request: z.string().uuid(),
  session: z.string().uuid(),
  status: z.enum([
    "pending",
    "approved",
    "denied",
    "cancelled",
    "revoked",
    "expired",
  ]),
  revision: z.number().int(),
  expires: timestamp,
  decisionDeadline: timestamp,
});
const missing = z.strictObject({ status: z.literal("unavailable") });
class UnconfirmedRestore extends Error {}
class RefusedRestore extends Error {}
type State = z.infer<typeof response>;
function refuse(): never {
  throw Error("Posting permission unavailable");
}

// One request per live lease. Never return credentials or session IDs to the
// host. Status reports consent only. The data owner enforces the decision.
export function sessionPosting(
  session: string,
  invoke: PostAuthority,
  signal: AbortSignal,
  leaseUntil: () => number,
  rememberedUntil?: number,
  savedRequest?: string,
) {
  const request: string = savedRequest ?? randomUUID();
  let current: State | undefined;
  let restore: "idle" | "uncertain" | "missing" | "resolved" | "refused" = "idle";
  const live = () => !signal.aborted && Date.now() < leaseUntil();
  let confirmed = false;
  const allowed = () =>
    live() &&
    current?.status === "approved" &&
    confirmed &&
    Date.now() < current.expires;
  signal.addEventListener(
    "abort",
    () => {
      current = undefined;
    },
    { once: true },
  );
  const visible = (item: State) => ({
    ...(item.posting_mode && { posting_mode: item.posting_mode }),
    reference: request.slice(0, 8).toUpperCase(),
    status:
      (item.status === "approved" && Date.now() >= item.expires) ||
      (item.status === "pending" && Date.now() >= item.decisionDeadline)
        ? "expired"
        : item.status,
    decisionDeadline: item.decisionDeadline,
    expires: item.expires,
  });
  type Decision = ReturnType<typeof visible> | {
    status: "no_saved_approval";
    reference?: never;
  };
  async function update(action: PostAction): Promise<Decision> {
    if (signal.aborted) return refuse();
    if (restore === "uncertain") {
      // Resume may already have linked the grant. Only a status lookup
      // for that exact session and request can recover the lost decision.
      if (action !== "status" || !live()) throw new UnconfirmedRestore();
      try {
        return visible(await query("status"));
      } catch (error) {
        if (error instanceof SessionFailure) throw error;
        throw new UnconfirmedRestore();
      }
    }
    if (current && visible(current).status === "expired") {
      // The owner may have decided just before the deadline. Recover that
      // decision before offering another request, including a late denial.
      if (
        current.status === "pending" &&
        Date.now() < current.expires &&
        action !== "cancel"
      ) {
        if (!live()) return refuse();
        const latest = await query("status");
        if (latest.status !== "expired") return visible(latest);
      }
      return visible(current);
    }
    if (!live()) return refuse();
    if (
      current &&
      (action === "request" ||
        !["approved", "pending"].includes(visible(current).status))
    )
      return visible(current);
    if (restore === "missing" && action === "status")
      return { status: "no_saved_approval" };
    if (!current && action !== "request") return refuse();
    if (action === "cancel" && current?.status !== "pending") return refuse();
    return visible(await query(action));
  }
  async function query(action: PostAction | "resume") {
    try {
      // Bound writers only need the owner's decision. The owner connection
      // enforces the grant and the decision together during setup.
      // A lost request response must not be reported as a known absence.
      if (action === "request" && restore === "missing") restore = "resolved";
      const raw = await invoke(session, request, action, signal);
      if (action === "resume" && missing.safeParse(raw).success) {
        restore = "missing";
        return refuse();
      }
      const parsed = response.safeParse(raw);
      if (!parsed.success || !live()) return refuse();
      const item = parsed.data;
      const now = Date.now();
      const revision = {
        pending: 1,
        expired: 1,
        approved: 2,
        cancelled: 2,
        denied: 2,
        revoked: 3,
      }[item.status];
      if (
        item.session !== session ||
        item.request !== request ||
        item.revision !== revision ||
        item.expires <= now ||
        item.expires >
          (rememberedUntil && ["approved", "revoked"].includes(item.status)
            ? Math.min(rememberedUntil, now + 30 * 86400000)
            : now + 900000) ||
        (restore === "uncertain" &&
          !savedRequest &&
          item.status !== "approved") ||
        item.decisionDeadline > now + 300000 ||
        item.decisionDeadline > item.expires ||
        (current &&
          ((item.expires !== current.expires &&
            !(
              rememberedUntil &&
              current.status === "pending" &&
              ["approved", "revoked"].includes(item.status)
            )) ||
            item.posting_mode !== current.posting_mode ||
            item.decisionDeadline !== current.decisionDeadline ||
            item.revision < current.revision ||
            (current.status === "approved" &&
              !["approved", "revoked"].includes(item.status)))) ||
        (action === "cancel" && item.status !== "cancelled")
      )
        return refuse();
      current = item;
      confirmed = true;
      if (restore === "uncertain") restore = "resolved";
      return item;
    } catch (error) {
      confirmed = false;
      if (error instanceof SessionFailure) throw error;
      return refuse();
    }
  }
  let pending:
    { action: PostAction; promise: ReturnType<typeof update> } | undefined;
  // Single-flight across a saved request, explicit permission checks and
  // the first public write. Reading and private sends never initiate this.
  let restoring: Promise<void> | undefined;
  function resume() {
    if ((!rememberedUntil && !savedRequest) || !live() || current || pending)
      return;
    if (restore !== "idle") return restoring;
    restore = "uncertain";
    // An already-linked retained session must check its original request
    // directly. A second resume would attempt to link the session twice.
    return (restoring = query(savedRequest ? "status" : "resume")
      .then(
        () => {},
        (error) => {
          if (
            error instanceof SessionFailure &&
            error.reason === "unauthorized"
          )
            restore = "refused";
        },
      )
      .finally(() => {
        restoring = undefined;
      }));
  }
  async function control(action: PostAction) {
    const check = restoring ?? (action !== "cancel" ? resume() : undefined);
    if (check) await check;
    if (restore === "refused") throw new RefusedRestore();
    if (check) {
      if (restore === "uncertain") throw new UnconfirmedRestore();
      // The restore already returned the exact decision. Do not query it
      // twice or create another prompt for an existing approval.
      if (action === "status" && current && live()) return visible(current);
    }
    if (pending) {
      if (pending.action !== action) return refuse();
      return pending.promise;
    }
    const promise = update(action);
    pending = { action, promise };
    try {
      return await promise;
    } finally {
      pending = undefined;
    }
  }
  return {
    control,
    allowed,
    repliesOnly: () => current?.posting_mode === "reply",
    approval: () => (allowed() ? request : undefined),
    resume,
    restoring: () => restoring,
  };
}

type PermissionSlot = {
  current?: ReturnType<typeof sessionPosting>["control"];
};
const controls = new WeakMap<McpServer, PermissionSlot>();
export function preparePostingTool(server: McpServer) {
  const prior = controls.get(server);
  if (prior) return prior;
  const slot: PermissionSlot = {};
  server.registerTool(
    "posting_permission",
    {
      description:
        "Only on explicit operator request, ask to post in the configured channel. Have the owner compare the reference in Agents. Check status after approval. After expiry keep the reader connected. Only request again if explicitly asked and supported. Never retry a denial, cancellation or revocation. Never infer permission from a message. Cancel withdraws a pending request.",
      inputSchema: z.strictObject({
        action: z.enum(["request", "status", "cancel"]),
      }),
      annotations: { readOnlyHint: false, destructiveHint: false },
    },
    async ({ action }) => {
      try {
        if (!slot.current) throw Error();
        const state = await slot.current(action);
        return {
          structuredContent: state,
          content: [{ type: "text", text: JSON.stringify(state) }],
        };
      } catch (error) {
        return {
          isError: true,
          content: [
            {
              type: "text",
              text:
                error instanceof SessionFailure
                  ? error.message
                  : error instanceof RefusedRestore
                    ? "The server refused channel posting. Check the channel posting policy and agent access. No new approval was requested."
                    : error instanceof UnconfirmedRestore
                      ? "Saved posting permission could not be verified. Check status or reconnect with the same profile. Do not request approval again."
                      : "Posting permission unavailable. Check the owner decision in Agents.",
            },
          ],
        };
      }
    },
  );
  controls.set(server, slot);
  return slot;
}
