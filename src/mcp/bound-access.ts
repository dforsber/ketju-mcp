import {
  Http2TransportError,
  type Http2Connection,
} from "boilstream-consumer/native";
import { TemporaryCredentialError } from "boilstream-consumer";
import { retryAdmission } from "./admission-retry";
import { z } from "zod";
import {
  BoundWriteFailure,
  submitBoundArrow,
  type ArrowWrite,
} from "../stream/transport";
import type { ReadGrant } from "./delegated";
import { SessionFailure } from "./session-cache";

type Operation =
  | { op: "live"; conversations: boolean }
  | { op: "owner_send" }
  | { op: "post"; request: string };
export type SessionAuthority = {
  ownerSend?: boolean;
  owner(): string | undefined;
  bind(
    connection: Http2Connection,
    session: string,
    operation: Operation,
    signal: AbortSignal,
  ): Promise<unknown>;
};
type Destination = { channel: string; topic: number };
export type DestinationLookup = () => Destination | undefined;
export type AccessMode =
  "live" | "conversations" | "owner_send" | (() => string | undefined);
const receipt = z.strictObject({
  topic_assets: z.literal(true).optional(),
  grant: z.string().uuid(),
  session: z.string().uuid(),
  owner: z.string().uuid(),
  persona: z.string().uuid(),
  tenant: z.int().positive(),
  catalog: z.string().uuid(),
  channel: z.string().uuid(),
  topic: z.int().positive(),
  operation: z.enum(["ingest", "live"]),
  live: z
    .array(
      z.strictObject({
        channel: z.string().uuid(),
        topic: z.int().positive(),
        until: z.int().positive(),
      }),
    )
    .max(3),
  until: z.int().positive(),
});

// One binding per caller and operation. The SDK handle is shared, this state
// is private. A setup waiter never owns cancellation of sibling requests.
export function boundAccess(
  grant: ReadGrant,
  session: string,
  authority: SessionAuthority,
  connect: (origin: string) => Http2Connection,
  signal: AbortSignal,
  destination: DestinationLookup,
  operation: AccessMode,
) {
  const approval = typeof operation === "function" ? operation : undefined;
  const writable = operation === "owner_send" || !!approval;
  type Binding = {
    connection: Http2Connection;
    target: Destination;
    request?: string;
    until: number;
    proof: z.infer<typeof receipt>;
  };
  let binding: Binding | undefined;
  const authorized = (b: Binding) =>
    !signal.aborted &&
    b.target === destination() &&
    b.request === approval?.() &&
    b.connection.origin === authority.owner() &&
    Date.now() < grant.expires;
  const current = (b: Binding) =>
    b === binding && authorized(b) && Date.now() < b.until;
  const transientConnection = (error: unknown) =>
    error instanceof Http2TransportError &&
    [
      "connection_closed",
      "connection_retired",
      "connection_failed",
      "connection_timeout",
      "request_timeout",
      "stream_refused",
      "stream_closed",
      "stream_failed",
      "stream_aborted",
    ].includes(error.code);
  let pending:
    | {
        target: Destination;
        origin: string;
        request?: string;
        ready: Promise<Binding>;
      }
    | undefined;
  async function setup(): Promise<Binding> {
    const target = destination(),
      request = approval?.(),
      origin = authority.owner();
    if (signal.aborted || !target || !origin || (approval && !request))
      throw new SessionFailure("session_unavailable");
    if (Date.now() >= grant.expires) throw new SessionFailure("grant_expired");
    if (
      pending &&
      pending.target === target &&
      pending.origin === origin &&
      pending.request === request
    )
      return pending.ready;
    if (binding && current(binding)) {
      try {
        if (binding.connection === connect(origin)) return binding;
      } catch (error) {
        if (!transientConnection(error)) throw error;
      }
    }
    const op: Operation = request
      ? { op: "post", request }
      : operation === "owner_send"
        ? { op: "owner_send" }
        : { op: "live", conversations: operation === "conversations" };
    const setupSignal = AbortSignal.any([signal, AbortSignal.timeout(10000)]);
    const check = () => {
      setupSignal.throwIfAborted();
      if (
        destination() !== target ||
        approval?.() !== request ||
        authority.owner() !== origin
      )
        throw new SessionFailure("scope_mismatch");
      if (Date.now() >= grant.expires)
        throw new SessionFailure("grant_expired");
    };
    // Only the bodyless binding is retried. Obtain the current physical H2
    // connection on each attempt and share that setup among this caller's streams.
    const ready = retryAdmission(
      async () => {
        check();
        const connection = connect(origin);
        const raw = await authority.bind(connection, session, op, setupSignal);
        check();
        const parsed = receipt.safeParse(raw);
        if (!parsed.success)
          throw new SessionFailure("protocol_error", undefined, "bind");
        const proof = parsed.data;
        if (
          proof.operation !== (writable ? "ingest" : "live") ||
          proof.session !== session ||
          proof.channel !== target.channel ||
          proof.topic !== target.topic ||
          new Set(proof.live.map((r) => r.topic)).size !== proof.live.length ||
          new Set(proof.live.map((r) => r.channel)).size !==
            proof.live.length ||
          proof.until <= Date.now() ||
          proof.until > grant.expires ||
          (["grant", "catalog", "tenant", "persona", "owner"] as const).some(
            (k) => proof[k] !== grant[k],
          )
        )
          throw new SessionFailure("protocol_error");
        if (connect(origin) !== connection)
          throw new Http2TransportError("connection_retired");
        return { connection, target, request, until: proof.until, proof };
      },
      setupSignal,
      undefined,
      (error) =>
        transientConnection(error) ||
        (error instanceof SessionFailure &&
          error.operation === "bind" &&
          [500, 502, 503, 504].includes(error.httpStatus ?? 0)),
    );
    const flight = { target, origin, request, ready };
    pending = flight;
    flight.ready = ready
      .then((bound) => {
        if (pending !== flight) throw new SessionFailure("scope_mismatch");
        binding = bound;
        return bound;
      })
      .catch((error) => {
        if (setupSignal.aborted && !signal.aborted)
          throw new SessionFailure("request_timeout", undefined, "bind");
        if (transientConnection(error))
          throw new SessionFailure("transport_unavailable", undefined, "bind");
        throw error;
      })
      .finally(() => {
        if (pending === flight) pending = undefined;
      });
    return flight.ready;
  }
  return {
    reader(scope: Destination): import("../stream/history").BoundReader {
      return async ({ signal: dial, unauthorized }) => {
        if (unauthorized || dial.aborted)
          throw new SessionFailure("session_unavailable");
        const bound = await setup().catch((error) => {
          if (
            error instanceof SessionFailure &&
            (error.reason === "transport_unavailable" || error.reason === "request_timeout" ||
              (error.operation === "bind" && [500, 502, 503, 504].includes(error.httpStatus ?? 0)))
          )
            throw new TemporaryCredentialError();
          throw error;
        });
        const row = bound.proof.live.find(
          (r) => r.channel === scope.channel && r.topic === scope.topic,
        );
        if (
          !row ||
          row.until <= Date.now() ||
          row.until > grant.expires ||
          !current(bound) ||
          dial.aborted
        )
          throw new SessionFailure("session_unavailable");
        return { connection: bound.connection, session, topic: row.topic };
      };
    },
    prepare() {
      if (!authority.owner() || !destination() || (approval && !approval()))
        return;
      void setup().catch(() => {
        /* Reads have independent permission. */
      });
    },
    async assetControl(signal: AbortSignal) {
      if (!writable) throw new SessionFailure("session_unavailable");
      const bound = await setup(),
        proof = bound.proof;
      if (!proof.topic_assets || proof.operation !== "ingest")
        throw Error("Server has no bound asset grant");
      const active = () =>
        current(bound) && Date.now() < bound.until && !signal.aborted;
      const control = async (operation: Record<string, unknown>) => {
        if (!active()) throw new SessionFailure("session_unavailable");
        const response = await bound.connection.fetch(
          bound.connection.origin + "/h2/assets",
          {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-boilstream-session": session,
              "x-boilstream-topic": String(bound.target.topic),
            },
            body: JSON.stringify(operation),
            signal,
            credentials: "omit",
            redirect: "error",
            cache: "no-store",
          },
        );
        if (!response.ok || response.redirected) {
          await response.body?.cancel();
          throw Error("Asset operation unconfirmed");
        }
        return response.json();
      };
      return { control, active };
    },
    async send(input: ArrowWrite) {
      if (!writable) throw new SessionFailure("session_unavailable");
      let bound: Binding;
      try {
        bound = await setup();
      } catch (error) {
        // Nothing has been submitted. An authorization failure must never
        // downgrade a negotiated connection to another sending path.
        if (error instanceof SessionFailure) throw error;
        throw new SessionFailure("session_unavailable");
      }
      // Replacing a cached binding must not invalidate an independent ACK
      // in flight on the old connection. Still enforce its original scope.
      const active = () =>
        authorized(bound) && input.active() && Date.now() < bound.until;
      if (binding !== bound || !active() || input.signal.aborted)
        throw new SessionFailure("session_unavailable");
      try {
        return await submitBoundArrow(
          bound.connection,
          session,
          bound.target.topic,
          {
            ...input,
            signal: AbortSignal.any([signal, input.signal]),
            active,
          },
        );
      } catch (error) {
        // An explicit binding miss repairs only this writer. Sibling failures
        // share its replacement. Never pass message bytes into recovery.
        if (
          error instanceof BoundWriteFailure &&
          error.failure === "http" &&
          (error.status === 401 ||
            error.status === 403 ||
            error.status === 421) &&
          binding === bound
        ) {
          binding = undefined;
          if (error.denial === "binding_required" && authorized(bound)) {
            void setup().catch(() => {
              /* A later request can bind again. */
            });
          }
        }
        throw error;
      }
    },
  };
}
export type BoundAccess = ReturnType<typeof boundAccess>;
