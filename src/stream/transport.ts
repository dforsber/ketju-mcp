import type { SnapshotConsumerOptions } from "boilstream-consumer";
export const maxSubscriptions = 1024;
export type TokenContext = Parameters<
  NonNullable<SnapshotConsumerOptions["getToken"]>
>[0];
export type Capability =
  | string
  | (((context?: TokenContext) => Promise<string>) & {
      current?(token: string): boolean;
      owner?(consume: boolean): string | undefined;
    });
export function ownerHint(
  token: Capability | undefined,
  allowed: ReadonlySet<string>,
  consume = true,
) {
  const owner =
    typeof token === "function" ? token.owner?.(consume) : undefined;
  return owner && allowed.has(owner) ? owner : undefined;
}
export function streamRouting(token: Capability, allowed: ReadonlySet<string>) {
  const initialOwner = ownerHint(token, allowed);
  return {
    allowedOrigins: [...allowed],
    ...(initialOwner ? { initialOwner } : {}),
  };
}
export type AuthorizedTopic = {
  endpoint: string;
  streamToken: Capability;
  ingestToken?: Capability;
  /** Local action deadline, checked before vending and again before POST. */
  canSubmit?: () => boolean;
};
const tokenPattern = /^(?:[a-f0-9]{64}|[a-f0-9]{128})$/i;
export const isCapability = (value: unknown): value is Capability =>
  typeof value === "function" ||
  (typeof value === "string" && tokenPattern.test(value));

export function trustedOwnerOrigins(origins: readonly string[]): Set<string> {
  const allowed = new Set(origins);
  if (
    !allowed.size ||
    allowed.size > 64 ||
    [...allowed].some((origin) => {
      try {
        const url = new URL(origin);
        return (
          url.protocol !== "https:" ||
          url.origin !== origin ||
          !!url.username ||
          !!url.password
        );
      } catch {
        return true;
      }
    })
  )
    throw Error("Explicit HTTPS owner origins required");
  return allowed;
}

export async function resolveCapability(
  value: Capability,
  active: () => boolean,
  context?: TokenContext,
): Promise<string> {
  if (!active()) throw Error("accessDenied");
  context?.signal.throwIfAborted();
  const result = typeof value === "function" ? await value(context) : value;
  context?.signal.throwIfAborted();
  if (typeof result !== "string" || !tokenPattern.test(result) || !active())
    throw Error("accessDenied");
  return result;
}

// The H2 pool holds a reader slot until the body is consumed or cancelled.
// A cleanup failure must never replace the original admission outcome.
export function discardResponse(response: Response) {
  void response.body?.cancel().catch(() => {});
}

// A discovery or refusal body is small. Cover headers AND body with one deadline.
// A stream body and an Arrow submission must never pass through this reader.
export async function metadata(response: Response, signal: AbortSignal) {
  if (!response.body) return response;
  const reader = response.body.getReader();
  const cancel = () => {
    void reader.cancel().catch(() => {});
  };
  signal.addEventListener("abort", cancel, { once: true });
  try {
    const buffer = new Uint8Array(4096);
    let length = 0;
    for (;;) {
      signal.throwIfAborted();
      const { done, value } = await reader.read();
      signal.throwIfAborted();
      if (done) break;
      if (length + value.byteLength > buffer.length) {
        cancel();
        return new Response(null, { status: 502 });
      }
      buffer.set(value, length);
      length += value.byteLength;
    }
    return new Response(buffer.subarray(0, length), {
      headers: response.headers,
      status: response.status,
    });
  } finally {
    signal.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}

type IngestAccess = {
  endpoint: string;
  allowed: ReadonlySet<string>;
  token: string;
  signal: AbortSignal;
  active: () => boolean;
};

function checkAccess(
  input: Pick<IngestAccess, "signal" | "active">,
  unread?: Response,
) {
  if (!input.signal.aborted && input.active()) return;
  if (unread) discardResponse(unread);
  input.signal.throwIfAborted();
  throw Error("accessDenied");
}

function validateAccess(input: IngestAccess) {
  checkAccess(input);
  if (!input.allowed.has(input.endpoint) || !tokenPattern.test(input.token))
    throw Error("Invalid authorized Arrow submission");
}

const ingestRequest = {
  redirect: "error",
  credentials: "omit",
  cache: "no-store",
} as const;

async function discoverOwner(input: IngestAccess, fetcher: typeof fetch) {
  const { endpoint, allowed, token, signal } = input;
  const response = await fetcher(endpoint + "/ingest/" + token, {
    ...ingestRequest,
    signal,
  });
  checkAccess(input, response);
  if (response.status !== 200 || response.redirected) {
    discardResponse(response);
    throw Error("The channel owner refused discovery. Nothing was sent.");
  }
  const route = await (
    await metadata(response, signal)
  )
    .json()
    .catch(() => undefined);
  checkAccess(input);
  if (
    route?.protocol !== "boilstream-http-ingest-route-v1" ||
    !allowed.has(route.endpoint)
  )
    throw Error("The channel owner is not trusted. Nothing was sent.");
  return route.endpoint as string;
}

// Use the same session fetcher and pool as the real POST. Omitting body
// entirely lets HTTP/2 end the stream on HEADERS, without a DATA frame.
export async function prepareIngest(
  input: IngestAccess,
  fetcher: typeof fetch,
  discovered: (owner: string) => void,
) {
  validateAccess(input);
  const owner = await discoverOwner(input, fetcher);
  checkAccess(input);
  discovered(owner);
  const response = await fetcher(owner + "/ingest/" + input.token, {
    ...ingestRequest,
    method: "POST",
    signal: input.signal,
    headers: { "content-type": "application/vnd.boilstream.ingest-prepare" },
  });
  discardResponse(response);
  checkAccess(input);
  return response.status === 204 && !response.redirected ? owner : undefined;
}

/** One submission, including on 421, capacity refusal and ambiguous ACK.
 * Only a later, independently requested send can discover a new owner. */
export async function submitArrowToOwner(
  input: IngestAccess &
    ArrowWrite & {
      route?: { owner?: string };
      discoveredOwner?: string;
    },
  fetcher: typeof fetch,
): Promise<boolean> {
  const { allowed, token, rows } = input;
  validateAccess(input);
  if (!input.requestId || !Number.isSafeInteger(rows) || rows < 1)
    throw Error("Invalid authorized Arrow submission");
  const route = input.route;
  const cached = route?.owner;
  let owner = input.discoveredOwner ?? cached;
  if (!owner || !allowed.has(owner))
    owner = await discoverOwner(input, fetcher);
  checkAccess(input);
  // Keep the hint available to sibling H2 streams. A late outcome must
  // never replace a different owner learned while this send was in flight.
  let accepted = false;
  try {
    accepted = await sendArrow(owner + "/ingest/" + token, input, fetcher);
    return accepted;
  } finally {
    if (route && route.owner === cached)
      route.owner = accepted ? owner : undefined;
  }
}

export type ArrowWrite = Pick<IngestAccess, "signal" | "active"> & {
  requestId: string;
  bytes: Uint8Array;
  rows: number;
};

// Only fixed protocol reasons are safe to expose. Error bodies may contain
// credentials or message content. Limit both the bytes and time spent on a 403.
const denials = new Map([
  ["Producer binding required", "binding_required"],
  ["Producer binding expired", "binding_expired"],
  ["Message write not permitted", "message_write_denied"],
  ["Topic access denied", "topic_denied"],
] as const);
async function writeDenial(response: Response, signal: AbortSignal) {
  try {
    const limited = await metadata(response, AbortSignal.any([signal, AbortSignal.timeout(750)]));
    const data: unknown = await limited.json();
    if (!data || typeof data !== "object") return;
    const error = "error" in data ? data.error : undefined;
    const reason = "code" in data ? data.code : undefined;
    for (const [message, code] of denials) {
      if (error === message || error === code || reason === code) return code;
    }
  } catch {
    // The original HTTP status remains available on malformed or slow responses.
  }
}

export class BoundWriteFailure extends Error {
  constructor(
    readonly failure: "http" | "transport" | "invalid_receipt",
    readonly status?: number,
    readonly denial?: Awaited<ReturnType<typeof writeDenial>>,
  ) {
    super("Bound write unconfirmed");
  }
}

export async function submitBoundArrow(
  connection: import("boilstream-consumer/native").Http2Connection,
  session: string,
  topic: number,
  input: ArrowWrite,
) {
  checkAccess(input);
  try {
    return await sendArrow(
      connection.origin + "/h2/ingest",
      input,
      connection.fetch,
      {
        "x-boilstream-session": session,
        "x-boilstream-topic": String(topic),
      },
    );
  } catch (error) {
    if (error instanceof BoundWriteFailure) throw error;
    throw new BoundWriteFailure("transport");
  }
}

async function sendArrow(
  url: string,
  input: ArrowWrite,
  fetcher: typeof fetch,
  scope?: Record<string, string>,
) {
  const { signal, bytes, rows } = input;
  const response = await fetcher(url, {
    ...ingestRequest,
    method: "POST",
    signal,
    headers: {
      ...scope,
      "content-type": "application/vnd.apache.arrow.stream",
      "x-boilstream-request-id": input.requestId,
    },
    body: bytes as BodyInit,
  });
  checkAccess(input, response);
  if (!response.ok || response.redirected) {
    if (scope && response.status === 403 && !response.redirected) {
      throw new BoundWriteFailure("http", 403, await writeDenial(response, signal));
    }
    discardResponse(response);
    if (scope) throw new BoundWriteFailure("http", response.status);
    return false;
  }
  const result = await response.json().catch(() => undefined);
  checkAccess(input);
  const valid =
    result?.status === "success" &&
    result.rows === rows &&
    result.request_id === input.requestId &&
    typeof result.owner_instance === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(
      result.owner_instance,
    ) &&
    Number.isSafeInteger(result.remaining_ms) &&
    result.remaining_ms >= 0;
  if (!valid && scope)
    throw new BoundWriteFailure("invalid_receipt", response.status);
  return valid;
}
