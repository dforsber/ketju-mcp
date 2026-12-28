import { machineFetch } from "./tls";
import { retryAdmission } from "./admission-retry";
import { assignmentCredential, registrationGrant } from "../machines/registration";
import { TemporaryCredentialError } from "boilstream-consumer";
import lockfile from "proper-lockfile";
import { mkdir } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import * as oauth from "oauth4webapi";
import { z } from "zod";
import { setTimeout as sleep } from "node:timers/promises";
import { randomUUID } from "node:crypto";
import { localReference } from "./original";
import helsinki from "../account/helsinki.json";
import { readGrant, validateLease, type ReadGrant } from "./delegated";
import {
  reserveSession,
  SessionFailure,
  type SessionStore,
} from "./session-cache";

const issuer = helsinki.account;
const client: oauth.Client = { client_id: "agent-channels-mcp" };
const scope = "stream.read";
const identity = z.string().regex(/^[a-z][a-z0-9_-]{0,30}$/);
export { deviceConfig, type DeviceConfig } from "../account/machine-config";
import { legacyMachineChannel, machineChannel, type DeviceConfig } from "../account/machine-config";

export class PairingRejected extends Error {
  constructor(reason: "channel" | "request") {
    super(
      reason === "channel"
        ? "This server does not support this channel assignment. Select a channel enabled by the workspace owner."
        : "Helsinki rejected the pairing request before issuing a code. Check the profile and ask the workspace owner to verify agent read access for this channel before retrying.",
    );
  }
}
const challenge = z.strictObject({
  code: z.string(),
  verification: z.string(),
  fingerprint: z.string(),
  expires: z.number(),
});
export type Challenge = z.infer<typeof challenge>;
const saved = z.strictObject({
  grant: readGrant,
  refresh: z.string().min(32).max(2048),
  key: z.string().max(1024),
});
const assigned = saved.extend({ grant: z.union([readGrant, registrationGrant]) });
export type Vault = {
  exclusive<T>(run: () => Promise<T>): Promise<T>;
  getPassword(): Promise<string | null>;
  setPassword(value: string): Promise<void>;
  clearDisplay?(): Promise<void>;
  sessions?: SessionStore;
};
export function deviceVault(name: string, home = homedir(), lockName = name, pairing?: string) {
  const profile = identity.parse(name);
  // Additional profiles only read the immutable computer credential. Their
  // network operations must not queue behind another agent's profile lock.
  const lock = identity.parse(lockName);
  const dir = join(home, ".agent-channels", "locks");
  async function entry(purpose = "read-v1", account = profile) {
    const { AsyncEntry } = await import("@napi-rs/keyring");
    return new AsyncEntry(
      "com.boilstream.agent-channels.hel1." + purpose,
      account,
      { linux: { store: "secret-service" } },
    );
  }
  async function exclusive<T>(run: () => Promise<T>) {
    await mkdir(dir, { recursive: true, mode: 0o700 });
    const unlock = await lockfile.lock(join(dir, lock), {
      realpath: false,
      stale: 60000,
      retries: {
        retries: 5,
        minTimeout: 100,
        maxTimeout: 1000,
        randomize: true,
      },
    });
    try {
      return await run();
    } finally {
      await unlock();
    }
  }
  // The keyring has four unindexed slots. Track the high water mark above
  // those so forget() also removes sparse, concurrently allocated entries.
  const unindexedSlots = 4;
  async function slotCount() {
    const index = await entry("session-count-v1", lock);
    const raw = await index.getPassword();
    const count =
      raw === null
        ? unindexedSlots
        : z.number().int().min(unindexedSlots).parse(Number(raw));
    return { index, count };
  }
  return {
    exclusive,
    // Separate from the refresh credential. Only the operator's terminal
    // reads this short-lived display code. Never return it as tool output.
    async display(value: Challenge, target: DeviceConfig) {
      await (
        await entry("pending")
      ).setPassword(JSON.stringify({ value, target: binding(target) }));
    },
    async challenge(target: DeviceConfig) {
      const raw = await (await entry("pending")).getPassword();
      const saved = JSON.parse(raw ?? "null");
      if (saved?.target !== binding(target)) refuse();
      const item = challenge.parse(saved.value);
      if (
        item.verification !== issuer + "/chat/helsinki.html" ||
        !/^[A-F0-9]{8}$/.test(item.code) ||
        !/^[a-f0-9]{16}$/.test(item.fingerprint) ||
        item.expires <= Date.now() ||
        item.expires > Date.now() + 300000
      )
        refuse();
      return item;
    },
    async clearDisplay() {
      await (await entry("pending")).deleteCredential();
    },
    getPassword: async () => {
      if (pairing && process.platform === "linux") {
        const { AsyncEntry } = await import("@napi-rs/keyring");
        const credential = await assignmentCredential(pairing, profile, (service, account) =>
          new AsyncEntry(service, account, { linux: { store: "secret-service" } }).getPassword());
        if (credential !== null) return credential;
      }
      return (await entry()).getPassword();
    },
    setPassword: async (value: string) => (await entry()).setPassword(value),
    sessions: {
      read: async (slot: number) =>
        (await entry("session-v1." + slot, lock)).getPassword(),
      write: async (slot: number, value: string) => {
        const save = async () =>
          (await entry("session-v1." + slot, lock)).setPassword(value);
        if (slot < unindexedSlots) return save();
        await exclusive(async () => {
          const { index, count } = await slotCount();
          if (slot >= count) await index.setPassword(String(slot + 1));
          await save();
        });
      },
    },
    forget: () =>
      exclusive(async () => {
        const { index, count } = await slotCount();
        for (let slot = 0; slot < count; slot++) {
          const session = await entry("session-v1." + slot, lock);
          if (await session.getPassword()) await session.deleteCredential();
        }
        if (count > unindexedSlots) await index.deleteCredential();
        return (await entry()).deleteCredential();
      }),
  };
}

function binding(c: DeviceConfig) {
  return JSON.stringify([
    c.profile,
    c.owner,
    c.persona,
    c.handle,
    c.tenant,
    c.catalog,
    c.channel,
    ...(c.audience ? [c.audience] : []),
  ]);
}

function refuse(): never {
  throw Error("Delegated access unavailable");
}
function verifyScope(config: DeviceConfig, grant: ReadGrant) {
  if (
    grant.issuer !== issuer ||
    (config.computer && grant.grant !== config.computer.grant) ||
    grant.audience !== config.audience ||
    (config.owner !== undefined && config.owner !== grant.owner) ||
    (config.persona !== undefined && config.persona !== grant.persona) ||
    grant.handle !== config.handle ||
    grant.tenant !== config.tenant ||
    grant.catalog !== config.catalog ||
    grant.channel !== config.channel
  )
    throw new SessionFailure("scope_mismatch", undefined, "credential");
}
function verifyTarget(
  config: DeviceConfig,
  value: unknown,
  remembered: boolean,
) {
  const grant = readGrant.parse(value);
  if (grant.expires <= Date.now()) throw new SessionFailure("grant_expired",undefined,"credential");
  verifyScope(config, grant);
  if (grant.expires > Date.now() + (remembered ? 30 : 7) * 86400000)
    throw new SessionFailure("scope_mismatch", undefined, "credential");
  return grant;
}

async function signingKeys(key: string) {
  const algorithm = { name: "ECDSA", namedCurve: "P-256" };
  const jwk = JSON.parse(key);
  const privateKey = await crypto.subtle.importKey(
    "jwk",
    jwk,
    algorithm,
    false,
    ["sign"],
  );
  const publicKey = await crypto.subtle.importKey(
    "jwk",
    { kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y },
    algorithm,
    true,
    ["verify"],
  );
  return { privateKey, publicKey };
}

function admissionReason(status: number): SessionFailure["reason"] {
  if (status === 401) return "unauthorized";
  if (status === 403) return "permission_denied";
  if (status === 409) return "conflict";
  if (status === 429) return "slow_down";
  return status >= 500 ? "session_unavailable" : "protocol_error";
}

class LostResponse extends Error {}
function lostOrThrow(error: unknown): never {
  if (
    error instanceof TypeError ||
    (error instanceof DOMException && error.name === "TimeoutError")
  )
    throw new LostResponse("Session response unavailable");
  throw error;
}

// One fixed public issuer. Share only concurrent metadata reads (including
// their retry delay). Never share a login, token, or caller's cancellation.
type Discovery = {
  life: AbortController;
  reading: Promise<oauth.AuthorizationServer>;
  users: number;
};
const discoveries = new WeakMap<typeof fetch, Discovery>();
async function discover(
  transport: typeof fetch,
  signal: AbortSignal,
  load: (signal: AbortSignal) => Promise<oauth.AuthorizationServer>,
) {
  signal.throwIfAborted();
  let entry = discoveries.get(transport);
  if (!entry) {
    const life = new AbortController();
    const reading = load(life.signal).finally(() => {
      if (discoveries.get(transport)?.life === life) discoveries.delete(transport);
    });
    entry = { life, reading, users: 0 };
    discoveries.set(transport, entry);
  }
  entry.users++;
  let cancel: () => void;
  const cancelled = new Promise<never>((_, reject) => {
    cancel = () => reject(signal.reason);
    if (signal.aborted) cancel();
    else signal.addEventListener("abort", cancel, { once: true });
  });
  try {
    return await Promise.race([entry.reading, cancelled]);
  } finally {
    signal.removeEventListener("abort", cancel!);
    if (!--entry.users && discoveries.get(transport) === entry) {
      discoveries.delete(transport);
      entry.life.abort();
    }
  }
}

export async function deviceLogin(
  config: DeviceConfig,
  vault: Vault,
  signal: AbortSignal,
  display?: (request: Challenge) => void,
  transport: typeof fetch = machineFetch,
  resumeOrPair = false,
) {
  if (!machineChannel.safeParse(config.channel).success)
    throw new PairingRejected("channel");
  const pinnedFetch = async (
    input: string,
    init: oauth.CustomFetchOptions<string, oauth.ProtectedResourceRequestBody>,
  ) => {
    const url = new URL(String(input));
    if (
      url.origin !== issuer ||
      url.username ||
      url.password ||
      url.search ||
      url.hash
    )
      refuse();
    const body = init.body;
    if (
      body != null &&
      typeof body !== "string" &&
      !(body instanceof URLSearchParams)
    )
      refuse();
    const response = await transport(url.href, {
      ...init,
      body,
      credentials: "omit",
      cache: "no-store",
      redirect: "error",
    }).catch((error) => {
      if (
        url.pathname === "/auth/oauth/read-session" ||
        (url.pathname === "/auth/oauth/token" &&
          body instanceof URLSearchParams &&
          body.get("grant_type") === "refresh_token")
      )
        lostOrThrow(error);
      throw error;
    });
    if (response.redirected) refuse();
    return response;
  };
  const options = (life = signal, timeout = 10000) => ({
    [oauth.customFetch]: pinnedFetch,
    signal: AbortSignal.any([life, AbortSignal.timeout(timeout)]),
  });
  const as = await discover(transport, signal, async (shared) => {
    const discovery = await retryAdmission(async () => {
      const response = await oauth.discoveryRequest(new URL(issuer), {
        ...options(shared), algorithm: "oauth2",
      }).catch((e) => {
        shared.throwIfAborted();
        if (e instanceof TypeError || e?.name === "TimeoutError")
          throw new SessionFailure(e.name === "TimeoutError" ? "request_timeout" : "transport_unavailable", undefined, "discovery");
        throw e;
      });
      if (!response.ok) {
        await response.body?.cancel();
        throw new SessionFailure(admissionReason(response.status),response.status,"discovery");
      }
      return response;
    }, shared);
    return oauth.processDiscoveryResponse(new URL(issuer), discovery);
  });
  if (as.device_room_policies !== "assignment-v1" && !legacyMachineChannel.safeParse(config.channel).success)
    throw new PairingRejected("channel");
  if (
    as.device_grants !== "read-v1" ||
    as.device_session !== "retained-v1" ||
    as.device_h2_live !== "bound-v1" ||
    (config.computer && as.device_computers !== "scoped-v1") ||
    (config.audience !== undefined && as.device_direct !== "owner-v1") ||
    as.token_endpoint !== issuer + "/auth/oauth/token" ||
    as.device_authorization_endpoint !== issuer + "/auth/oauth/device"
  )
    refuse();
  const remembered = as.device_consent === "days-v1";
  return vault.exclusive(async () => {
    signal.throwIfAborted();
    const stored = await vault.getPassword();
    if (!display && stored === null) throw new SessionFailure("pairing_required", undefined, "credential");
    const schema = config.computer ? assigned : saved;
    let prior = stored === null ? undefined : schema.parse(JSON.parse(stored));
    if (display && prior && !resumeOrPair) {
      // Only operator --pair can replace an expired, matching original pairing.
      // Keep the Keychain entry intact until accept() validates the new grant.
      if (config.computer || !config.owner || !config.persona || prior.grant.expires > Date.now())
        throw Error("Profile already paired");
      verifyScope(config, readGrant.parse(prior.grant));
      prior = undefined;
    }
    // A selected computer authenticates with its original key. A missing
    // pairing must never start another code flow or overwrite the host key.
    const computer = config.computer;
    if (
      computer &&
      (!prior ||
        computer.grant === computer.pairing ||
        prior.grant.issuer !== issuer ||
        prior.grant.grant !== computer.pairing ||
        prior.grant.owner !== config.owner ||
        prior.grant.tenant !== config.tenant ||
        prior.grant.catalog !== config.catalog ||
        prior.grant.expires <= Date.now())
    )
      refuse();
    let grant =
      prior && !computer
        ? verifyTarget(config, readGrant.parse(prior.grant), remembered)
        : undefined;
    const key =
      prior?.key ??
      JSON.stringify(
        await crypto.subtle.exportKey(
          "jwk",
          (await oauth.generateKeyPair("ES256", { extractable: true }))
            .privateKey,
        ),
      );
    const keys = await signingKeys(key);
    const DPoP = oauth.DPoP(client, keys);
    let refresh = prior?.refresh;
    let access: string | undefined,
      until = 0;
    async function accept(value: oauth.TokenEndpointResponse) {
      signal.throwIfAborted();
      const next = verifyTarget(config, value.grant, remembered);
      if (
        value.token_type !== "dpop" ||
        value.scope !== scope ||
        !value.expires_in ||
        value.expires_in > 300 ||
        value.expires_in <= 5 ||
        !Number.isInteger(value.expires_in) ||
        (grant && JSON.stringify(grant) !== JSON.stringify(next))
      )
        refuse();
      if (
        computer &&
        (next.expires > prior!.grant.expires ||
          value.refresh_token !== undefined)
      )
        refuse();
      const future = value.refresh_token ?? refresh;
      if (!future) return refuse();
      if (refresh !== future)
        await vault.setPassword(
          JSON.stringify(saved.parse({ grant: next, key, refresh: future })),
        );
      grant = next;
      refresh = future;
      access = value.access_token;
      until = Math.min(Date.now() + value.expires_in * 1000, next.expires);
    }
    if (display && !prior) {
      const jkt = await DPoP.calculateThumbprint();
      const res = await oauth.deviceAuthorizationRequest(
        as,
        client,
        oauth.None(),
        {
          scope,
          ...(config.audience && { audience: config.audience }),
          dpop_jkt: jkt,
          machine: config.profile,
          handle: config.handle,
          tenant: String(config.tenant),
          catalog: config.catalog,
          channel: config.channel,
        },
        options(),
      );
      if (res.status === 400) {
        await res.body?.cancel();
        throw new PairingRejected("request");
      }
      const auth = await oauth.processDeviceAuthorizationResponse(
        as,
        client,
        res,
      );
      const verification = issuer + "/chat/helsinki.html";
      if (
        auth.verification_uri !== verification ||
        !/^[0-9A-F]{8}$/.test(auth.user_code) ||
        !Number.isInteger(auth.expires_in) ||
        auth.expires_in < 1 ||
        auth.expires_in > 300
      )
        refuse();
      const expires = Date.now() + auth.expires_in * 1000;
      try {
        await display({
          verification,
          code: auth.user_code,
          fingerprint: Buffer.from(jkt, "base64url")
            .toString("hex")
            .slice(0, 16),
          expires,
        });
        let interval = (auth.interval ?? 5) * 1000;
        if (
          !Number.isSafeInteger(interval) ||
          interval < 1000 ||
          interval > 300000
        )
          refuse();
        // The server holds the first exchange until a committed decision.
        // Redeem once with a fresh proof after the signal. No timed checks.
        if (as.device_decision === "event-v1") {
          for (const wait of [true, false]) {
            const remaining = expires - Date.now();
            if (remaining <= 0) refuse();
            const response = await oauth.deviceCodeGrantRequest(
              as,
              client,
              oauth.None(),
              auth.device_code,
              {
                ...options(
                  signal,
                  wait ? remaining : Math.min(remaining, 10000),
                ),
                DPoP,
                ...(wait && { headers: { prefer: "wait=300" } }),
              },
            );
            try {
              const data = await oauth.processDeviceCodeResponse(
                as,
                client,
                response,
              );
              if (Date.now() >= expires) refuse();
              await accept(data);
              break;
            } catch (error) {
              if (
                wait &&
                error instanceof oauth.ResponseBodyError &&
                error.error === "authorization_pending"
              )
                continue;
              throw error;
            }
          }
        } else
          while (Date.now() + interval < expires) {
            await sleep(interval, undefined, { signal });
            const remaining = expires - Date.now();
            if (remaining <= 0) break;
            try {
              const res = await oauth.deviceCodeGrantRequest(
                as,
                client,
                oauth.None(),
                auth.device_code,
                { ...options(signal, Math.min(remaining, 10000)), DPoP },
              );
              const data = await oauth.processDeviceCodeResponse(
                as,
                client,
                res,
              );
              if (Date.now() >= expires) refuse();
              await accept(data);
              break;
            } catch (e) {
              if (
                e instanceof oauth.ResponseBodyError &&
                e.error === "authorization_pending"
              )
                continue;
              if (
                e instanceof oauth.ResponseBodyError &&
                e.error === "slow_down"
              ) {
                interval += 5000;
                continue;
              }
              if (e instanceof DOMException && e.name === "TimeoutError") {
                interval *= 2;
                continue;
              }
              throw e;
            }
          }
        if (!access) refuse();
      } finally {
        // Clear under the same profile lock so a second host cannot lose its code.
        if (resumeOrPair) await vault.clearDisplay?.().catch(() => {});
      }
    } else if ((computer || grant) && refresh) {
      await refreshAccess(signal);
    }
    async function refreshAccess(life: AbortSignal) {
      const proofGrant = grant ?? prior?.grant;
      if (!refresh || !proofGrant || proofGrant.expires <= Date.now())
        throw new SessionFailure("invalid_grant", undefined, "refresh");
      const response = await oauth.refreshTokenGrantRequest(
        as,
        client,
        oauth.None(),
        refresh,
        {
          ...options(life),
          DPoP,
          ...(computer && {
            additionalParameters: { assignment: computer.grant },
          }),
        },
      ).catch((error) => {
        life.throwIfAborted();
        if (error instanceof LostResponse) throw new SessionFailure("refresh_unconfirmed", undefined, "refresh");
        throw error;
      });
      if (!response.ok) {
        const denied = await response.json().catch(() => null);
        throw new SessionFailure(denied?.error === "invalid_grant" ? "invalid_grant" : admissionReason(response.status), response.status, "refresh");
      }
      await accept(
        await oauth.processRefreshTokenResponse(as, client, response),
      );
    }
    async function currentAccess(life: AbortSignal) {
      life.throwIfAborted();
      if (Date.now() + 5000 >= until)
        await vault.exclusive(async () => {
          life.throwIfAborted();
          // A simultaneous reader reconnect or posting check may already have
          // refreshed this process while we waited for the profile lock.
          if (Date.now() + 5000 < until) return;
          const raw = await vault.getPassword();
          if (raw === null) return refuse();
          const current = schema.parse(JSON.parse(raw));
          if (
            current.key !== key ||
            JSON.stringify(computer ? prior?.grant : grant) !==
              JSON.stringify(current.grant)
          )
            return refuse();
          refresh = current.refresh;
          await refreshAccess(life);
        });
      if (!access || Date.now() >= until) return refuse();
      return access;
    }
    let dataOwner: string | undefined;
    async function request(
      body:
        | Record<string, string>
        | {
            op: "history";
            role?: "owner";
            session: string;
            acquisition: string;
            before: Parameters<import("./channel-history").HistoryAuthority>[1];
          }
        | {
            op: "reference";
            session: string;
            acquisition: string;
            claim: string;
            revision: number;
          }
        | {
            op: "claims";
            session: string;
            acquisition: string;
            action: Parameters<import("./claims").ClaimAuthority>[1];
          },
      life: AbortSignal,
    ) {
      const token = await currentAccess(life);

      const send = async (data: typeof body): Promise<unknown> => {
        life.throwIfAborted();
        const res = await oauth.protectedResourceRequest(
          token,
          "POST",
          new URL("/auth/oauth/read-session", issuer),
          new Headers({ "content-type": "application/json" }),
          JSON.stringify(data),
          // Only missing-pair provisioning runs the 30 s catalog operation.
          {
            ...options(life, data.op === "conversations" ? 30_000 : undefined),
            DPoP,
          },
        );
        if (res.status === 401 || res.status === 403) {
          await res.body?.cancel();
          throw new SessionFailure(admissionReason(res.status),res.status,data.op);
        }
        // An uncertain transaction cannot be treated as a proven capacity
        // rejection.
        if ([502,503,504].includes(res.status)) {
          await res.body?.cancel();
          throw new SessionFailure("session_unavailable",res.status,data.op);
        }
        if (res.status === 429) {
          const denied = await res.json().catch(() => null);
          throw new SessionFailure(denied?.error === "session_limit" ? "session_limit" : "slow_down",res.status,data.op);
        }
        if (data.op === "conversations" && res.status === 400) {
          await res.body?.cancel();
          throw new SessionFailure("unsupported_conversations", res.status, data.op);
        }
        if (data.op === "conversations" && res.status === 409) {
          const denied = await res.json();
          if (denied?.error === "owner_pair_unavailable") {
            throw new SessionFailure("owner_pair_unavailable", res.status, data.op);
          }
          return refuse();
        }
        if (!res.ok || data.op === "close") {
          await res.body?.cancel();
          if (!res.ok) throw new SessionFailure(admissionReason(res.status),res.status,data.op);
          return;
        }
        if (
          ["attach", "recover", "resume", "conversations"].includes(data.op)
        ) {
          const owner = res.headers.get("x-boilstream-owner");
          dataOwner =
            owner && helsinki.owners.includes(owner) ? owner : undefined;
        }
        return res.json().catch((error) => {
          if (error instanceof SyntaxError)
            throw new LostResponse("Incomplete response");
          lostOrThrow(error);
        });
      };
      try {
        if (body.op === "resume")
          return await retryAdmission(async () => {
            try { return await send(body); }
            catch (e) {
              if (e instanceof LostResponse) throw new SessionFailure("transport_unavailable",undefined,"resume");
              throw e;
            }
          },life);
        return await send(body);
      } catch (error) {
        // Never repeat open or rotate credentials on an uncertain outcome.
        // Look up the original deadline once with a fresh proof.
        if (
          body.op !== "attach" ||
          !(error instanceof LostResponse) ||
          as.device_lease_recovery !== "same-access-v1" ||
          token !== access ||
          Date.now() >= until
        )
          throw error;
        return send({ op: "recover", acquisition: body.acquisition });
      }
    }
    if (!grant) return refuse();
    const conversations =
      !config.audience && as.device_conversations === "inline-v1";
    let acquisition: string = randomUUID();
    let cache: Awaited<ReturnType<typeof reserveSession>> | undefined;
    const target = grant;
    const acquire = async () => {
      if (!vault.sessions)
        return request({ op: "attach", acquisition }, signal);
      cache = await reserveSession(target, vault.sessions);
      acquisition = cache.acquisition;
      const previous = cache.saved;
      try {
        signal.throwIfAborted();
        const raw = await request(
          previous
            ? { op: "resume", session: previous.session, acquisition }
            : { op: "attach", acquisition },
          signal,
        );
        const checked = validateLease(target, raw, previous?.session);
        try {
          await cache.bind(checked.session, checked.sessionUntil);
        } catch (error) {
          if (!previous)
            await request(
              { op: "close", session: checked.session },
              AbortSignal.timeout(4000),
            ).catch(() => {});
          throw error;
        }
        return raw;
      } catch (error) {
        await cache.dispose();
        throw error;
      }
    };
    const claims: import("./claims").ClaimAuthority | undefined =
      config.assignments === "manual" && as.device_claims === "reference-v1"
        ? async (session, action, life) =>
            request({ op: "claims", session, acquisition, action }, life)
        : undefined;
    const historyFields = as.device_history_creation_ids === true ? { creation_ids: true } : {};
    const history: import("./channel-history").HistoryAuthority | undefined =
      config.history === "on-request" && as.device_history === "page-v1"
        ? async (session, before, life) =>
            request({ op: "history", session, acquisition, before, ...historyFields }, life)
        : undefined;
    const ownerHistory: import("./channel-history").OwnerHistory | undefined =
      conversations && localReference() && as.device_owner_history === "page-v1"
        ? {
            authorize: (session, before, life) =>
              request(
                { op: "history", role: "owner", session, acquisition, before, ...historyFields },
                life,
              ),
            last: (channel, topic) => cache?.lastOwnerMessage(channel, topic),
            remember: async (channel, topic, message) =>
              cache?.rememberOwnerMessage(channel, topic, message),
          }
        : undefined;
    const original: import("./original").OriginalAuthority | undefined =
      claims &&
      config.originals === "on-request" &&
      as.device_refill === "original-v1"
        ? async (session, claim, revision, life) =>
            request(
              { op: "reference", session, acquisition, claim, revision },
              life,
            )
        : undefined;
    const postingFor =
      (acquisition: string): import("./posting").PostAuthority =>
      (session, requestId, action, life) =>
        request(
          {
            op: "posting",
            action,
            session,
            acquisition,
            request: requestId,
          },
          life,
        );
    const canRequest =
      config.posting === "ask" &&
      as.device_posting === "session-v1" &&
      as.device_h2_ingest === "bound-v1";
    const producer: import("./bound-access").SessionAuthority = {
      ownerSend: conversations && as.device_h2_ingest === "bound-v1",
      owner: () => dataOwner,
      async bind(connection, session, operation, life) {
        if (
          !dataOwner ||
          connection.origin !== dataOwner ||
          !helsinki.owners.includes(dataOwner)
        )
          return refuse();
        const url = new URL("/h2/bind", dataOwner);
        const [nonce, credential] = await Promise.all([
          connection.setupNonce(),
          currentAccess(life),
        ]);
        const proof = oauth.DPoP(client, keys, {
          [oauth.modifyAssertion]: (_, payload) => {
            payload.nonce = nonce;
            payload.boilstream = { session, acquisition, operation };
          },
        });
        life.throwIfAborted();
        if (connection.origin !== dataOwner) return refuse();
        const result = await oauth.protectedResourceRequest(
          credential,
          "POST",
          url,
          new Headers(),
          null,
          {
            DPoP: proof,
            signal: life,
            [oauth.customFetch]: async (input, init) => {
              if (
                input !== url.href ||
                init.method !== "POST" ||
                init.body != null
              )
                return refuse();
              return connection.fetch(input, {
                method: "POST",
                headers: init.headers,
                signal: life,
                credentials: "omit",
                redirect: "error",
                cache: "no-store",
              });
            },
          },
        );
        if (!result.ok || result.redirected) {
          await result.body?.cancel();
          if ([502, 503, 504].includes(result.status) && !result.redirected)
            throw new SessionFailure("transport_unavailable", result.status, "bind");
          if (result.status === 421)
            throw new TemporaryCredentialError();
          throw new SessionFailure(admissionReason(result.status), result.status, "bind");
        }
        const binding=await result.json();
        if(result.headers.get("x-boilstream-topic-assets")==="v1") binding.topic_assets=true;
        return binding;
      },
    };
    return {
      producer,
      conversations: conversations
        ? (session: string, life: AbortSignal) =>
            request({ op: "conversations", session, acquisition }, life).catch(error => {
              if (error instanceof LostResponse)
                throw new SessionFailure("transport_unavailable", undefined, "conversations");
              throw error;
            })
        : undefined,
      remembered: canRequest && remembered,
      get postingRequest() {
        return cache?.saved?.posting;
      },
      posting: canRequest
        ? async (
            session: string,
            id: string,
            action: Parameters<import("./posting").PostAuthority>[2],
            life: AbortSignal,
          ) => {
            if (action === "resume" || action === "request")
              await cache?.posting(id);
            let reply: unknown;
            try {
              reply = await postingFor(acquisition)(session, id, action, life);
            } catch (error) {
              // A 401 rejected this new link. Do not turn its provisional ID
              // into a perpetual status check. Preserve all uncertain writes
              // and never discard a previously linked request on status failure.
              if (
                action === "resume" &&
                error instanceof SessionFailure &&
                error.reason === "unauthorized"
              )
                await cache?.posting();
              throw error;
            }
            if (
              action === "resume" &&
              (reply as { status?: string })?.status === "unavailable"
            )
              await cache?.posting();
            return reply;
          }
        : undefined,
      claims,
      original,
      history,
      ownerHistory,
      grant: grant as ReadGrant,
      acquire,
      dispose: async () => cache?.dispose(),
      release: async (session: string, life: AbortSignal) => {
        if (cache?.saved?.session === session) return;
        await request({ op: "close", session }, life);
      },
    };
  });
}
