// Access stays inside this device process and the fixed sibling executable.
// Never use a model-supplied path, query, endpoint, identity or credential.
import { execFile } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod";
import helsinki from "../account/helsinki.json";
import type { ReadGrant } from "./delegated";

declare const __LOCAL_REFERENCE__: boolean;
export function localReference() {
  return typeof __LOCAL_REFERENCE__ === "boolean" && __LOCAL_REFERENCE__;
}
const id = z.string().uuid();
const positive = z.number().int().positive().safe();
export const readProof = z.strictObject({
  session: id,
  claim: id,
  revision: positive,
  reference: id,
  grant: id,
  persona: id,
  owner: id,
  tenant: positive,
  catalog: id,
  channel: id,
  expires: positive,
  endpoint: z
    .string()
    .refine((e) =>
      helsinki.owners.some(
        (origin) => new URL(origin).hostname + ":9495" === e,
      ),
    ),
  ca: z.string().min(1).max(65536),
  token: z
    .string()
    .max(16384)
    .regex(/^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/),
});
const content = z.strictObject({
  reference: id,
  message: id,
  body: z.string().min(1).max(32768),
});
type Held = {
  claim: string;
  revision: number;
  reference: string;
  expires: number;
  originalUntil: number;
};
export type OriginalAuthority = (
  session: string,
  claim: string,
  revision: number,
  signal: AbortSignal,
) => Promise<unknown>;

export function nativeRead(
  input: string,
  signal: AbortSignal,
  maxBuffer = 160000,
): Promise<unknown> {
  if (!localReference()) throw Error();
  const cwd = dirname(fileURLToPath(import.meta.url));
  return new Promise((resolve, reject) => {
    const deny = () => reject(Error("Original unavailable"));
    const child = execFile(
      join(cwd, "agent-channels-reference"),
      [],
      {
        cwd,
        env: {},
        timeout: 4000,
        signal,
        maxBuffer,
        killSignal: "SIGKILL",
      },
      (error, stdout, stderr) => {
        if (error || stderr) return deny();
        try {
          resolve(JSON.parse(stdout));
        } catch {
          deny();
        }
      },
    );
    child.stdin?.on("error", deny);
    child.stdin?.end(input);
  });
}

export async function recoverOriginal(
  grant: ReadGrant,
  session: string,
  item: Held,
  invoke: OriginalAuthority,
  lifetime: AbortSignal,
  run = nativeRead,
) {
  const { claim, reference, revision } = item;
  const signal = AbortSignal.any([lifetime, AbortSignal.timeout(4500)]);
  const until = Math.min(item.expires, item.originalUntil, grant.expires);
  if (grant.issuer !== helsinki.account || until <= Date.now()) throw Error();
  signal.throwIfAborted();
  const p = readProof.parse(await invoke(session, claim, revision, signal));
  const now = Date.now();
  if (
    signal.aborted ||
    p.session !== session ||
    p.claim !== claim ||
    p.reference !== reference ||
    p.revision !== revision ||
    p.persona !== grant.persona ||
    p.owner !== grant.owner ||
    p.grant !== grant.grant ||
    p.channel !== grant.channel ||
    p.catalog !== grant.catalog ||
    p.tenant !== grant.tenant ||
    p.expires <= now ||
    p.expires > Math.min(now + 4000, until)
  )
    throw Error();
  const { endpoint, token, ca, expires, catalog, channel, owner } = p;
  const deadline = AbortSignal.any([
    signal,
    AbortSignal.timeout(expires - now),
  ]);
  const result = content.parse(
    await run(
      JSON.stringify({
        endpoint,
        token,
        ca,
        expires,
        catalog,
        channel,
        owner,
        reference,
      }),
      deadline,
    ),
  );
  if (
    deadline.aborted ||
    result.reference !== reference ||
    Date.now() >= expires
  )
    throw Error();
  return result;
}
