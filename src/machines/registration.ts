import { z } from "zod";
import { calculateJwkThumbprint } from "jose";

// Separate from both the encrypted controller binding and the grant for
// its live topic. The only possible use is an approved child assignment.
export const registrationService = "ai.ketju.machine.registration.v1";
export const signingService = "ai.ketju.machine.grant.v1";
export const registrationGrant = z.strictObject({
  issuer: z.string().url(),
  scope: z.literal("machine.pair"),
  owner: z.uuid(),
  tenant: z.number().int().positive(),
  catalog: z.uuid(),
  grant: z.uuidv4(),
  expires: z.number().int().positive().safe(),
});
export const registration = z.strictObject({
  grant: registrationGrant,
  profile: z.string().regex(/^[a-z][a-z0-9_-]{0,30}$/),
  fingerprint: z.string().regex(/^[A-Za-z0-9_-]{43}$/),
  refresh: z.string().regex(/^[a-f0-9]{64}$/),
});
export async function assignmentCredential(
  pairing: string,
  profile: string,
  read: (service: string, account: string) => Promise<string | null>,
) {
  const raw = await read(registrationService, z.uuidv4().parse(pairing));
  if (raw === null) return null;
  const entry = registration.parse(JSON.parse(raw));
  if (entry.grant.grant !== pairing || entry.profile !== profile ||
      entry.grant.expires <= Date.now()) throw Error("Pairing unavailable");
  const key = await read(signingService, entry.fingerprint);
  if (!key || await calculateJwkThumbprint(JSON.parse(key)) !== entry.fingerprint)
    throw Error("Pairing key unavailable");
  return JSON.stringify({ grant: entry.grant, key, refresh: entry.refresh });
}
