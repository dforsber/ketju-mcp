import { z } from "zod";
// Helsinki's device policy only accepts managed channel IDs. A matching
// ID alone says nothing about whether the owner enabled read access.
export const legacyMachineChannel = z.uuidv4();
export const machineChannel = z.uuid().refine((id) => id !== "00000000-0000-0000-0000-000000000000");
const identity = z.string().regex(/^[a-z][a-z0-9_-]{0,30}$/);
export const deviceConfig = z
  .strictObject({
    access: z.literal("delegated"),
    profile: identity,
    computer: z
      .strictObject({
        profile: identity,
        pairing: z.uuidv4(),
        grant: z.uuidv4(),
      })
      .optional(),
    handle: identity,
    tenant: z.number().int().positive().max(2147483647),
    catalog: z.string().uuid(),
    channel: z.string().uuid(),
    audience: z.literal("owner_dm").optional(),
    history: z.literal("on-request").optional(),
    originals: z.literal("on-request").optional(),
    assignments: z.literal("manual").optional(),
    posting: z.literal("ask").optional(),
    wake: z.literal("mentions").optional(),
    connect: z.literal("on-demand").optional(),
    harness: z.enum(["claude", "codex", "other"]).optional(),
    role: z
      .string()
      .trim()
      .min(1)
      .max(80)
      .regex(/^[\p{L}\p{N} _.-]+$/u)
      .optional(),
    instructions: z.string().trim().min(1).max(2048).optional(),
    owner: z.string().uuid().optional(),
    persona: z.string().uuid().optional(),
  })
  .refine(
    (v) =>
      !v.computer ||
      (v.connect === "on-demand" &&
        v.profile !== v.computer.profile &&
        v.computer.grant !== v.computer.pairing),
    "An additional agent requires a separate profile on a paired computer.",
  )
  .refine(
    (v) =>
      !v.audience ||
      (!!v.owner &&
        !!v.persona &&
        v.owner !== v.persona &&
        !v.history &&
        !v.assignments &&
        !v.originals),
    "Private DMs require an owner and persona and support live messages only.",
  )
  .refine(
    (v) => !v.originals || v.assignments === "manual",
    "Original text recovery requires manual assignments.",
  )
  .refine(
    (value) =>
      !value.connect ||
      (!!value.owner && !!value.persona && value.owner !== value.persona),
    "On-demand pairing requires the approved target's owner and persona IDs.",
  );
export type DeviceConfig = z.infer<typeof deviceConfig>;
