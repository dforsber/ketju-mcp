import { z } from "zod";
import { motifs, type Recipe } from "./theme-art";
// Shared closed vocabulary for MCP, import, persistence and remote events.
export const themeSpec = z.strictObject({
  version: z.literal(1).default(1),
  motif: z.enum(Object.keys(motifs) as [Recipe["motif"], ...Recipe["motif"][]]),
  color: z.string().regex(/^#[0-9a-fA-F]{6}$/),
  overlay: z.enum(["stars", "dots", "grid", "waves"]),
  opacity: z.number().int().min(4).max(35).default(20),
  controls: z.enum(["round", "soft", "square"]).default("soft"),
  trim: z.enum(["plain", "outline", "glow"]).default("plain"),
});
