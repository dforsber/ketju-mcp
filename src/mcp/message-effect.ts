import { z } from "zod";
import { messageEffects, spells } from "../chat/spells";

export const effectFields = {
  effect: z
    .enum(messageEffects)
    .optional()
    .describe(
      "Optional message reaction. Use hearts for love or fire for great work.",
    ),
  spell: z
    .enum(spells)
    .optional()
    .describe("Legacy input. Prefer effect, which takes precedence."),
};
