import { z } from "zod";

export const layoutKey = "agent.layout_v1";
export const maxPanes = 24;
export const maxAgeMs = 5 * 60_000;
const pixels = z.number().int().min(0).max(32768);
const bounds = { width: pixels.positive(), height: pixels.positive() };
export const layoutSchema = z.strictObject({
  window_id: z.uuid(),
  captured_ms: z.number().int().positive(),
  platform: z.enum(["web", "native"]),
  device: z.enum(["phone", "tablet", "desktop"]),
  touch: z.boolean(),
  dark: z.boolean(),
  reduced_motion: z.boolean(),
  ...bounds,
  panes: z
    .array(
      z.strictObject({
        channel_id: z.uuid(),
        x: pixels,
        y: pixels,
        ...bounds,
        content_width: pixels,
        content_height: pixels,
        focused: z.boolean(),
        surface: z.enum([
          "messages",
          "thread",
          "artifact",
          "artifacts",
          "widgets",
          "links",
        ]),
        composer: z.enum(["closed", "compact", "standard"]),
      }),
    )
    .max(maxPanes),
});
export type WindowLayout = z.infer<typeof layoutSchema>;
