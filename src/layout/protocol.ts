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
        presentation: z
          .strictObject({
            mode: z.enum(["logs", "chat"]),
            theme: z.enum(["auto", "light", "dark"]),
            sender: z.boolean(),
            avatar: z.boolean(),
            stopped: z.boolean(),
          })
          .optional(),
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

export const suggestionKey = "agent.view_v1";
export const viewSuggestion = z.strictObject({
  window_id: z.uuid(),
  captured_ms: z.number().int().positive(),
  target_id: z.uuid(),
  mode: z.enum(["chat", "logs"]),
  theme: z.enum(["auto", "light", "dark"]),
  sender: z.boolean(),
  avatar: z.boolean(),
  placement: z.enum(["keep", "columns", "rows"]),
  target_percent: z.number().int().min(30).max(70),
});
export type ViewSuggestion = z.infer<typeof viewSuggestion>;
