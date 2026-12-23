import { linkedMediaKind, publicMediaUrl, videoProvider } from "../chat/media";

export type WidgetMediaKind = "audio" | "image" | "video" | "file";
const uuid = "[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}";
const reference = new RegExp(
  "^attachment:(" + uuid + ")/(" + uuid + ")/(" + uuid + ")$",
  "i",
);
export function attachmentReference(value: string) {
  const match = reference.exec(value);
  return match && { message: match[1], event: match[2], asset: match[3] };
}

// The block or item declares the decoder for an extensionless CDN URL.
export function widgetMediaKind(
  item: { media?: string; mediaType?: WidgetMediaKind },
  block: string,
): WidgetMediaKind | undefined {
  const value = item.media;
  if (!value) return;
  const blockKind =
    block === "audio" || block === "video" || block === "image"
      ? block
      : undefined;
  if (blockKind && item.mediaType && blockKind !== item.mediaType) return;
  const hint = item.mediaType ?? blockKind;
  const sample = /^sample:(audio|image|video)(?:-2)?$/.exec(value);
  if (sample) {
    const kind = sample[1] as WidgetMediaKind;
    return !hint || hint === kind ? kind : undefined;
  }
  if (attachmentReference(value)) return hint;
  if (!publicMediaUrl(value)) return;
  const known = videoProvider(value) ? "video" : linkedMediaKind(value);
  if (hint === "file") return "file";
  if (known) return !hint || hint === known ? known : undefined;
  return hint ?? "file";
}
