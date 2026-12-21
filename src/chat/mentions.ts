import { limits } from "./schema";
type Identity = { id: string; handle?: string };

// Resolve only at publication. Historical messages keep their original recipients.
export function mentionsFor(
  body: string,
  people: readonly Identity[],
  direct: boolean,
) {
  if (!body.includes("@")) return [];
  const handles = new Map<string, string | null>();
  for (const { handle, id } of people)
    if (handle) {
      const previous = handles.get(handle);
      handles.set(
        handle,
        previous === undefined || previous === id ? id : null,
      );
    }
  const recipients = new Set<string>();
  const prose = body.replace(
    /```[\s\S]*?(?:```|$)|`[^`\n]*`|https?:\/\/\S+/gi,
    " ",
  );
  for (const match of prose.matchAll(
    /(?:^|[\s([{>"'])@([a-z0-9][a-z0-9_.-]*)(?![\p{L}\p{N}@])/giu,
  )) {
    const name = match[1].toLowerCase().replace(/\.+$/, "");
    const target =
      name === "channel" || name === "here"
        ? direct
          ? null
          : "@" + name
        : handles.get(name);
    if (target) recipients.add(target);
    if (recipients.size === limits.mentions) break;
  }
  return [...recipients];
}
export function alertsMe(
  recipients: readonly string[],
  me: string,
  direct: boolean,
  active: boolean,
) {
  return (
    recipients.includes(me) ||
    (!direct &&
      (recipients.includes("@channel") ||
        (active && recipients.includes("@here"))))
  );
}
