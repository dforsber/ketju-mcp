import type { ChatEvent } from "./schema";

// These are self-reported labels, never account or routing information.
export const agentLabel = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,95}$/;
export function agentTag(event: ChatEvent | undefined, key: string) {
  const value = event?.attributes.get("agent." + key)?.text;
  return value && agentLabel.test(value) ? value : undefined;
}

export function spokenLocale(m: import("../model").Message) {
  const locale = agentTag(m.source, "locale");
  if (
    !m.deleted &&
    m.source?.event_type === "message.created" &&
    agentTag(m.source, "kind") === "request" &&
    agentTag(m.source, "correlation_id") === m.message_id &&
    agentTag(m.source, "reply_style") === "spoken" &&
    (locale === "fi" || locale === "en")
  ) {
    return locale;
  }
}
