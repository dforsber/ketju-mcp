import type { Message } from "../model";
import type { AttributeValue, ChatEvent } from "./schema";
// Only these reactions are offered for new messages. Keep the existing wire
// field and legacy IDs readable for cached messages and earlier clients.
export const messageEffects = [
  "agree",
  "thanks",
  "celebrate",
  "laugh",
  "wow",
  "done",
  "hearts",
  "fire",
] as const;
export const spells = [...messageEffects, "sun", "frost", "aurora"] as const;
export type Spell = (typeof spells)[number];
export function spellOf(value: unknown) {
  return spells.find((id) => id === value);
}
export function attachSpell(
  attributes: Map<string, AttributeValue>,
  effect?: Spell,
) {
  if (effect && spellOf(effect))
    attributes.set("chat.spell", {
      kind: 1,
      text: effect,
      boolean: null,
      number: null,
      integer: null,
      json: null,
    });
  return attributes;
}
export function messageSpell(event: ChatEvent) {
  const value = event.attributes.get("chat.spell");
  return value?.kind === 1 ? spellOf(value.text) : undefined;
}
// A dedicated inactive reaction key never creates a chip or clears a user's
// real emoji. Older readers see no active reaction. Only a live echo can play.
export const castKey = ":spell:";
export type CastAction = {
  type: "cast";
  channelId: string;
  messageId: string;
  spell: Spell;
};
export function emojiSpell(emoji: string): Spell | undefined {
  switch (emoji.replace(/[\u{1f3fb}-\u{1f3ff}\ufe0f]/gu, "")) {
    case "👏":
    case "🔥":
    case "❤‍🔥":
      return "fire";
    case "❤":
    case "💕":
    case "💖":
    case "🫶":
    case "😍":
      return "hearts";
    case "👍":
    case "💯":
      return "agree";
    case "🙏":
      return "thanks";
    case "🎉":
    case "🥳":
    case "🎊":
    case "✨":
      return "celebrate";
    case "😂":
    case "🤣":
      return "laugh";
    case "😮":
    case "🤯":
      return "wow";
    case "✅":
    case "✔":
      return "done";
  }
}
// Attach effects to this exact delta, never to the retained history, unread
// count or message content. Snapshot and cache installation discard the delta.
export type Cast = { id: Spell; at: bigint };
const effects = new WeakMap<readonly Message[], Map<Message, Cast>>();
export function recordCasts(
  delta: readonly Message[],
  casts: Map<Message, Cast>,
) {
  effects.set(delta, casts);
}
// Reactions have no playback queue. Only a currently mounted view of the
// exact message may take a live cast, even when a thread duplicates its root.
type CastViewer = (id: Spell) => boolean;
const viewers = new WeakMap<Message, Set<CastViewer>>();
export function activateCasts(
  delta: readonly Message[],
  retained: Set<string>,
) {
  const casts = effects.get(delta);
  if (!casts) return;
  effects.delete(delta);
  const now = Date.now();
  for (const [row, { id, at }] of casts)
    if (
      retained.has(row.message_id) &&
      Math.abs(now - Number(at / 1000n)) < 10000
    ) {
      const active = viewers.get(row);
      if (!active) continue;
      for (const show of active) {
        try {
          if (show(id)) break;
        } catch {
          // A decorative layer must never interrupt live message delivery.
        }
      }
    }
}
// Only new message creation may wait for its first layout.
const live = new WeakMap<Message, { time: number; id: Spell }>();
export function markLiveSpell(row: Message, id = row.spell) {
  if (id) live.set(row, { time: performance.now(), id });
}
