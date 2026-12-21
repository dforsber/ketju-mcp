// Display and submission share the original message key. The server still
// admits each row against its own clock and current policy.
import type { ChatEvent } from "./schema";
import type { Connection } from "../transport";

export function mutationDeadline(connection: Connection, source?: ChatEvent) {
  if (
    !connection.typed ||
    !source ||
    source.actor_id !== connection.person.id ||
    source.source_actor_id !== connection.person.id ||
    source.source_occurred_at === null
  )
    return 0;
  const windowMs = connection.typed.messageMutationWindowMs;
  if (windowMs === undefined) return Infinity;
  // First millisecond outside the inclusive server deadline, preserving
  // microsecond precision even when the original timestamp is not aligned.
  return Number(source.source_occurred_at / 1000n) + windowMs + 1;
}
