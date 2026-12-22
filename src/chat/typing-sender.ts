import { eventDraft, type TopicScope } from "./schema";

export const typingLifetimeMs = 9000;
const renewAfterMs = 6000;

export function typingEvent(
  scope: TopicScope,
  actor: string,
  root: string | null,
  active: boolean,
  micros: bigint,
) {
  return eventDraft({
    event_type: "typing.changed",
    event_id: crypto.randomUUID(),
    workspace_id: scope.workspaceId,
    channel_id: scope.channelId,
    thread_root_id: root,
    actor_id: actor,
    state_active: active,
    occurred_at: micros,
    expires_at: micros + BigInt(typingLifetimeMs) * 1000n,
    logical_clock: 1n,
  });
}

// No keystroke payload, polling or offline queue. A writer going away without
// a stop can leave at most one short-lived hint on another client.
export class TypingSender {
  private sent = new Map<string, number>();
  private stamp = 0n;
  next(scope: TopicScope, actor: string, root: string | null, active: boolean) {
    const key = JSON.stringify([scope.channelId, root]),
      now = Date.now();
    const last = this.sent.get(key);
    if (active && last !== undefined && now - last < renewAfterMs) return;
    if (!active && last === undefined) return;
    if (active) {
      if (this.sent.size >= 32 && !this.sent.has(key))
        this.sent.delete(this.sent.keys().next().value!);
      this.sent.set(key, now);
    } else this.sent.delete(key);
    const micros = BigInt(now) * 1000n;
    this.stamp = micros > this.stamp ? micros : this.stamp + 1n;
    return typingEvent(scope, actor, root, active, this.stamp);
  }
  clear() {
    this.sent.clear();
  }
}
