import { bool, field, float64, int64, list, map, struct, timestamp, TimeUnit, uint8, uint16, uint32, uint64, utf8 } from "@uwdata/flechette";

export const limits = Object.freeze({
  eventBytes: 65536,
  attributeBytes: 16384,
  attributes: 128,
  keyBytes: 128,
  jsonDepth: 8,
  attachments: 16,
  mentions: 128,
  batchEvents: 256,
  batchBytes: 1048576,
  // Server history batching is independent of producer coalescing. Keep the
  // SDK's wire-byte bound and a separate bounded decoded event count.
  readBatchEvents: 4096,
  // Match native/history MAX_PAGE_ROWS for a complete page of message groups.
  historyPageEvents: 12_800,
  readBatchBytes: 16 * 1024 * 1024,
});
export type AttributeValue = Readonly<{
  kind: number;
  text: string | null;
  integer: bigint | null;
  number: number | null;
  boolean: boolean | null;
  json: string | null;
}>;
export type Attachment = Readonly<{
  attachment_id: string;
  storage_ref: string;
  name: string;
  mime_type: string;
  size_bytes: bigint;
  duration_ms: bigint | null;
  width: number | null;
  height: number | null;
  thumbnail_ref: string | null;
}>;
export const optionalTextFields = [
  "channel_id",
  "message_id",
  "source_actor_id",
  "thread_root_id",
  "reply_to_id",
  "target_event_id",
  "recipient_id",
  "crosspost_id",
  "origin_channel_id",
  "origin_message_id",
  "body",
  "body_format",
  "content_json",
  "url",
  "label",
  "emoji",
  "session_id",
  "session_type",
  "presentation_id",
] as const;
export type ChatEvent = Readonly<
  Record<(typeof optionalTextFields)[number], string | null> & {
    schema_version: number;
    event_id: string;
    event_type: string;
    workspace_id: string;
    actor_id: string;
    occurred_at: bigint;
    source_occurred_at: bigint | null;
    logical_clock: bigint;
    content_version: number | null;
    reaction_active: boolean | null;
    state_active: boolean | null;
    slide_index: number | null;
    expires_at: bigint | null;
    mentions: readonly string[];
    attachments: readonly Attachment[];
    attributes: ReadonlyMap<string, AttributeValue>;
  }
>;
export type TopicScope = Readonly<{
  workspaceId: string;
  channelId: string | null;
  recipientId?: string;
}>;

/** Fixed physical types, including for all-null columns and empty nested values. */
export function chatArrowTypes() {
  const attribute = struct([
    field("kind", uint8(), false),
    field("text", utf8()),
    field("integer", int64()),
    field("number", float64()),
    field("boolean", bool()),
    field("json", utf8()),
  ]);
  const attachment = struct([
    field("attachment_id", utf8(), false),
    field("storage_ref", utf8(), false),
    field("name", utf8(), false),
    field("mime_type", utf8(), false),
    field("size_bytes", uint64(), false),
    field("duration_ms", uint64()),
    field("width", uint32()),
    field("height", uint32()),
    field("thumbnail_ref", utf8()),
  ]);
  return {
    schema_version: uint16(),
    event_id: utf8(),
    event_type: utf8(),
    workspace_id: utf8(),
    actor_id: utf8(),
    occurred_at: timestamp(TimeUnit.MICROSECOND, "UTC"),
    source_occurred_at: timestamp(TimeUnit.MICROSECOND, "UTC"),
    logical_clock: uint64(),
    ...Object.fromEntries(optionalTextFields.map((k) => [k, utf8()])),
    content_version: uint16(),
    reaction_active: bool(),
    state_active: bool(),
    slide_index: uint32(),
    expires_at: timestamp(TimeUnit.MICROSECOND, "UTC"),
    mentions: list(utf8()),
    attachments: list(attachment),
    attributes: map(utf8(), attribute),
  };
}
/** Explicit injected identity/time: this core never reads clocks or generates IDs. */
export function eventDraft(
  values: Pick<
    ChatEvent,
    | "event_id"
    | "event_type"
    | "workspace_id"
    | "actor_id"
    | "occurred_at"
    | "logical_clock"
  > &
    Partial<ChatEvent>,
): ChatEvent {
  return {
    ...(Object.fromEntries(optionalTextFields.map((k) => [k, null])) as Record<
      (typeof optionalTextFields)[number],
      null
    >),
    schema_version: 2,
    source_occurred_at: null,
    content_version: null,
    reaction_active: null,
    state_active: null,
    slide_index: null,
    expires_at: null,
    mentions: [],
    attachments: [],
    attributes: new Map(),
    ...values,
    // Only creation knows its own immutable key. Mutations must carry the
    // original explicitly; their current actor/time cannot reconstruct it.
    ...(["message.created", "link.shared"].includes(values.event_type)
      ? {
          source_actor_id:
            values.source_actor_id === undefined
              ? values.actor_id
              : values.source_actor_id,
          source_occurred_at:
            values.source_occurred_at === undefined
              ? values.occurred_at
              : values.source_occurred_at,
        }
      : {}),
  };
}
