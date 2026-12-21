import { isWellFormedText } from "../unicode";
import { chatArrowTypes, limits, optionalTextFields, type ChatEvent, type TopicScope } from "./schema";

const encoder = new TextEncoder();
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const i64min = -(1n << 63n),
  i64max = (1n << 63n) - 1n,
  u64max = (1n << 64n) - 1n;
const attributeFields = [
  "text",
  "integer",
  "number",
  "boolean",
  "json",
] as const;
const eventKeys = Object.keys(chatArrowTypes());
const attachmentKeys = [
  "attachment_id",
  "storage_ref",
  "name",
  "mime_type",
  "size_bytes",
  "duration_ms",
  "width",
  "height",
  "thumbnail_ref",
];
export class InvalidEvent extends Error {}
export class UnsupportedVersion extends Error {}
function requireValue(ok: unknown, detail: string): asserts ok {
  if (!ok) throw new InvalidEvent(detail);
}
function text(value: unknown, max = 256): value is string {
  return (
    typeof value === "string" &&
    value.length <= max &&
    isWellFormedText(value) &&
    encoder.encode(value).length <= max
  );
}
function exactKeys(value: object, keys: readonly string[]) {
  const actual = Object.keys(value);
  requireValue(
    actual.length === keys.length && actual.every((k) => keys.includes(k)),
    "Unexpected or missing fields",
  );
}
function integer(value: unknown, max: number): value is number {
  return (
    Number.isInteger(value) &&
    (value as number) >= 0 &&
    (value as number) <= max
  );
}
function wide(value: unknown, signed = false): value is bigint {
  return (
    typeof value === "bigint" &&
    value >= (signed ? i64min : 0n) &&
    value <= (signed ? i64max : u64max)
  );
}
function isId(value: unknown): value is string {
  return (
    text(value) && value.length > 0 && !/[\u0000-\u001f\u007f]/.test(value)
  );
}
export function safeLink(value: string) {
  try {
    const url = new URL(value);
    return (
      ["http:", "https:"].includes(url.protocol) &&
      !url.username &&
      !url.password
    );
  } catch {
    return false;
  }
}
function jsonWithinBounds(value: string) {
  const root: unknown = JSON.parse(value);
  const pending: [unknown, number][] = [[root, 0]];
  while (pending.length) {
    const [item, depth] = pending.pop()!;
    requireValue(depth <= limits.jsonDepth, "JSON depth");
    if (item && typeof item === "object")
      for (const child of Object.values(item)) pending.push([child, depth + 1]);
  }
}
/** Conservative logical payload accounting, with immediate exit on oversize input. */
function byteSize(value: unknown, ceiling: number): number {
  let bytes = 0;
  const pending = [value];
  while (pending.length) {
    const item = pending.pop();
    if (typeof item === "string") {
      requireValue(item.length <= ceiling, "Payload byte limit");
      bytes += encoder.encode(item).length;
    } else if (item instanceof Map) {
      for (const [k, v] of item) {
        pending.push(k, v);
      }
    } else if (Array.isArray(item)) pending.push(...item);
    else if (item && typeof item === "object")
      pending.push(...Object.values(item));
    else bytes += 8;
    requireValue(bytes <= ceiling, "Payload byte limit");
  }
  return bytes;
}

/** Validates the complete known schema and kind contract without mutating input.
 * Topic binding is not authentication: the caller obtains scope from trusted setup.
 */
export function validateEvent(value: unknown, scope: TopicScope): ChatEvent {
  return checkedEvent(value, scope).event;
}
/** Reuse the mandatory size check for bounded admission. */
export function checkedEvent(value: unknown, scope: TopicScope) {
  requireValue(value && typeof value === "object", "Event object");
  const row = value as ChatEvent;
  if (row.schema_version !== 2)
    throw new UnsupportedVersion("Unsupported chat schema version");
  exactKeys(row, eventKeys);
  requireValue(text(row.event_id) && uuid.test(row.event_id), "Event UUID");
  requireValue(
    text(row.event_type, 80) &&
      /^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)+$/.test(row.event_type),
    "Event kind",
  );
  requireValue(
    isId(row.workspace_id) &&
      row.workspace_id === scope.workspaceId &&
      row.channel_id === scope.channelId,
    "Topic scope",
  );
  requireValue(
    isId(row.actor_id) &&
      wide(row.occurred_at, true) &&
      wide(row.logical_clock) &&
      row.logical_clock > 0n,
    "Event identity/time",
  );
  for (const key of optionalTextFields) {
    const max = ["body", "content_json"].includes(key)
      ? limits.eventBytes
      : key === "url"
        ? 2048
        : 256;
    requireValue(row[key] === null || text(row[key], max), `Invalid ${key}`);
  }
  for (const key of [
    "message_id",
    "thread_root_id",
    "reply_to_id",
    "target_event_id",
    "crosspost_id",
    "origin_message_id",
    "session_id",
    "presentation_id",
  ] as const)
    requireValue(row[key] === null || uuid.test(row[key]!), `Invalid ${key}`);
  for (const key of [
    "channel_id",
    "recipient_id",
    "origin_channel_id",
  ] as const)
    requireValue(row[key] === null || isId(row[key]), `Invalid ${key}`);
  requireValue(
    row.content_version === null || integer(row.content_version, 65535),
    "Content version",
  );
  requireValue(
    (row.content_json === null) === (row.content_version === null),
    "Content version pair",
  );
  requireValue(
    row.slide_index === null || integer(row.slide_index, 0xffffffff),
    "Slide index",
  );
  requireValue(
    row.expires_at === null || wide(row.expires_at, true),
    "Expiry timestamp",
  );
  for (const key of ["reaction_active", "state_active"] as const)
    requireValue(
      row[key] === null || typeof row[key] === "boolean",
      `Invalid ${key}`,
    );
  requireValue(
    Array.isArray(row.mentions) &&
      row.mentions.length <= limits.mentions &&
      row.mentions.every(isId) &&
      new Set(row.mentions).size === row.mentions.length,
    "Mentions",
  );
  requireValue(
    Array.isArray(row.attachments) &&
      row.attachments.length <= limits.attachments,
    "Attachments",
  );
  for (const a of row.attachments) {
    requireValue(a && typeof a === "object", "Attachment object");
    exactKeys(a, attachmentKeys);
    requireValue(
      a &&
        isId(a.attachment_id) &&
        uuid.test(a.attachment_id) &&
        text(a.storage_ref, 4096) &&
        a.storage_ref.length > 0 &&
        text(a.name, 256) &&
        text(a.mime_type, 256) &&
        wide(a.size_bytes),
      "Attachment fields",
    );
    requireValue(
      (a.duration_ms === null || wide(a.duration_ms)) &&
        (a.width === null || integer(a.width, 0xffffffff)) &&
        (a.height === null || integer(a.height, 0xffffffff)) &&
        (a.thumbnail_ref === null || text(a.thumbnail_ref, 4096)),
      "Attachment metadata",
    );
  }
  requireValue(
    new Set(row.attachments.map((a) => a.attachment_id)).size ===
      row.attachments.length,
    "Duplicate attachment ID",
  );
  requireValue(
    row.attributes instanceof Map && row.attributes.size <= limits.attributes,
    "Attribute map",
  );
  for (const [key, a] of row.attributes) {
    requireValue(
      text(key, limits.keyBytes) &&
        /^[a-z][a-z0-9_-]*(\.[a-zA-Z0-9_-]+)+$/.test(key) &&
        !/^(auth|routing|schema|core)\./.test(key),
      "Attribute key",
    );
    requireValue(a && integer(a.kind, 5), "Attribute kind");
    exactKeys(a, ["kind", ...attributeFields]);
    for (let i = 0; i < attributeFields.length; i++)
      requireValue(
        a.kind === i + 1
          ? a[attributeFields[i]] !== null &&
              a[attributeFields[i]] !== undefined
          : a[attributeFields[i]] === null,
        "Attribute tagged value",
      );
    if (a.kind === 1)
      requireValue(text(a.text, limits.attributeBytes), "Attribute text");
    if (a.kind === 2) requireValue(wide(a.integer, true), "Attribute integer");
    if (a.kind === 3)
      requireValue(
        typeof a.number === "number" && Number.isFinite(a.number),
        "Attribute number",
      );
    if (a.kind === 4)
      requireValue(typeof a.boolean === "boolean", "Attribute boolean");
    if (a.kind === 5) {
      requireValue(text(a.json, limits.attributeBytes), "Attribute JSON");
      jsonWithinBounds(a.json);
    }
  }
  byteSize(row.attributes, limits.attributeBytes);
  if (row.content_json !== null) jsonWithinBounds(row.content_json);
  if (row.url !== null) requireValue(safeLink(row.url), "Unsafe link");
  requireValue(
    row.body_format === null ||
      ["plain", "markdown-v1"].includes(row.body_format),
    "Body format",
  );
  if (row.content_json !== null)
    requireValue(
      row.body !== null && row.body_format !== null,
      "Rich content fallback",
    );
  if (row.crosspost_id !== null)
    requireValue(
      row.message_id !== null && row.channel_id !== null,
      "Crosspost message",
    );
  requireValue(
    (row.origin_channel_id === null) === (row.origin_message_id === null),
    "Origin reference pair",
  );
  if (
    row.event_type.startsWith("message.") ||
    ["link.shared", "reaction.set"].includes(row.event_type)
  ) {
    requireValue(
      row.message_id !== null && row.channel_id !== null,
      "Message scope",
    );
    requireValue(
      isId(row.source_actor_id) && wide(row.source_occurred_at, true),
      "Source key",
    );
    if (["message.created", "link.shared"].includes(row.event_type))
      requireValue(
        row.source_actor_id === row.actor_id &&
          row.source_occurred_at === row.occurred_at,
        "Source creation key",
      );
  } else {
    requireValue(
      row.source_actor_id === null && row.source_occurred_at === null,
      "Source key on non-message event",
    );
  }
  if (
    ["message.created", "message.edited", "link.shared"].includes(
      row.event_type,
    )
  )
    requireValue(
      row.body !== null && row.body_format !== null,
      "Message content",
    );
  if (["message.created", "link.shared"].includes(row.event_type))
    requireValue(row.logical_clock === 1n, "Creation clock");
  if (["message.edited", "message.deleted"].includes(row.event_type))
    requireValue(row.logical_clock > 1n, "Mutation clock");
  if (row.event_type === "link.shared")
    requireValue(row.url !== null, "Link destination");
  if (row.event_type === "reaction.set")
    requireValue(row.emoji && row.reaction_active !== null, "Reaction state");
  if (row.event_type.startsWith("notification."))
    requireValue(
      isId(scope.recipientId) &&
        row.recipient_id === scope.recipientId &&
        row.target_event_id !== null,
      "Inbox scope",
    );
  if (row.event_type === "typing.changed")
    requireValue(
      row.channel_id !== null &&
        row.state_active !== null &&
        row.expires_at !== null &&
        row.expires_at > row.occurred_at &&
        row.expires_at - row.occurred_at <= 10000000n,
      "Typing expiry/state",
    );
  return { event: row, bytes: byteSize(row, limits.eventBytes) };
}

/** Use only after validation; accounts values, not the fixed schema metadata. */
export function eventPayloadBytes(event: ChatEvent) {
  return byteSize(event, limits.eventBytes);
}

/** Direct semantic comparison: maps ignore entry order; strings, including JSON
 * field text, compare exactly. No payload serialization or cloning. */
export function sameValue(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a instanceof Map || b instanceof Map)
    return (
      a instanceof Map &&
      b instanceof Map &&
      a.size === b.size &&
      [...a].every(([k, v]) => b.has(k) && sameValue(v, b.get(k)))
    );
  if (Array.isArray(a) || Array.isArray(b))
    return (
      Array.isArray(a) &&
      Array.isArray(b) &&
      a.length === b.length &&
      a.every((v, i) => sameValue(v, b[i]))
    );
  if (a && b && typeof a === "object" && typeof b === "object") {
    const x = Object.keys(a),
      y = Object.keys(b);
    return (
      x.length === y.length &&
      x.every(
        (k) =>
          Object.hasOwn(b, k) &&
          sameValue(
            (a as Record<string, unknown>)[k],
            (b as Record<string, unknown>)[k],
          ),
      )
    );
  }
  return false;
}
export function nextLogicalClock(observed: bigint): bigint {
  requireValue(wide(observed) && observed < u64max, "Logical clock overflow");
  return observed + 1n;
}
