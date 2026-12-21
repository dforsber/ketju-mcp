// Native and in-memory pages share this decoder and the existing chat reducer.
import { decodeBinaryArrowIPC } from "boilstream-consumer";
import { chatExtractionOptions, decodeChatTable } from "./codec";
import { limits, type ChatEvent, type TopicScope } from "./schema";
import type { NativeHistoryRequest } from "../account/api";

export type HistoryKey = NonNullable<NativeHistoryRequest["before"]>;
// The browser obtains its cut separately on the same WASM connection.
// Native pages carry the same evidence in Arrow metadata.
export type HistoryPayload =
  | Uint8Array
  | {
      ipc: Uint8Array;
      cut: string;
      view: string;
      limit: 20 | 100;
    };
export type HistoryReceipt = {
  view: string;
  cut: string;
  oldest: HistoryKey | null;
  exhausted: boolean;
  atLatest?: boolean;
};
export function compareHistoryKeys(a: HistoryKey, b: HistoryKey) {
  const left = BigInt(a.micros),
    right = BigInt(b.micros);
  return left < right
    ? -1
    : left > right
      ? 1
      : a.message < b.message
        ? -1
        : a.message > b.message
          ? 1
          : 0;
}
/** Validate the source receipt against its rows. Keys check shape and ordering;
 * only the verified source cut supplies completion evidence. No policy decoding. */
export function decodeHistoryPage(
  payload: HistoryPayload,
  scope: TopicScope,
  before?: HistoryKey,
  after?: HistoryKey,
): {
  events: readonly ChatEvent[];
  receipt: HistoryReceipt;
} {
  if (before && after) throw Error("Ambiguous page boundary");
  const remote = payload instanceof Uint8Array ? undefined : payload;
  const bytes = payload instanceof Uint8Array ? payload : payload.ipc;
  if (!bytes.byteLength || bytes.byteLength > limits.readBatchBytes)
    throw Error("History page byte limit");
  const table = decodeBinaryArrowIPC(bytes, chatExtractionOptions);
  const view = remote
    ? remote.view
    : table.schema.metadata?.get("agent_channels.view");
  const encoded = table.schema.metadata?.get("agent_channels.history");
  if (
    typeof view !== "string" ||
    !view ||
    view.length > 256 ||
    /[\u0000-\u001f\u007f]/.test(view) ||
    (!remote && (typeof encoded !== "string" || encoded.length > 16384))
  )
    throw Error("Missing history page evidence");
  const value = remote ?? JSON.parse(encoded!);
  if (
    !value ||
    typeof value !== "object" ||
    typeof value.cut !== "string" ||
    value.cut.length > 8192 ||
    !/^g1r\.[A-Za-z0-9_-]+$/.test(value.cut) ||
    (!remote &&
      (typeof value.exhausted !== "boolean" ||
        (after && (typeof value.atLatest !== "boolean" || value.exhausted))))
  )
    throw Error("Invalid history page evidence");
  const events = decodeChatTable(table, scope, "history-page");
  const creations = new Set<string>();
  let oldest: HistoryKey | null = null;
  for (const event of events) {
    if (
      event.event_type !== "message.created" &&
      event.event_type !== "link.shared"
    )
      continue;
    const key = {
      micros: event.occurred_at.toString(),
      message: event.message_id!,
    };
    if (before && compareHistoryKeys(key, before) >= 0)
      throw Error("History page crossed requested boundary");
    if (after && compareHistoryKeys(key, after) <= 0)
      throw Error("History page crossed requested boundary");
    if (remote && creations.has(key.message))
      throw Error("Duplicate history creation");
    creations.add(key.message);
    if (!oldest || compareHistoryKeys(key, oldest) < 0) oldest = key;
  }
  if (
    events.some(
      (event) => !event.message_id || !creations.has(event.message_id),
    ) ||
    (remote
      ? creations.size > remote.limit
      : oldest
        ? value.oldest?.micros !== oldest.micros ||
          value.oldest?.message !== oldest.message
        : value.oldest !== null || !value.exhausted)
  )
    throw Error("Incomplete history message page");
  return {
    events,
    receipt: {
      view,
      cut: value.cut,
      oldest,
      exhausted: remote
        ? !after && creations.size < remote.limit
        : value.exhausted,
      ...(after
        ? { atLatest: remote ? creations.size < remote.limit : value.atLatest }
        : {}),
    },
  };
}
