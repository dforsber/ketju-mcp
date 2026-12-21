import { field, tableFromArrays, tableToIPC, type Table, type ExtractionOptions } from "@uwdata/flechette";
import { decodeBinaryArrowIPC } from "boilstream-consumer";
import { chatArrowTypes, limits, type ChatEvent, type TopicScope } from "./schema";
import { checkedEvent, validateEvent } from "./validation";
import { namedDecoders, nativeField } from "./wire";

const fields = Object.entries(chatArrowTypes()).map(([name, type]) =>
  field(name, type),
);
const wireFields = fields.map(nativeField);
const types = Object.fromEntries(wireFields.map((f) => [f.name, f.type]));

function writeChatIPC(events: readonly ChatEvent[]) {
  const columns = wireFields.map(({ name }): [string, unknown[]] => [
    name,
    events.map((event) => event[name as keyof ChatEvent]),
  ]);
  const table = tableFromArrays(columns, { types });
  // Flechette's type map omits top-level extension metadata.
  table.schema.fields = wireFields;
  const ipc = tableToIPC(table, {});
  if (!ipc || ipc.byteLength > limits.batchBytes)
    throw Error("Encoded batch byte limit");
  return ipc;
}

export function chatSchemaIPC() {
  return writeChatIPC([]);
}

export const chatExtractionOptions: ExtractionOptions = Object.freeze({
  useBigInt: true,
  useBigIntTimestamp: true,
  useDate: false,
  useMap: false,
});
/** One encoding per destination batch, without JSON/base64 transport conversion. */
export function encodeChatEvents(
  events: readonly ChatEvent[],
  scope: TopicScope,
): Uint8Array {
  if (!events.length || events.length > limits.batchEvents)
    throw Error("Event batch limit");
  events.forEach((event) => validateEvent(event, scope));
  return writeChatIPC(events);
}
/** Focused fixture/history decoder. Live adapters reuse the SDK decoder. */
export function decodeChatEvents(
  ipc: Uint8Array,
  scope: TopicScope,
): readonly ChatEvent[] {
  if (ipc.byteLength > limits.readBatchBytes)
    throw Error("Encoded batch byte limit");
  // Inspect entry pairs before Map conversion: Map alone silently collapses duplicate keys.
  return decodeChatTable(
    decodeBinaryArrowIPC(ipc, chatExtractionOptions),
    scope,
  );
}
/** Use the SDK's already decoded table; never re-encode live data to decode it.
 * Callers must select chatExtractionOptions so duplicate Map keys remain visible.
 */
export function decodeChatTable(
  table: Table,
  scope: TopicScope,
  source: "live" | "history-page" = "live",
): readonly ChatEvent[] {
  return decodeChatFrame(table, scope, source).events;
}
export function decodeChatFrame(
  table: Table,
  scope: TopicScope,
  source: "live" | "history-page" = "live",
) {
  if (
    table.numRows >
    (source === "history-page"
      ? limits.historyPageEvents
      : limits.readBatchEvents)
  )
    throw Error("Event batch limit");
  const decoders = namedDecoders(table.schema.fields, fields);
  let bytes = 0;
  const events = table.toArray().map((raw) => {
    const row = Object.fromEntries(
      decoders.map(([name, decode]) => [name, decode(raw[name])]),
    );
    const pairs = row.attributes;
    if (!Array.isArray(pairs) || pairs.length > limits.attributes)
      throw Error("Attribute map limit");
    const attributes = new Map<string, unknown>();
    for (const [key, value] of pairs) {
      if (attributes.has(key)) throw Error("Duplicate attribute key");
      attributes.set(key, value);
    }
    const checked = checkedEvent({ ...row, attributes }, scope);
    bytes += checked.bytes;
    return checked.event;
  });
  return { events, bytes };
}
