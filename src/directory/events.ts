import { isWellFormedText } from "../unicode";
import { field, int32, uint16, uint32, uint64, utf8, tableFromArrays, tableToIPC, type Table, type ExtractionOptions } from "@uwdata/flechette";
import { parseChannelDirectoryPage, type ChannelDirectoryRecord } from "../account/channel-directory";
import { namedDecoders } from "../chat/wire";

export type DirectoryScope = Readonly<{ tenantId: number; catalogId: string }>;
export type DirectoryEvent = Readonly<
  ChannelDirectoryRecord & {
    schema_version: number;
    event_id: string;
    revision: bigint;
    operation: "put" | "delete" | "profile";
    actor_id: string;
  }
>;
const types = {
  schema_version: uint16(),
  event_id: utf8(),
  revision: uint64(),
  operation: utf8(),
  actor_id: utf8(),
  id: utf8(),
  tenant_id: int32(),
  catalog_id: utf8(),
  topic_id: uint32(),
  name: utf8(),
  description: utf8(),
  visibility: utf8(),
  creator_id: utf8(),
  first_participant: utf8(),
  second_participant: utf8(),
  reader_role_id: utf8(),
  writer_role_id: utf8(),
  manager_role_id: utf8(),
};
export const directoryFieldNames: readonly string[] = Object.freeze(
  Object.keys(types),
);
const keys = directoryFieldNames;
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const encoder = new TextEncoder();
export const directoryExtractionOptions: ExtractionOptions = Object.freeze({
  useBigInt: true,
});
const limits = { batchEvents: 256, batchBytes: 1024 * 1024, readEvents: 4096 };

/** Shape/scope validation is not authorization. Native RLS/CLS must bind the
 * exact channel/resource and actor before an event reaches this projection. */
export function validateDirectoryEvent(
  value: unknown,
  scope: DirectoryScope,
): DirectoryEvent {
  if (!value || typeof value !== "object")
    throw Error("Invalid directory event");
  const row = value as DirectoryEvent;
  if (
    Object.keys(row).length !== keys.length ||
    keys.some((k) => !Object.hasOwn(row, k))
  )
    throw Error("Invalid directory fields");
  if (
    row.schema_version !== 1 ||
    typeof row.event_id !== "string" ||
    !uuid.test(row.event_id) ||
    row.event_id === "00000000-0000-0000-0000-000000000000" ||
    typeof row.revision !== "bigint" ||
    row.revision < 1n ||
    row.revision >= 1n << 64n ||
    !["put", "delete", "profile"].includes(row.operation) ||
    (row.operation === "profile") !== (row.id === scope.catalogId) ||
    typeof row.actor_id !== "string" ||
    !row.actor_id ||
    row.actor_id.length > 256 ||
    encoder.encode(row.actor_id).length > 256 ||
    /[\u0000-\u001f\u007f-\u009f]/.test(row.actor_id)
  )
    throw Error("Invalid directory event identity");
  // Bound text before UTF-8 conversion and reject invalid Unicode instead of
  // silently replacing it during Arrow serialization.
  if (
    Object.values(row).some(
      (v) =>
        typeof v === "string" &&
        (v.length > 4096 || !isWellFormedText(v)),
    )
  )
    throw Error("Invalid directory text");
  const page = parseChannelDirectoryPage(
    { items: [row], next: null },
    scope.catalogId,
    { tenant_id: scope.tenantId, after: null, search: "", limit: 1 },
  );
  if (
    !page ||
    !Number.isInteger(scope.tenantId) ||
    scope.tenantId < 1 ||
    scope.tenantId > 2147483647 ||
    !uuid.test(scope.catalogId)
  )
    throw Error("Invalid directory record or scope");
  return row;
}

export function encodeDirectoryEvents(
  events: readonly DirectoryEvent[],
  scope: DirectoryScope,
): Uint8Array {
  if (!events.length || events.length > limits.batchEvents)
    throw Error("Directory batch limit");
  events.forEach((event) => validateDirectoryEvent(event, scope));
  const columns = Object.fromEntries(
    keys.map((key) => [
      key,
      events.map((event) => event[key as keyof DirectoryEvent]),
    ]),
  );
  const ipc = tableToIPC(tableFromArrays(columns, { types }), {});
  if (!ipc || ipc.byteLength > limits.batchBytes)
    throw Error("Directory batch byte limit");
  return ipc;
}

/** Consume the SDK's decoded Arrow table directly; no re-encoding or JSON. */
export function decodeDirectoryTable(
  table: Table,
  scope: DirectoryScope,
): readonly DirectoryEvent[] {
  if (table.numRows > limits.readEvents) throw Error("Directory batch limit");
  const decoders = namedDecoders(
    table.schema.fields,
    Object.entries(types).map(([name, type]) => field(name, type)),
  );
  return table
    .toArray()
    .map((raw) =>
      Object.freeze(
        validateDirectoryEvent(
          Object.fromEntries(
            decoders.map(([name, decode]) => [name, decode(raw[name])]),
          ),
          scope,
        ),
      ),
    );
}
