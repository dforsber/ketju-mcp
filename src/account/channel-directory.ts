/** Display records only. Native admission enforces all row/column permissions. */
export type ChannelDirectoryRequest = {
  tenant_id: number;
  after: string | null;
  search: string;
  limit: number;
};
export type ChannelDirectoryRecord = {
  id: string;
  tenant_id: number;
  catalog_id: string;
  topic_id: number;
  name: string;
  description: string;
  visibility: "public" | "private" | "direct";
  creator_id: string;
  first_participant: string | null;
  second_participant: string | null;
  reader_role_id: string | null;
  writer_role_id: string | null;
  manager_role_id: string | null;
};
export type ChannelDirectoryPage = {
  items: ChannelDirectoryRecord[];
  next: string | null;
};
const encoder = new TextEncoder();
const object = (v: unknown): v is Record<string, unknown> =>
  !!v && typeof v === "object" && !Array.isArray(v);
const uuid = (v: unknown): v is string =>
  typeof v === "string" &&
  v !== "00000000-0000-0000-0000-000000000000" &&
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(v);
const text = (v: unknown, max: number, empty = false): v is string =>
  typeof v === "string" &&
  (empty || !!v) &&
  encoder.encode(v).length <= max &&
  !/[\u0000-\u001f\u007f-\u009f]/.test(v);
export function parseChannelDirectoryPage(
  value: unknown,
  catalog: string,
  request: ChannelDirectoryRequest,
): ChannelDirectoryPage | undefined {
  if (
    !object(value) ||
    !Array.isArray(value.items) ||
    value.items.length > request.limit
  )
    return;
  const items: ChannelDirectoryRecord[] = [];
  let previous = request.after;
  for (const row of value.items) {
    if (
      !object(row) ||
      !uuid(row.id) ||
      (previous !== null && row.id <= previous) ||
      row.tenant_id !== request.tenant_id ||
      row.catalog_id !== catalog ||
      !Number.isInteger(row.topic_id) ||
      (row.topic_id as number) < 1 ||
      (row.topic_id as number) > 0xffffffff ||
      !text(row.name, 320) ||
      [...row.name].length > 80 ||
      /[\p{White_Space}#/\\]/u.test(row.name) ||
      typeof row.description !== "string" ||
      encoder.encode(row.description).length > 4096 ||
      row.description.includes("\0") ||
      !text(row.creator_id, 256) ||
      ![row.reader_role_id, row.writer_role_id, row.manager_role_id].every(
        (v) => v === null || uuid(v),
      )
    )
      return;
    if (row.visibility === "direct") {
      if (
        !text(row.first_participant, 256) ||
        !text(row.second_participant, 256) ||
        // Compare Unicode scalar values as native UTF-8 ordering does, not UTF-16.
        scalarCompare(row.first_participant, row.second_participant) >= 0 ||
        ![row.first_participant, row.second_participant].includes(
          row.creator_id,
        )
      )
        return;
    } else if (
      (row.visibility !== "public" && row.visibility !== "private") ||
      row.first_participant !== null ||
      row.second_participant !== null
    )
      return;
    items.push({
      id: row.id,
      tenant_id: row.tenant_id as number,
      catalog_id: row.catalog_id as string,
      topic_id: row.topic_id as number,
      name: row.name,
      description: row.description,
      visibility: row.visibility as ChannelDirectoryRecord["visibility"],
      creator_id: row.creator_id,
      first_participant: row.first_participant as string | null,
      second_participant: row.second_participant as string | null,
      reader_role_id: row.reader_role_id as string | null,
      writer_role_id: row.writer_role_id as string | null,
      manager_role_id: row.manager_role_id as string | null,
    });
    previous = row.id;
  }
  if (
    value.next !== null &&
    (items.length !== request.limit || !items.length || value.next !== previous)
  )
    return;
  return { items, next: value.next as string | null };
}
export function scalarCompare(a: string, b: string): number {
  const left = Array.from(a, (c) => c.codePointAt(0)!),
    right = Array.from(b, (c) => c.codePointAt(0)!);
  for (let i = 0; i < Math.min(left.length, right.length); i++)
    if (left[i] !== right[i]) return left[i] - right[i];
  return left.length - right.length;
}
