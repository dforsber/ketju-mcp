import { machineFetch } from "./tls";
// Signed storage credentials stay inside this adapter. Each control call and
// the single object PUT are bound to the original owner conversation.
import { maxBytes } from "../artifacts/protocol";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { Attachment } from "../chat/schema";
import helsinki from "../account/helsinki.json";

const MAX = 512 * 1024;
export const imageInput = z.strictObject({
  filename: z
    .string()
    .min(1)
    .max(255)
    .refine((v) => !/[\\/\p{Cc}]/u.test(v) && v !== "." && v !== ".."),
  data: z
    .base64()
    .min(4)
    .max(4 * Math.ceil(MAX / 3)),
});
type Control = (op: Record<string, unknown>) => Promise<unknown>;
const asset = z.object({
  id: z.uuid(),
  catalog_id: z.uuid(),
  state: z.string(),
  filename: z.string(),
  bytes: z.int(),
  media_type: z.string(),
  sha256: z.string(),
});
const signed = z.object({
  method: z.literal("PUT"),
  url: z.string().max(8192),
  headers: z.record(z.string(), z.string()),
  expires_at: z.int(),
});
function media(bytes: Buffer) {
  if (bytes.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex")))
    return "image/png";
  if (bytes.subarray(0, 3).equals(Buffer.from("ffd8ff", "hex")))
    return "image/jpeg";
  if (
    bytes.toString("ascii", 0, 4) === "RIFF" &&
    bytes.toString("ascii", 8, 12) === "WEBP"
  )
    return "image/webp";
  if (["GIF87a", "GIF89a"].includes(bytes.toString("ascii", 0, 6)))
    return "image/gif";
  throw Error("Unsupported raster image");
}
export async function uploadImage(
  input: z.infer<typeof imageInput>,
  catalog: string,
  control: Control,
  active: () => boolean,
  signal: AbortSignal,
  put: typeof fetch = machineFetch,
): Promise<Attachment> {
  const bytes = Buffer.from(input.data, "base64");
  if (bytes.length > MAX || bytes.toString("base64") !== input.data)
    throw Error("Invalid image");
  return upload(bytes, input.filename, media(bytes), catalog, control, active, signal, put);
}

export async function uploadArtifact(
  bytes: Buffer, catalog: string, control: Control, active: () => boolean,
  signal: AbortSignal, put: typeof fetch = machineFetch,
) {
  if (!bytes.length || bytes.length > maxBytes) throw Error("Invalid HTML size");
  return upload(bytes, "report.html", "text/html", catalog, control, active, signal, put);
}

async function upload(
  bytes: Buffer, filename: string, mime: string, catalog: string, control: Control,
  active: () => boolean, signal: AbortSignal, put: typeof fetch,
): Promise<Attachment> {
  const digest = createHash("sha256").update(bytes).digest();
  const spec = {
    filename,
    bytes: bytes.length,
    media_type: mime,
    sha256: digest.toString("hex"),
  };
  const check = () => {
    signal.throwIfAborted();
    if (!active()) throw Error("Conversation changed");
  };
  const descriptor = (a: z.infer<typeof asset>, state: string) => {
    if (
      a.catalog_id !== catalog ||
      a.state !== state ||
      a.filename !== spec.filename ||
      a.bytes !== bytes.length ||
      a.media_type !== mime ||
      a.sha256 !== spec.sha256
    )
      throw Error("Invalid asset descriptor");
  };
  check();
  const created = z
    .object({ asset, upload: signed })
    .parse(await control({ op: "create", ...spec }));
  descriptor(created.asset, "pending");
  const id = created.asset.id,
    { headers } = created.upload,
    url = new URL(created.upload.url);
  const now = Math.floor(Date.now() / 1000);
  if (
    url.origin !== helsinki.assets ||
    url.username ||
    url.password ||
    url.hash ||
    !url.search ||
    !url.pathname.endsWith("/_asset_uploads/" + id + "/original") ||
    created.upload.expires_at <= now ||
    created.upload.expires_at > now + 900 ||
    Object.keys(headers).some(
      (h) =>
        ![
          "content-type",
          "if-none-match",
          "x-amz-checksum-sha256",
          "x-amz-sdk-checksum-algorithm",
        ].includes(h),
    ) ||
    headers["content-type"] !== mime ||
    headers["if-none-match"] !== "*" ||
    headers["x-amz-checksum-sha256"] !== digest.toString("base64") ||
    (headers["x-amz-sdk-checksum-algorithm"] &&
      headers["x-amz-sdk-checksum-algorithm"] !== "SHA256")
  )
    throw Error("Unexpected object target");
  check();
  const response = await put(url, {
    method: "PUT",
    body: new Uint8Array(bytes),
    headers,
    credentials: "omit",
    redirect: "error",
    signal,
  });
  await response.body?.cancel();
  if (!response.ok) throw Error("Unconfirmed upload");
  check();
  const ready = z
    .object({ asset })
    .parse(await control({ op: "complete", asset_id: id })).asset;
  descriptor(ready, "ready");
  if (ready.id !== id) throw Error("Asset changed");
  check();
  return {
    attachment_id: id,
    storage_ref: "asset:" + id,
    name: spec.filename,
    mime_type: mime,
    size_bytes: BigInt(bytes.length),
    width: null,
    height: null,
    duration_ms: null,
    thumbnail_ref: null,
  };
}
