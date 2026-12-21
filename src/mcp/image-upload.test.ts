import { createHash } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import helsinki from "../account/helsinki.json";
import { uploadImage } from "./image-upload";

const catalog = "11111111-1111-4111-8111-111111111111";
const id = "22222222-2222-4222-8222-222222222222";
const png = Buffer.from("89504e470d0a1a0a", "hex");
const input = { filename: "report.png", data: png.toString("base64") };
const digest = createHash("sha256").update(png).digest();
function fixture() {
  const descriptor = {
    id,
    catalog_id: catalog,
    state: "pending",
    filename: input.filename,
    bytes: png.length,
    media_type: "image/png",
    sha256: digest.toString("hex"),
  };
  const upload = {
    method: "PUT",
    url:
      helsinki.assets +
      "/bucket/_asset_uploads/" +
      id +
      "/original?signature=fixture",
    expires_at: Math.floor(Date.now() / 1000) + 60,
    headers: {
      "if-none-match": "*",
      "content-type": "image/png",
      "x-amz-checksum-sha256": digest.toString("base64"),
    },
  };
  const control = vi.fn(async (op: Record<string, unknown>) =>
    op.op === "create"
      ? { asset: descriptor, upload }
      : { asset: { ...descriptor, state: "ready" } },
  );
  const put = vi.fn(async () => new Response(null, { status: 200 }));
  const run = (active = () => true) =>
    uploadImage(
      input,
      catalog,
      control,
      active,
      new AbortController().signal,
      put,
    );
  return { run, put, control, upload, descriptor };
}
describe("owner image upload", () => {
  it("binds one object write to the matching ready descriptor", async () => {
    const f = fixture();
    expect((await f.run()).attachment_id).toBe(id);
    expect(f.control.mock.calls.map(([op]) => op.op)).toEqual([
      "create",
      "complete",
    ]);
    expect(f.put).toHaveBeenCalledOnce();
    expect(f.put).toHaveBeenCalledWith(
      new URL(f.upload.url),
      expect.objectContaining({
        credentials: "omit",
        redirect: "error",
        method: "PUT",
      }),
    );
  });
  it("rejects foreign storage, changed catalog, or a stale writer before PUT", async () => {
    for (const mode of ["origin", "catalog", "stale"]) {
      const f = fixture();
      let observations = 0;
      if (mode === "origin")
        f.upload.url =
          "https://example.test/bucket/_asset_uploads/" +
          id +
          "/original?fixture";
      if (mode === "catalog") f.descriptor.catalog_id = id;
      await expect(
        f.run(() => mode !== "stale" || ++observations === 1),
      ).rejects.toThrow();
      expect(f.put).not.toHaveBeenCalled();
      expect(f.control).toHaveBeenCalledOnce();
    }
  });
  it("does not repeat an uncertain PUT or completion", async () => {
    for (const failing of ["put", "complete"]) {
      const f = fixture();
      if (failing === "put") f.put.mockRejectedValueOnce(Error("disconnected"));
      else
        f.control
          .mockImplementationOnce(async () => ({
            asset: f.descriptor,
            upload: f.upload,
          }))
          .mockRejectedValueOnce(Error("disconnected"));
      await expect(f.run()).rejects.toThrow("disconnected");
      expect(f.put).toHaveBeenCalledOnce();
      expect(f.control).toHaveBeenCalledTimes(failing === "put" ? 1 : 2);
    }
  });
});
