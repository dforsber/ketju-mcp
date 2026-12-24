// @vitest-environment node
import { expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { eventDraft } from "../chat/schema";
import { channelApps } from "../widgets/authoring";
import type { Message } from "../model";
import {
  artifacts,
  manifest,
  verifiedSource,
  type Operation,
} from "./protocol";

const author = crypto.randomUUID(),
  peer = crypto.randomUUID(),
  channel = { id: crypto.randomUUID() };
const workspace = crypto.randomUUID();
const source = '<script>let active = "✦"</script>';
function revision(base?: string) {
  return {
    title: "Example",
    base,
    asset: crypto.randomUUID(),
    sha256: createHash("sha256").update(source).digest("hex"),
  };
}
function row(
  op: Operation,
  n: number,
  root?: Message,
  actor = author,
  recipient?: string,
): Message {
  const id = crypto.randomUUID(),
    body = manifest(op),
    reply_to = root?.message_id ?? "";
  const event = eventDraft({
    workspace_id: workspace,
    channel_id: channel.id,
    event_type: "message.created",
    actor_id: actor,
    event_id: crypto.randomUUID(),
    message_id: id,
    occurred_at: BigInt(n) * 1000n,
    logical_clock: 1n,
    body_format: "plain",
    body,
    recipient_id: recipient ?? null,
    thread_root_id: reply_to || null,
    reply_to_id: reply_to || null,
    attachments:
      "asset" in op
        ? [
            {
              attachment_id: op.asset,
              storage_ref: "asset:" + op.asset,
              name: "report.html",
              mime_type: "text/html",
              size_bytes: BigInt(Buffer.byteLength(source)),
              width: null,
              height: null,
              duration_ms: null,
              thumbnail_ref: null,
            },
          ]
        : [],
  });
  return {
    message_id: id,
    channel_id: channel.id,
    sender_id: actor,
    sender_kind: "agent",
    sender_name: "Agent",
    sent_at: new Date(n).toISOString(),
    body,
    reply_to,
    source: event,
  };
}
it("orders delayed replies, rejects foreign and conflicting revisions and keeps the original bytes on restore", async () => {
  const root = row(revision(), 1),
    base = root.message_id;
  const other = row(revision(base), 2, root, peer);
  const edit = row(revision(base), 3, root),
    stale = row(revision(base), 4, root);
  const restore = row({ base: edit.message_id, restore: base }, 5, root);
  const item = artifacts(
    [restore, other, stale, edit, edit, root],
    channel,
    peer,
  ).get(base)!;
  expect(item.versions.map((v) => v.row)).toEqual([root, edit, restore]);
  expect(item.latest.content).toBe(root);
  expect(item.latest.restoredFrom).toBe(base);
  const html = (s: string) => new Blob([s], { type: "text/html" });
  expect(await verifiedSource(html(source), item.latest)).toBe(source);
  await expect(
    verifiedSource(html(source.replace("let", "var")), item.latest),
  ).rejects.toThrow();
  expect(
    artifacts([restore, edit, { ...root, deleted: true }], channel, peer).size,
  ).toBe(0);
});
it("requires a matching immutable creation and a private conversation for directed events", () => {
  const dm = row(revision(), 1, undefined, author, peer);
  const direct = {
    ...channel,
    kind: "direct" as const,
    members: [author, peer],
  };
  expect(artifacts([dm], channel, peer).size).toBe(0);
  expect(artifacts([dm], direct, "outsider").size).toBe(0);
  expect(artifacts([dm], direct, peer).size).toBe(1);
  expect(artifacts([dm], direct, author).size).toBe(1);
  const event = dm.source!;
  for (const modified of [
    { ...event, actor_id: peer },
    { ...event, event_type: "message.edited" as const },
    { ...event, attachments: [] },
    { ...event, body: "changed" },
  ])
    expect(artifacts([{ ...dm, source: modified }], direct, peer).size).toBe(0);
});
it("does not allow a different author to change placement or resurrect an archive", () => {
  const root = row(revision(), 1);
  const pin = row({ pinned: true }, 2, root, peer);
  const archive = row({ archived: true }, 3, root);
  const again = row({ pinned: true }, 4, root);
  expect(
    artifacts([root, pin], channel, author).get(root.message_id)?.pinned,
  ).toBe(false);
  expect(
    artifacts([root, pin, archive, again], channel, author).get(
      root.message_id,
    ),
  ).toMatchObject({ archived: true, pinned: false });
});
it("keeps the SDK target fixed and sends complete HTML without rich text conversion", async () => {
  const call = vi.fn(async () => ({ structuredContent: {} }));
  const app = channelApps(call, channel.id);
  const document = { channel_id: workspace, title: "Report", html: source };
  await app.artifacts.publish(document, "request");
  expect(call).toHaveBeenCalledWith({
    name: "publish_artifact",
    arguments: { ...document, channel_id: channel.id, request_id: "request" },
  });
  await app.artifacts.restore("root", "new", "old", "request2");
  expect(call).toHaveBeenLastCalledWith({
    name: "restore_artifact",
    arguments: {
      channel_id: channel.id,
      message_id: "root",
      base_version: "new",
      version_id: "old",
      request_id: "request2",
    },
  });
});
