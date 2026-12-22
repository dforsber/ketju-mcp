import { expect, it } from "vitest";
import { existingImage, richBody } from "./rich-message";
import type { Message } from "../model";
import { eventDraft } from "../chat/schema";
it("serializes static HTML for the existing markdown renderer", () => {
  const html =
    '<h2>Results</h2><p><strong>Good</strong> <a href="https://example.org/">report</a></p><script>hidden</script><img src="https://tracking.invalid/"><a href="javascript:bad()">label</a>';
  const result = richBody({ body: html, format: "html" }, "plain");
  expect(result.body_format).toBe("markdown-v1");
  expect(result.body).toContain("## Results");
  expect(result.body).toContain("**Good**");
  expect(result.body).toContain("[report](<https://example.org/>)");
  expect(result.body).not.toMatch(/hidden|tracking|javascript|<script/);
  expect(richBody({ body: "<i>example</i>" }, "plain")).toEqual({
    body: "<i>example</i>",
    body_format: "plain",
  });
  expect(() =>
    richBody({ body: "<script>hidden</script>", format: "html" }, "plain"),
  ).toThrow();
});
it("only reuses a visible raster asset from the destination conversation", () => {
  const id = crypto.randomUUID();
  const file = {
    attachment_id: id,
    storage_ref: "asset:" + id,
    name: "plot.png",
    mime_type: "image/png",
    size_bytes: 123n,
    width: null,
    height: null,
    thumbnail_ref: null,
    duration_ms: null,
  };
  const msg: Message = {
    message_id: id,
    channel_id: id,
    sender_id: id,
    sender_name: "Buddy",
    sender_kind: "agent",
    body: "plot",
    reply_to: "",
    sent_at: "0",
    source: {
      ...eventDraft({
        event_id: id,
        event_type: "message.created",
        workspace_id: id,
        actor_id: id,
        occurred_at: 1n,
        logical_clock: 1n,
      }),
      attachments: [file],
    },
  };
  expect(existingImage([msg], id)).toEqual([file]);
  for (const rows of [[], [{ ...msg, deleted: true }]])
    expect(() => existingImage(rows, id)).toThrow();
  expect(() => existingImage([msg], crypto.randomUUID())).toThrow();
});

it("keeps literal media URLs intact in HTML report prose and handles explicit link labels", () => {
  const url = "https://my-site.example/video-clips/a_b.mp4";
  const { body } = richBody(
    {
      format: "html",
      body: "<p>Clip (" + url + '). <a href="' + url + '">' + url + "</a></p>",
    },
    "plain",
  );
  expect(body).toContain("(<" + url + ">).");
  expect(body).toContain("](<" + url + ">)");
});
