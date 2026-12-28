// @vitest-environment node
import { it, expect, vi } from "vitest";
import { SessionFailure } from "./session-cache";
import { BoundWriteFailure } from "../stream/transport";
import { Outbox } from "./outbox";
import { eventDraft, type ChatEvent } from "../chat/schema";
import { id } from "../directory/test-fixtures";

function fixture() {
  const submit = vi.fn(
    async (
      _key: string,
      _generation: object,
      _events: ChatEvent[],
      _signal: AbortSignal,
    ) => true,
  );
  const box = new Outbox(submit);
  const gen = {};
  const add = (
    channel: string,
    request_id: string,
    signal = new AbortController().signal,
  ) =>
    box.enqueue(channel, gen, [{ request_id }], signal, () =>
      eventDraft({
        workspace_id: id(1),
        channel_id: channel,
        actor_id: id(2),
        event_id: crypto.randomUUID(),
        message_id: crypto.randomUUID(),
        event_type: "message.created",
        logical_clock: 1n,
        occurred_at: 10n,
        body: request_id,
        body_format: "markdown-v1",
      }),
    );
  return { submit, box, add };
}

it("isolates cancellation and deduplicates an in-flight send", async () => {
  const { submit, box, add } = fixture();
  submit.mockImplementationOnce(
    (_k, _g, _e, signal) =>
      new Promise((resolve) =>
        signal.addEventListener("abort", () => resolve(false), { once: true }),
      ),
  );
  const abort = new AbortController();
  const first = add(id(3), "cancelled", abort.signal);
  const duplicate = add(id(3), "cancelled");
  const sibling = add(id(3), "live");
  expect(submit).toHaveBeenCalledTimes(2);
  abort.abort();
  expect((await first)[0].status).toBe("unconfirmed");
  expect(await duplicate).toEqual(await first);
  expect((await sibling)[0].status).toBe("accepted");
  expect(submit.mock.calls[1][3].aborted).toBe(false);
  expect(() => add(id(3), "never", abort.signal)).toThrow();
  box.close();
  expect(() => add(id(3), "closed")).toThrow();
});

it("protects pending receipts under pressure and frees them on shutdown", async () => {
  const { submit, box, add } = fixture();
  submit.mockImplementation(() => new Promise(() => {}));
  const pending = Array.from({ length: 512 }, (_, i) =>
    add(id(3), "item-" + i),
  );
  expect(() => add(id(3), "over")).toThrow(/pending/);
  const copy = add(id(3), "item-0");
  expect(() => add(id(4), "item-0")).toThrow(/different content/);
  box.close();
  expect(submit.mock.calls.every((c) => c[3].aborted)).toBe(true);
  expect(await copy).toEqual(await pending[0]);
  expect(
    (await Promise.all(pending)).every(([r]) => r.status === "unconfirmed"),
  ).toBe(true);
  expect(submit).toHaveBeenCalledTimes(512);
});

it("keeps an unresolved receipt while completed calls turn over", async () => {
  const { submit, box, add } = fixture();
  submit.mockImplementationOnce(() => new Promise(() => {}));
  const first = add(id(3), "slow");
  for (let i = 0; i < 520; i++) await add(id(3), "fast-" + i);
  const duplicate = add(id(3), "slow");
  box.close();
  expect(await duplicate).toEqual(await first);
  expect(submit).toHaveBeenCalledTimes(521);
});

it("distinguishes a setup refusal before writing from an ambiguous HTTP result after submission", async () => {
  const { submit, add } = fixture();
  submit.mockRejectedValueOnce(new SessionFailure("slow_down"));
  expect(await add(id(3), "before")).toMatchObject([
    { status: "not_sent", reason: "slow_down" },
  ]);
  submit.mockRejectedValueOnce(new SessionFailure("permission_denied",403,"bind"));
  expect(await add(id(3), "denied before send")).toMatchObject([{status:"not_sent",code:"permission_denied",http_status:403}]);
  submit.mockRejectedValueOnce(new BoundWriteFailure("http", 503));
  const result = await add(id(3), "after");
  expect(result).toMatchObject([
    {
      status: "unconfirmed",
      http_status: 503,
      code: "upstream_unavailable",
      failure: "http",
      event_id: expect.any(String),
    },
  ]);
  expect(await add(id(3), "after")).toEqual(result);
  expect(submit).toHaveBeenCalledTimes(3);
});

it("reports the exact event for every item in an uncertain batch", async () => {
  const { submit, box } = fixture();
  submit.mockRejectedValueOnce(new BoundWriteFailure("http", 503));
  const result = await box.enqueue(
    id(3),
    {},
    [{ request_id: "a" }, { request_id: "b" }],
    new AbortController().signal,
    () =>
      eventDraft({
        workspace_id: id(1),
        channel_id: id(3),
        actor_id: id(2),
        message_id: crypto.randomUUID(),
        event_id: crypto.randomUUID(),
        event_type: "message.created",
        logical_clock: 1n,
        occurred_at: 10n,
        body: "hello",
        body_format: "plain",
      }),
  );
  const events = submit.mock.calls[0][2];
  expect(result.map((r) => r.event_id)).toEqual(events.map((e) => e.event_id));
  expect(result).toMatchObject(
    events.map((e) => ({
      event_id: e.event_id,
      message_id: e.message_id,
      batch_request_id: events[0].event_id,
      status: "unconfirmed",
    })),
  );
});
