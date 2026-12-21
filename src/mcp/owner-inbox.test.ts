// @vitest-environment node
import { expect, it, vi } from "vitest";
import { id } from "../directory/test-fixtures";
import { OwnerInbox } from "./owner-inbox";
import type { OwnerReader } from "./channel-history";

const dm = id(50);
const page = (n: number) => ({
  channel_id: dm,
  untrusted: true,
  messages: [
    {
      id: id(n),
      sender_id: id(5),
      micros: n,
      thread_id: "",
      body: "owner message",
    },
  ],
  next: { message: id(n), micros: n },
});
it("bounds work on a long gap and preserves the continuation and the old marker", async () => {
  const load = vi.fn<OwnerReader["page"]>(async (before) =>
    page((before?.micros ?? 100) - 1),
  );
  const remember = vi.fn();
  const inbox = new OwnerInbox(
    dm,
    { page: load, remember, last: id(7) },
    () => true,
    () => false,
  );
  await inbox.recover(() => {});
  expect(load).toHaveBeenCalledTimes(4);
  expect(inbox.status).toBe("partial");
  expect(inbox.older).toEqual({ message: id(96), micros: 96 });
  expect(inbox.merge([]).map((m) => m.message_id)).toEqual(
    [96, 97, 98, 99].map((n) => id(n)),
  );
  inbox.delivered(id(99));
  expect(remember).not.toHaveBeenCalled();
  expect((await inbox.page(inbox.older)).messages[0].id).toBe(id(95));
  expect(inbox.older?.message).toBe(id(95));
  load.mockResolvedValueOnce({ ...page(7), next: null });
  await inbox.page(inbox.older);
  expect(inbox.status).toBe("ready");
  expect(remember).not.toHaveBeenCalled();
  inbox.delivered(id(99));
  expect(remember).toHaveBeenCalledWith(id(99));
});
it("shares an in-flight page, discards late results and cancels when retired", async () => {
  let finish!: () => void;
  const gate = new Promise<void>((resolve) => {
    finish = resolve;
  });
  const load = vi.fn<OwnerReader["page"]>(async () => {
    await gate;
    return page(89);
  });
  const inbox = new OwnerInbox(
    dm,
    { page: load, remember: vi.fn() },
    () => true,
    () => false,
  );
  const updated = vi.fn();
  const recovery = inbox.recover(updated);
  const manual = inbox.page(null);
  expect(load).toHaveBeenCalledOnce();
  expect(() => inbox.page(page(75).next)).toThrow();
  inbox.close();
  expect(load.mock.calls[0][1].aborted).toBe(true);
  finish();
  await expect(manual).rejects.toThrow();
  await recovery;
  expect(updated).not.toHaveBeenCalled();
  expect(inbox.merge([])).toEqual([]);
});
it("removes recovered content on live mutation evidence and ignores a retired grant", async () => {
  let changed = false,
    active = true;
  const inbox = new OwnerInbox(
    dm,
    { page: async () => page(89), remember: vi.fn() },
    () => active,
    () => changed,
  );
  await inbox.recover(() => {});
  const live: never[] = [];
  const old = inbox.merge(live);
  expect(old).toHaveLength(1);
  expect(inbox.merge(live)).toBe(old);
  changed = true;
  expect(inbox.merge([])).toEqual([]);
  active = false;
  expect(() => inbox.page(null)).toThrow();
});
