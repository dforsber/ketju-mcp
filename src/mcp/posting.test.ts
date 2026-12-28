// @vitest-environment node
import { afterEach, expect, it, vi } from "vitest";
import { id } from "../directory/test-fixtures";
import { sessionPosting } from "./posting";

afterEach(() => vi.useRealTimers());
function setup() {
  const life = new AbortController();
  const now = Date.now();
  const pending = {
    status: "pending",
    revision: 1,
    decisionDeadline: now + 300000,
    expires: now + 900000,
  };
  let decision: Record<string, unknown> = pending;
  const invoke = vi.fn(async (session: string, request: string) => ({
    session,
    request,
    ...decision,
  }));
  const gate = sessionPosting(id(2), invoke, life.signal, () => now + 1000000);
  return {
    gate,
    invoke,
    life,
    pending,
    set: (value: Record<string, unknown>) => {
      decision = value;
    },
    approve: (value = {}) => {
      decision = {
        ...pending,
        status: "approved",
        revision: 2,
        ...value,
      };
    },
  };
}

it("freezes the approved request without renewal and expires locally", async () => {
  vi.useFakeTimers();
  const { gate, invoke, approve } = setup();
  const first = await gate.control("request");
  approve();
  const [a, b] = await Promise.all([
    gate.control("status"),
    gate.control("status"),
  ]);
  expect(a).toEqual(b);
  expect(a.reference).toEqual(first.reference);
  expect(gate.approval()).toBe(invoke.mock.calls[0][1]);
  expect(JSON.stringify(a)).not.toContain(gate.approval());
  vi.advanceTimersByTime(900001);
  expect(gate.approval()).toBeUndefined();
  expect((await gate.control("request")).status).toBe("expired");
  expect(invoke).toHaveBeenCalledTimes(2);
});
it("keeps a reply-only approval limited to replies throughout the session", async () => {
  const {gate, pending, set, approve} = setup();
  set({...pending, posting_mode: "reply"});
  expect(await gate.control("request")).toMatchObject({posting_mode: "reply"});
  approve({posting_mode: "reply"});
  await gate.control("status");
  expect(gate.allowed() && gate.repliesOnly()).toBe(true);
  approve();
  await expect(gate.control("status")).rejects.toThrow();
  expect(gate.allowed()).toBe(false);
});

it("checks session, request, frozen deadlines and unexpected credentials and discards malformed grants", async () => {
  for (const change of [
    { session: id(4) },
    { request: id(3) },
    { expires: Date.now() + 1200000 },
    { decisionDeadline: Date.now() + 1000 },
    { revision: 1 },
    { ticketUntil: Date.now() + 30000 },
    { token: "f".repeat(64) },
  ]) {
    const { gate, approve } = setup();
    await gate.control("request");
    approve(change);
    await expect(gate.control("status")).rejects.toThrow();
    expect(gate.allowed()).toBe(false);
  }
});
it("fails closed on a denied or revoked decision without opening another request", async () => {
  for (const status of ["denied", "cancelled", "revoked"]) {
    const { gate, approve, set, pending, invoke } = setup();
    await gate.control("request");
    if (status === "revoked") {
      approve();
      await gate.control("status");
    }
    set({ ...pending, status, revision: status === "revoked" ? 3 : 2 });
    const result = await gate.control(
      status === "cancelled" ? "cancel" : "status",
    );
    expect(result.status).toBe(status);
    expect(gate.allowed()).toBe(false);
    const count = invoke.mock.calls.length;
    expect((await gate.control("request")).status).toBe(status);
    expect(invoke).toHaveBeenCalledTimes(count);
  }
});

it.each(["approved", "denied"] as const)(
  "recovers a late %s decision rather than issuing a new request",
  async (status) => {
    vi.useFakeTimers();
    const { gate, approve, set, pending } = setup();
    const first = await gate.control("request");
    vi.advanceTimersByTime(301000);
    if (status === "approved") approve();
    else set({ ...pending, status, revision: 2 });
    expect(await gate.control("request")).toMatchObject({
      status,
      reference: first.reference,
    });
    expect(gate.allowed()).toBe(status === "approved");
  },
);

it.each(["request", "status"] as const)(
  "restores an existing grant on the first explicit %s without prompting",
  async (action) => {
    const expires = Date.now() + 86400000;
    const invoke = vi.fn(
      async (session: string, request: string, op: string) => {
        expect(op).toBe("resume");
        return {
          session,
          request,
          status: "approved",
          revision: 2,
          expires,
          decisionDeadline: Date.now() - 1000,
        };
      },
    );
    const gate = sessionPosting(
      id(10),
      invoke,
      new AbortController().signal,
      () => expires,
      expires,
    );
    expect(gate.allowed()).toBe(false);
    await expect(gate.control(action)).resolves.toMatchObject({
      status: "approved",
    });
    expect(gate.allowed()).toBe(true);
    expect(invoke).toHaveBeenCalledOnce();
  },
);

it("never prompts automatically if the saved scope is missing or expired", async () => {
  const invoke = vi.fn(async () => ({ status: "unavailable" }));
  const until = Date.now() + 86400000;
  const gate = sessionPosting(
    id(5),
    invoke,
    new AbortController().signal,
    () => until,
    until,
  );
  await gate.resume();
  await expect(gate.control("status")).resolves.toStrictEqual({
    status: "no_saved_approval",
  });
  expect(gate.allowed()).toBe(false);
  expect(invoke).toHaveBeenCalledOnce();

  // An inconclusive explicit request invalidates the prior absence.
  invoke.mockRejectedValueOnce(Error("offline"));
  await expect(gate.control("request")).rejects.toThrow();
  await expect(gate.control("status")).rejects.toThrow();
  expect(invoke).toHaveBeenCalledTimes(2);
});

it.each(["lost", "malformed"])(
  "does not create another owner prompt after a %s resume response",
  async (mode) => {
    const until = Date.now() + 86400000;
    let available = false;
    const invoke = vi.fn(
      async (session: string, request: string, action: string) => {
        if (action === "resume" && mode === "malformed")
          return { status: "unavailable", unexpected: true };
        if (!available) throw Error("offline");
        return {
          session,
          request,
          status: "approved",
          revision: 2,
          decisionDeadline: Date.now() - 1000,
          expires: until,
        };
      },
    );
    const gate = sessionPosting(
      id(5),
      invoke,
      new AbortController().signal,
      () => until,
      until,
    );
    const restoring = gate.resume();
    const ask = gate.control("request");
    await restoring;
    await expect(ask).rejects.toThrow();
    expect(gate.allowed()).toBe(false);
    expect(invoke.mock.calls.map((c) => c[2])).toEqual(["resume"]);
    available = true;
    expect(await gate.control("status")).toMatchObject({ status: "approved" });
    expect(gate.allowed()).toBe(true);
    expect(invoke.mock.calls.map((c) => c[2])).toEqual(["resume", "status"]);
    expect(invoke.mock.calls[0].slice(0, 2)).toEqual(
      invoke.mock.calls[1].slice(0, 2),
    );
  },
);

it("permits an explicit new request after a confirmed missing grant", async () => {
  const until = Date.now() + 86400000;
  const invoke = vi.fn(
    async (session: string, request: string, action: string) =>
      action === "resume"
        ? { status: "unavailable" }
        : {
            session,
            request,
            status: "pending",
            revision: 1,
            expires: Date.now() + 600000,
            decisionDeadline: Date.now() + 240000,
          },
  );
  const gate = sessionPosting(
    id(5),
    invoke,
    new AbortController().signal,
    () => until,
    until,
  );
  await gate.resume();
  await expect(gate.control("request")).resolves.toMatchObject({
    status: "pending",
  });
  expect(invoke.mock.calls.map((c) => c[2])).toEqual(["resume", "request"]);
});

it.each([undefined, id(17)])(
  "binds from a single decision without minting tickets for saved request %s",
  async (saved) => {
    const now = Date.now(),
      expires = now + 86400000;
    let revoked = false;
    const invoke = vi.fn(
      async (session: string, request: string, action: string) => ({
        session,
        request,
        expires,
        decisionDeadline: now - 1000,
        status: revoked ? "revoked" : "approved",
        revision: revoked ? 3 : 2,
      }),
    );
    const gate = sessionPosting(
      id(10),
      invoke,
      new AbortController().signal,
      () => expires,
      expires,
      saved,
    );
    await Promise.all([gate.resume(), gate.resume()]);
    expect(invoke.mock.calls.map((c) => c[2])).toEqual([
      saved ? "status" : "resume",
    ]);
    expect(gate.approval()).toBe(saved ?? invoke.mock.calls[0][1]);
    expect(invoke).toHaveBeenCalledTimes(1);
    invoke.mockRejectedValueOnce(Error("offline"));
    await expect(gate.control("status")).rejects.toThrow();
    expect(gate.approval()).toBeUndefined();
    await gate.control("status");
    expect(gate.allowed()).toBe(true);
    revoked = true;
    await gate.control("status");
    expect(gate.approval()).toBeUndefined();
    expect(invoke.mock.calls.slice(1).map((c) => c[2])).toEqual([
      "status",
      "status",
      "status",
    ]);
  },
);
