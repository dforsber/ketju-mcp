import { expect, it, vi } from "vitest";
import { retryAdmission } from "./admission-retry";
import { SessionFailure } from "./session-cache";

it("recovers a temporary outage with a bounded delay and stops immediately on denial",async()=>{
  const wait=vi.fn(async()=>{});
  const read=vi.fn().mockRejectedValueOnce(new SessionFailure("session_unavailable",503)).mockResolvedValueOnce("ready");
  const signal=new AbortController().signal;
  await expect(retryAdmission(read,signal,wait)).resolves.toBe("ready");
  expect(wait).toHaveBeenCalledOnce();
  for (const [reason,status] of [["unauthorized",401],["permission_denied",403],["session_limit",429]] as const) {
    const failed=vi.fn().mockRejectedValue(new SessionFailure(reason,status));
    await expect(retryAdmission(failed,signal,wait)).rejects.toMatchObject({reason,httpStatus:status});
    expect(failed).toHaveBeenCalledOnce();
  }
  const offline=vi.fn().mockRejectedValue(new SessionFailure("transport_unavailable"));
  await expect(retryAdmission(offline,signal,wait)).rejects.toMatchObject({reason:"transport_unavailable"});
  expect(offline).toHaveBeenCalledTimes(4);
  const life=new AbortController();
  const stopped=vi.fn().mockRejectedValue(new SessionFailure("request_timeout"));
  await expect(retryAdmission(stopped,life.signal,async()=>life.abort())).rejects.toThrow();
  expect(stopped).toHaveBeenCalledOnce();
});
