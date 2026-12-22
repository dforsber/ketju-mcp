import { setTimeout as sleep } from "node:timers/promises";
import { SessionFailure } from "./session-cache";

// Only discovery and an existing session's idempotent resume call this helper.
// Never wrap a complete login, credential rotation, attach or message send.
export async function retryAdmission<T>(
  read: () => Promise<T>,
  signal: AbortSignal,
  wait: (ms: number) => Promise<void> = (ms: number) => sleep(ms, undefined, { signal }),
): Promise<T> {
  const delays = [600, 1600, 3600];
  for (let attempt = 0; ; attempt++) {
    signal.throwIfAborted();
    try {
      return await read();
    } catch (error) {
      signal.throwIfAborted();
      const transient = error instanceof SessionFailure &&
        (error.reason === "transport_unavailable" || error.reason === "request_timeout" ||
         [502, 503, 504].includes(error.httpStatus ?? 0));
      if (!transient || attempt >= delays.length) throw error;
      await wait(Math.round(delays[attempt] * (0.8 + Math.random() * 0.4)));
    }
  }
}
