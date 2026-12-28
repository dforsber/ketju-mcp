import { createHash } from "node:crypto";
import { SessionFailure } from "./session-cache";
import type { SendReceipts } from "./receipt-store";
import type { ChatEvent } from "../chat/schema";
import { BoundWriteFailure } from "../stream/transport";

export class Refused extends Error {}
export const batchLimit = 16;
type Reason = import("./session-cache").SessionFailure["reason"];
type Submission =
  boolean | "not_sent" | { reason: Reason; httpStatus?: number; operation?: string };
function writeCode(error: BoundWriteFailure) {
  if (error.denial) return error.denial;
  if (error.failure !== "http") return error.failure;
  switch (error.status) {
    case 401:
      return "unauthorized";
    case 403:
      return "permission_denied";
    case 404:
      return "resource_unavailable";
    case 409:
      return "conflict";
    case 413:
      return "message_too_large";
    case 429:
      return "rate_limited";
    case 502:
    case 503:
    case 504:
      return "upstream_unavailable";
    default:
      return "http_error";
  }
}
export type Receipt = {
  batch_request_id: string;
  request_id: string;
  message_id: string;
  status: "accepted" | "unconfirmed" | "not_sent";
  confirmed_by?: "received_creation" | "approved_history";
  reason?: Reason;
  failure?: BoundWriteFailure["failure"];
  http_status?: number;
  operation?: string;
  denial?: BoundWriteFailure["denial"];
  code?: string;
  event_id: string;
  failed_at?: string;
};
type Entry = { hash: string; receipt: Promise<Receipt> };
type Job = {
  id: string;
  entry: Entry;
  event?: ChatEvent;
  invalid?: unknown;
  resolve: (r: Receipt) => void;
  reject: (error: unknown) => void;
};

const receiptLimit = 512;
export class Outbox {
  private receipts = new Map<string, Entry>();
  private pending = new Map<string, Job>();
  private lifetime = new AbortController();
  constructor(
    private submit: (
      key: string,
      generation: object,
      events: ChatEvent[],
      signal: AbortSignal,
    ) => Promise<Submission>,
    private readonly limit = batchLimit,
    private readonly journal?: SendReceipts,
  ) {}

  close() {
    this.lifetime.abort();
    this.receipts.clear();
  }

  enqueue<T extends { request_id: string }>(
    key: string,
    generation: object,
    messages: readonly T[],
    signal: AbortSignal,
    prepare: (message: T) => ChatEvent,
  ) {
    this.lifetime.signal.throwIfAborted();
    signal.throwIfAborted();
    if (!messages.length || messages.length > this.limit)
      throw new Refused("Invalid batch size.");
    const seen = new Set<string>();
    const jobs: Job[] = [];
    const inFlight: { id: string; hash: string }[] = [];
    const results = messages.map((message) => {
      const id = message.request_id;
      if (seen.has(id))
        throw new Refused("Request IDs must be unique within a batch.");
      seen.add(id);
      const hash = createHash("sha256")
        .update(JSON.stringify([key, message]))
        .digest("hex");
      const prior = this.pending.get(id)?.entry ?? this.receipts.get(id);
      if (prior) {
        if (prior.hash !== hash)
          throw new Refused("Request ID already used with different content.");
        inFlight.push({ id, hash });
        return prior.receipt;
      }
      if (this.pending.size + jobs.length >= receiptLimit)
        throw new Refused("Too many pending messages.");
      let event: ChatEvent | undefined, invalid: unknown;
      try {
        event = prepare(message);
      } catch (error) {
        // A stored receipt still exists if its reply parent or attachment has left the live window.
        if (!this.journal) throw error;
        invalid = error;
      }
      let resolve!: Job["resolve"], reject!: Job["reject"];
      const receipt = new Promise<Receipt>((yes, no) => {
        resolve = yes;
        reject = no;
      });
      jobs.push({
        id,
        entry: { hash, receipt },
        event,
        invalid,
        resolve,
        reject,
      });
      return receipt;
    });
    if (jobs.length) {
      for (const job of jobs) this.pending.set(job.id, job);
      while (this.receipts.size + this.pending.size > receiptLimit)
        this.receipts.delete(this.receipts.keys().next().value!);
      void this.flush(key, generation, jobs, inFlight, signal);
    }
    return Promise.all(results);
  }

  private async flush(
    key: string,
    generation: object,
    jobs: Job[],
    inFlight: { id: string; hash: string }[],
    request: AbortSignal,
  ) {
    const signal = AbortSignal.any([
      this.lifetime.signal,
      request,
      AbortSignal.timeout(20000),
    ]);
    try {
      const reservations = this.journal
        ? (
            await this.journal.reserve(key, [
              ...jobs.map(({ id, entry, event }) => ({
                id,
                hash: entry.hash,
                event: event?.event_id,
                message: event?.message_id ?? undefined,
              })),
              ...inFlight,
            ])
          ).slice(0, jobs.length)
        : jobs.map(({ id, event }) => ({
            fresh: true,
            receipt: {
              request_id: id,
              event_id: event!.event_id,
              message_id: event!.message_id!,
              batch_request_id: jobs[0].event!.event_id,
              status: "unconfirmed" as const,
            },
          }));
      const fresh = jobs.filter((_, i) => reservations[i].fresh);
      let accepted: Submission = "not_sent";
      let failure: BoundWriteFailure | undefined;
      if (fresh.length && !signal.aborted) {
        // Stop waiting on close even for a transport that never answers. The persisted
        // reservation remains uncertain until there is an acknowledgement or exact echo.
        const stopped = () => resolveStopped(false);
        let resolveStopped!: (outcome: Submission) => void;
        const interrupted = new Promise<Submission>((resolve) => {
          resolveStopped = resolve;
        });
        signal.addEventListener("abort", stopped, { once: true });
        try {
          accepted = await Promise.race([
            this.submit(
              key,
              generation,
              fresh.map((j) => j.event!),
              signal,
            ),
            interrupted,
          ]);
        } catch (error) {
          accepted =
            error instanceof SessionFailure
              ? { reason: error.reason, httpStatus: error.httpStatus, operation: error.operation }
              : false;
          if (error instanceof BoundWriteFailure) failure = error;
        } finally {
          signal.removeEventListener("abort", stopped);
        }
      }
      const updated: Receipt[] = [];
      const results = reservations.map(({ fresh, receipt }) => {
        if (!fresh) return receipt;
        const result: Receipt = {
          ...receipt,
          status:
            typeof accepted === "object" || accepted === "not_sent"
              ? "not_sent"
              : accepted
                ? "accepted"
                : "unconfirmed",
          ...(typeof accepted === "object" && {
            reason: accepted.reason,
            code: accepted.reason,
            http_status: accepted.httpStatus,
            ...(accepted.operation && {operation: accepted.operation, failed_at: new Date().toISOString()}),
          }),
          ...(failure && {
            code: writeCode(failure),
            failure: failure.failure,
            http_status: failure.status,
            denial: failure.denial,
            failed_at: new Date().toISOString(),
          }),
        };
        if (result.status !== "unconfirmed" || failure) updated.push(result);
        return result;
      });
      if (this.journal && updated.length) {
        try {
          await this.journal.finish(key, updated);
        } catch {
          for (const result of updated) result.status = "unconfirmed";
        }
      }
      jobs.forEach((job, i) => {
        if (!this.journal && !this.lifetime.signal.aborted)
          this.receipts.set(job.id, job.entry);
        job.resolve(results[i]);
      });
    } catch (error) {
      const invalid = jobs.find((j) => j.invalid)?.invalid;
      const reason =
        error instanceof Error &&
        error.message === "Invalid new message." &&
        invalid
          ? invalid
          : new Refused(
              error instanceof Error
                ? error.message
                : "Local send receipts unavailable.",
            );
      for (const job of jobs) job.reject(reason);
    } finally {
      for (const job of jobs) this.pending.delete(job.id);
    }
  }
}
