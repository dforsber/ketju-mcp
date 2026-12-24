import { createHash } from "node:crypto";
import { SessionFailure } from "./session-cache";
import type { ChatEvent } from "../chat/schema";
import { BoundWriteFailure } from "../stream/transport";

export class Refused extends Error {}
export const batchLimit = 16;
type Reason = import("./session-cache").SessionFailure["reason"];
type Submission = boolean | "not_sent" | { reason: Reason; httpStatus?: number; operation?: string };
function writeCode(error: BoundWriteFailure) {
  if (error.denial) return error.denial;
  if (error.failure !== "http") return error.failure;
  switch (error.status) {
    case 401: return "unauthorized";
    case 403: return "permission_denied";
    case 404: return "resource_unavailable";
    case 409: return "conflict";
    case 413: return "message_too_large";
    case 429: return "rate_limited";
    case 502: case 503: case 504: return "upstream_unavailable";
    default: return "http_error";
  }
}
export type Receipt = {
  request_id: string;
  message_id: string;
  status: "accepted" | "unconfirmed" | "not_sent";
  reason?: Reason;
  failure?: BoundWriteFailure["failure"];
  http_status?: number;
  operation?: string;
  denial?: BoundWriteFailure["denial"];
  code?: string;
  event_id?: string;
  failed_at?: string;
};
type Entry = { hash: string; receipt: Promise<Receipt> };
type Job = {
  id: string;
  entry: Entry;
  event: ChatEvent;
  finish: (accepted: Submission, failure?: BoundWriteFailure) => void;
};

// A tool call defines an atomic batch. Unrelated calls own independent H2
// streams and cancellation signals, even for the same conversation.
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
  ) {}

  close() {
    this.lifetime.abort();
    for (const job of this.pending.values()) job.finish(false);
    this.pending.clear();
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
    const seen = new Set<string>();
    if (!messages.length || messages.length > this.limit)
      throw new Refused("Invalid batch size.");
    const fresh: Job[] = [];
    // Stage the entire tool call before publishing any idempotency keys.
    const results = messages.map((message) => {
      const id = message.request_id;
      if (seen.has(id))
        throw new Refused("Request IDs must be unique within a batch.");
      seen.add(id);
      const hash = createHash("sha256")
        .update(key)
        .update(JSON.stringify(message))
        .digest("hex");
      const prior = this.pending.get(id)?.entry ?? this.receipts.get(id);
      if (prior) {
        if (prior.hash !== hash)
          throw new Refused("Request ID already used with different content.");
        return prior.receipt;
      }
      if (this.pending.size + fresh.length >= receiptLimit)
        throw new Refused("Too many pending messages.");
      const event = prepare(message);
      let resolve!: (r: Receipt) => void;
      const receipt = new Promise<Receipt>((r) => {
        resolve = r;
      });
      const entry = { hash, receipt };
      fresh.push({
        id,
        entry,
        event,
        finish(accepted, error) {
          resolve({
            message_id: event.message_id!,
            request_id: id,
            ...(error && {
              code: writeCode(error),
              failure: error.failure,
              http_status: error.status,
              ...(error.denial && { denial: error.denial }),
              event_id: fresh[0].event.event_id,
              failed_at: new Date().toISOString(),
            }),
            ...(typeof accepted === "object" && { reason: accepted.reason, code: accepted.reason, ...(accepted.httpStatus && {http_status:accepted.httpStatus}), ...(accepted.operation && {operation:accepted.operation, failed_at:new Date().toISOString()}) }),
            status:
              accepted === "not_sent" || typeof accepted === "object"
                ? "not_sent"
                : accepted
                  ? "accepted"
                  : "unconfirmed",
          });
        },
      });
      return receipt;
    });
    if (fresh.length) {
      for (const job of fresh) this.pending.set(job.id, job);
      // Only completed calls enter the eviction queue. Slow operations
      // cannot cause a scan through pending receipts on every send.
      while (this.receipts.size + this.pending.size > receiptLimit)
        this.receipts.delete(this.receipts.keys().next().value!);
      void this.flush(key, generation, fresh, signal);
    }
    return Promise.all(results);
  }

  private async flush(
    key: string,
    generation: object,
    jobs: Job[],
    signal: AbortSignal,
  ) {
    let accepted: Submission = false;
    let failure: BoundWriteFailure | undefined;
    try {
      accepted = await this.submit(
        key,
        generation,
        jobs.map((job) => job.event),
        AbortSignal.any([
          this.lifetime.signal,
          AbortSignal.timeout(20000),
          signal,
        ]),
      );
    } catch (error) {
      // The write may have reached its owner. Never replay it here.
      if (error instanceof SessionFailure) accepted = { reason: error.reason, httpStatus: error.httpStatus, operation: error.operation };
      else if (error instanceof BoundWriteFailure) failure = error;
    } finally {
      for (const job of jobs) {
        if (!this.pending.delete(job.id)) continue;
        this.receipts.set(job.id, job.entry);
        job.finish(accepted, failure);
      }
    }
  }
}
