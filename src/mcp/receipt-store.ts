import { createHash } from "node:crypto";
import { homedir } from "node:os";
import { join } from "node:path";
import { Worker } from "node:worker_threads";
import workerSource from "./receipt-worker.mjs?raw";
import type { Receipt } from "./outbox";

export type SendScope = {
  issuer: string;
  tenant: number;
  catalog: string;
  owner: string;
  persona: string;
};
type Candidate = { id: string; hash: string; event?: string; message?: string };
type Reservation = { fresh: boolean; receipt: Receipt };
const workerUrl = new URL(
  "data:text/javascript;base64," + Buffer.from(workerSource).toString("base64"),
);
const errors: Record<string, string> = {
  conflict: "Request ID already used with different content or destination.",
  full: "Outbox full. Reconcile outstanding receipts before sending.",
  invalid: "Invalid new message.",
  unavailable: "Local send receipts unavailable. Check storage before sending.",
};

// One lazy worker per host. Disk writes never block H2 and no task wakes an idle host.
export class ReceiptDatabase {
  private worker?: Worker;
  private seq = 0;
  private pending = new Map<
    number,
    { resolve: (value: unknown) => void; reject: (error: Error) => void }
  >();
  constructor(private dir = join(homedir(), ".agent-channels")) {}
  private async request<T>(request: object): Promise<T> {
    if (!this.worker) {
      const worker = new Worker(workerUrl, {
        workerData: this.dir,
        execArgv: [],
      });
      this.worker = worker;
      const lost = () => {
        if (this.worker !== worker) return;
        this.worker = undefined;
        for (const task of this.pending.values())
          task.reject(Error(errors.unavailable));
        this.pending.clear();
      };
      worker.on("error", lost);
      worker.on("exit", lost);
      worker.on("message", ({ seq, result, error }) => {
        const task = this.pending.get(seq);
        if (!task || this.worker !== worker) return;
        this.pending.delete(seq);
        if (error) task.reject(Error(errors[error] ?? errors.unavailable));
        else task.resolve(result);
        if (!this.pending.size) worker.unref();
      });
    }
    const worker = this.worker;
    const seq = ++this.seq;
    const response = new Promise<unknown>((resolve, reject) =>
      this.pending.set(seq, { resolve, reject }),
    );
    worker.ref();
    worker.postMessage({ seq, request });
    return (await response) as T;
  }
  scope({ issuer, tenant, catalog, owner, persona }: SendScope) {
    const scope = createHash("sha256")
      .update(JSON.stringify([issuer, tenant, catalog, owner, persona]))
      .digest("hex");
    return {
      reserve: (channel: string, items: Candidate[]) =>
        this.request<Reservation[]>({ op: "reserve", scope, channel, items }),
      finish: (channel: string, items: Receipt[]) =>
        this.request<void>({ op: "finish", scope, channel, items }),
      confirmHistory: async (
        channel: string,
        rows: ReadonlyArray<{
          id: string;
          sender_id: string;
          creation_event_id?: string;
        }>,
      ) => {
        const items = rows.flatMap((row) =>
          row.sender_id === persona && row.creation_event_id
            ? [{ message: row.id, event: row.creation_event_id }]
            : [],
        );
        if (items.length)
          await this.request<void>({
            op: "confirmHistory",
            scope,
            channel,
            items,
          });
      },
      read: (channel: string, id?: string, after?: string) =>
        this.request<Receipt[]>({ op: "read", scope, channel, id, after }),
    };
  }
  async close() {
    await this.worker?.terminate();
  }
}
export const localReceipts = new ReceiptDatabase();
export type SendReceipts = ReturnType<ReceiptDatabase["scope"]>;
