import { isoMicroseconds } from "../chat/conversation";
import type { Message } from "../model";
import type { Before, ObservePage, OwnerReader } from "./channel-history";

// A V3 cursor only identifies a batch on one live connection. Across
// admissions use an exact message ID as a search anchor, never as authority.
// Older gaps remain pageable. Never scan an unbounded inbox on reconnect.
const pageBudget = 4;
const restored = new WeakSet<Message>();
export const isRestored = (message: Message) => restored.has(message);
export class OwnerInbox {
  private readonly life = new AbortController();
  private rows: Message[] = [];
  private live?: readonly Message[];
  private merged?: readonly Message[];
  private pending?: {
    before: Before;
    promise: ReturnType<OwnerReader["page"]>;
  };
  private saved?: string;
  private saving = false;
  private next?: string;
  status: "loading" | "ready" | "partial" | "unavailable" = "loading";
  older: Before = null;
  constructor(
    readonly channel: string,
    private reader: OwnerReader,
    private active: () => boolean,
    private observed: (id: string) => boolean,
    private observePage?: ObservePage,
  ) {
    this.saved = reader.last;
  }
  close() {
    this.life.abort();
    this.rows = [];
    this.live = this.merged = undefined;
    this.next = undefined;
  }
  private check() {
    if (this.life.signal.aborted || !this.active())
      throw Error("Private history closed");
  }
  // Manual paging may join the same request. Never race a second page
  // against the automatic walk or cancel it for another tool's timeout.
  page(before: Before) {
    this.check();
    if (this.pending) {
      const current = this.pending.before;
      if (
        current?.message === before?.message &&
        current?.micros === before?.micros
      )
        return this.pending.promise;
      throw Error("Private history busy");
    }
    const promise = this.reader
      .page(before, this.life.signal)
      .then(async (data) => {
        this.check();
        if (data.channel_id !== this.channel)
          throw Error("Private history changed");
        if (this.observePage) {
          await this.observePage(data);
          this.check();
        }
        // Only a contiguous manual continuation may close a gap that
        // exceeded the automatic budget. Random access is not progress.
        if (
          this.status === "partial" &&
          before &&
          this.older?.message === before.message &&
          this.older.micros === before.micros
        ) {
          this.older = data.messages.some((m) => m.id === this.saved)
            ? null
            : data.next;
          if (!this.older) this.status = "ready";
        }
        return data;
      })
      .finally(() => {
        this.pending = undefined;
      });
    this.pending = { before, promise };
    return promise;
  }
  async recover(update: () => void) {
    const rows: Message[] = [];
    const seen = new Set<string>();
    try {
      let before: Before = null;
      let found = false;
      for (let i = 0; i < pageBudget; i++) {
        const data = await this.page(before);
        this.check();
        for (const m of data.messages) {
          if (m.id === this.saved) {
            found = true;
            break;
          }
          if (seen.has(m.id)) throw Error("Duplicate history ID");
          seen.add(m.id);
          const row = {
            message_id: m.id,
            channel_id: this.channel,
            sender_id: m.sender_id,
            sender_name: "",
            sender_kind: "",
            body: m.body,
            reply_to: m.thread_id,
            sent_at: isoMicroseconds(BigInt(m.micros)),
          };
          restored.add(row);
          rows.push(row);
        }
        before = data.next;
        if (found || !before || !this.saved) break;
      }
      this.check();
      this.rows = rows.reverse();
      this.older = found ? null : before;
      this.status = before && this.saved && !found ? "partial" : "ready";
      this.live = undefined;
      update();
    } catch {
      if (!this.life.signal.aborted) {
        this.status = "unavailable";
        update();
      }
    }
  }
  merge(live: readonly Message[]) {
    if (this.live === live && this.merged) return this.merged;
    this.live = live;
    // The live reducer retains deletion and mutation evidence even if
    // the original isn't in its visible window. Never resurrect it.
    if (this.rows.length)
      this.rows = this.rows.filter((m) => !this.observed(m.message_id));
    return (this.merged = this.rows.length ? [...this.rows, ...live] : live);
  }
  // Only checkpoint rows actually handed to a reader. A sibling sender,
  // discovery, a background fetch or a cancelled wait must not consume them.
  delivered(id: string) {
    if (
      this.status !== "ready" ||
      this.saved === id ||
      this.life.signal.aborted ||
      !this.active() ||
      !this.merged
    )
      return;
    const previous = this.next ?? this.saved;
    if (
      previous &&
      this.merged.findIndex((m) => m.message_id === previous) >=
        this.merged.findIndex((m) => m.message_id === id)
    )
      return;
    this.next = id;
    if (!this.saving) void this.flush();
  }
  private async flush() {
    this.saving = true;
    try {
      while (this.next && !this.life.signal.aborted && this.active()) {
        const id = this.next;
        this.next = undefined;
        this.saved = id;
        await this.reader.remember(id);
      }
    } catch {
      // A missed checkpoint can cause overlap, never an implicit send.
      this.next = undefined;
    } finally {
      this.saving = false;
    }
  }
}
