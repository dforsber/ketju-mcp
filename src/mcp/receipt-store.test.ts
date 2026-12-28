// @vitest-environment node
import { afterEach, expect, it } from "vitest";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ReceiptDatabase } from "./receipt-store";
import { Outbox } from "./outbox";
import { eventDraft } from "../chat/schema";
import { id } from "../directory/test-fixtures";

const scope = {
  issuer: "https://fixture.invalid",
  owner: id(1),
  persona: id(2),
  catalog: id(3),
  tenant: 4,
};
const channel = id(4);
const stores: ReceiptDatabase[] = [],
  dirs: string[] = [];
async function directory() {
  const dir = await mkdtemp(join(tmpdir(), "ketju-send-test-"));
  dirs.push(dir);
  return dir;
}
function store(dir: string) {
  const db = new ReceiptDatabase(dir);
  stores.push(db);
  return db;
}
afterEach(async () => {
  await Promise.all(stores.splice(0).map((db) => db.close()));
  await Promise.all(
    dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })),
  );
});
function event({ body }: { body: string }) {
  return eventDraft({
    workspace_id: scope.catalog,
    channel_id: channel,
    actor_id: scope.persona,
    event_id: crypto.randomUUID(),
    message_id: crypto.randomUUID(),
    event_type: "message.created",
    logical_clock: 1n,
    occurred_at: 10n,
    body,
    body_format: "plain",
  });
}
const messages = [
  { request_id: "alpha", body: "private fixture body A" },
  { request_id: "beta", body: "private fixture body B" },
];
const signal = new AbortController().signal;

it("recovers both original IDs after the sending process is killed inside submit", async () => {
  const dir = await directory();
  const file = join(dir, "crashing-sender.mjs");
  const vite = import.meta.resolve("vite");
  await writeFile(
    file,
    `
    import {createServer} from ${JSON.stringify(vite)};
    const loader=await createServer({configFile:false,server:{middlewareMode:true,watch:null,ws:false,hmr:false}});
    const {Outbox}=await loader.ssrLoadModule("/src/mcp/outbox.ts");
    const {ReceiptDatabase}=await loader.ssrLoadModule("/src/mcp/receipt-store.ts");
    const {eventDraft}=await loader.ssrLoadModule("/src/chat/schema.ts");
    const journal=new ReceiptDatabase(process.argv[2]).scope(${JSON.stringify(scope)});
    const sender=new Outbox(async (_,__,events)=>{
      process.send(events.map(e=>({event_id:e.event_id,message_id:e.message_id})));
      return new Promise(()=>{});
    },16,journal);
    await sender.enqueue(${JSON.stringify(channel)}, {}, ${JSON.stringify(messages)}, new AbortController().signal,
      m=>eventDraft({workspace_id:${JSON.stringify(scope.catalog)},channel_id:${JSON.stringify(channel)},
        actor_id:${JSON.stringify(scope.persona)},event_id:crypto.randomUUID(),message_id:crypto.randomUUID(),
        event_type:"message.created",logical_clock:1n,occurred_at:10n,body:m.body,body_format:"plain"}));
  `,
  );
  const child = fork(file, [dir], {
    execArgv: [],
    stdio: ["ignore", "ignore", "pipe", "ipc"],
  });
  let error = "";
  child.stderr?.on("data", (b) => {
    error += b;
  });
  const exit = once(child, "exit");
  let sent: { event_id: string; message_id: string }[];
  try {
    sent = await Promise.race([
      once(child, "message").then(([rows]) => rows),
      exit.then(() => {
        throw Error(error);
      }),
    ]);
  } finally {
    child.kill("SIGKILL");
    await exit;
  }
  const db = store(dir),
    journal = db.scope(scope);
  let submissions = 0;
  const restarted = new Outbox(
    async () => {
      submissions++;
      return true;
    },
    16,
    journal,
  );
  const receipts = await restarted.enqueue(
    channel,
    {},
    messages,
    signal,
    event,
  );
  expect(receipts).toEqual(
    sent.map((ids, i) => ({
      ...ids,
      request_id: messages[i].request_id,
      status: "unconfirmed",
      batch_request_id: sent[0].event_id,
    })),
  );
  expect(submissions).toBe(0);
  expect(await journal.read(channel)).toEqual(receipts);
  for (const other of [
    { issuer: "https://other.invalid" },
    { owner: id(9) },
    { persona: id(9) },
    { tenant: 9 },
    { catalog: id(9) },
  ])
    expect(
      await db.scope({ ...scope, ...other }).read(channel, "alpha"),
    ).toEqual([]);
  expect(await journal.read(id(9), "alpha")).toEqual([]);
  await expect(
    restarted.enqueue(
      channel,
      {},
      [{ ...messages[0], body: "changed" }],
      signal,
      event,
    ),
  ).rejects.toThrow(/different content/);
  const path = join(dir, "send-receipts-v1.sqlite");
  expect((await stat(path)).mode & 0o077).toBe(0);
  expect((await readFile(path)).includes(Buffer.from(messages[0].body))).toBe(
    false,
  );
  expect(submissions).toBe(0);
}, 15000);

it("arbitrates competing processes' connections atomically and preserves mixed-batch identities", async () => {
  const dir = await directory();
  const journals = [store(dir).scope(scope), store(dir).scope(scope)];
  const wire: string[][] = [];
  const hosts = journals.map(
    (j) =>
      new Outbox(
        async (_k, _g, rows) => {
          wire.push(rows.map((e) => e.event_id));
          return true;
        },
        16,
        j,
      ),
  );
  const results = await Promise.all(
    hosts.map((host) => host.enqueue(channel, {}, messages, signal, event)),
  );
  expect(wire).toHaveLength(1);
  expect(results[0].map((r) => r.event_id)).toEqual(
    results[1].map((r) => r.event_id),
  );
  const [old, added] = await hosts[1].enqueue(
    channel,
    {},
    [messages[1], { ...messages[0], request_id: "new" }],
    signal,
    event,
  );
  expect(old.batch_request_id).toBe(wire[0][0]);
  expect(wire[1]).toEqual([added.batch_request_id]);
  await expect(
    hosts[0].enqueue(
      channel,
      {},
      [
        { ...messages[0], request_id: "never" },
        { ...messages[1], body: "changed" },
      ],
      signal,
      event,
    ),
  ).rejects.toThrow(/different content/);
  expect(await journals[0].read(channel, "never")).toEqual([]);
  expect(wire).toHaveLength(2);
});

it("refuses new sends before transport if durable storage is unavailable", async () => {
  const dir = await directory();
  await writeFile(join(dir, "wrong-kind"), "file");
  let submitted = false;
  const box = new Outbox(
    async () => {
      submitted = true;
      return true;
    },
    16,
    store(join(dir, "wrong-kind")).scope(scope),
  );
  await expect(
    box.enqueue(channel, {}, messages, signal, event),
  ).rejects.toThrow(/unavailable/);
  expect(submitted).toBe(false);
});

it("rolls back a mixed call when a concurrently claimed request conflicts with an older receipt", async () => {
  const dir = await directory();
  const journal = store(dir).scope(scope);
  const old = new Outbox(async () => true, 16, journal);
  await old.enqueue(channel, {}, messages.slice(0, 1), signal, event);
  let submissions = 0;
  const restarted = new Outbox(
    async () => {
      submissions++;
      return true;
    },
    16,
    journal,
  );
  const changed = { ...messages[0], body: "changed after restart" };
  const conflict = restarted.enqueue(channel, {}, [changed], signal, event);
  const group = restarted.enqueue(
    channel,
    {},
    [changed, messages[1]],
    signal,
    event,
  );
  expect(
    (await Promise.allSettled([conflict, group])).every(
      (r) => r.status === "rejected",
    ),
  ).toBe(true);
  expect(await journal.read(channel, messages[1].request_id)).toEqual([]);
  expect(submissions).toBe(0);
});

it("preserves exact confirmation when the original writer settles late", async () => {
  const dir = await directory();
  const writer = store(dir).scope(scope);
  const reader = store(dir).scope(scope);
  const [{ receipt }] = await writer.reserve(channel, [
    { id: "uncertain", hash: "a", event: id(3000), message: id(4000) },
  ]);
  const confirmed = {
    ...receipt,
    status: "accepted" as const,
    confirmed_by: "received_creation" as const,
  };
  await reader.finish(channel, [confirmed]);
  await writer.finish(channel, [{ ...receipt, failure: "transport" }]);
  expect(await writer.read(channel, receipt.request_id)).toEqual([confirmed]);
  expect(await writer.read(channel)).toEqual([]);
});

it("only compacts settled receipts and refuses a full uncertain scope atomically", async () => {
  const dir = await directory(),
    db = store(dir),
    journal = db.scope(scope);
  for (let batch = 0; batch < 32; batch++) {
    await journal.reserve(
      channel,
      Array.from({ length: 16 }, (_, i) => ({
        id: "item-" + (batch * 16 + i),
        hash: "a",
        event: id(1000 + batch * 16 + i),
        message: id(2000 + batch * 16 + i),
      })),
    );
  }
  expect(await journal.read(channel)).toHaveLength(33);
  const next = { id: "new", hash: "a", event: id(3000), message: id(4000) };
  await expect(journal.reserve(channel, [next])).rejects.toThrow(/full/);
  const [first] = await journal.read(channel, "item-0");
  await journal.finish(channel, [{ ...first, status: "accepted" }]);
  await expect(
    journal.reserve(channel, [{ id: "item-0", hash: "a" }, next]),
  ).rejects.toThrow(/full/);
  await journal.reserve(channel, [next]);
  expect(await journal.read(channel, "item-0")).toEqual([]);
  expect(await journal.read(channel, "item-1")).toHaveLength(1);
  expect(
    await db.scope({ ...scope, persona: id(9) }).reserve(channel, [next]),
  ).toMatchObject([{ fresh: true }]);
});

it("settles only the exact pending creation in the approved persona and conversation", async () => {
  const db = store(await directory());
  const journal = db.scope(scope);
  const event = id(333),
    message = id(334);
  const [{ receipt }] = await journal.reserve(channel, [
    { id: "pending", hash: "test", event, message },
  ]);
  const row = {
    id: message,
    creation_event_id: event,
    sender_id: scope.persona,
  };
  await journal.confirmHistory(channel, [
    { ...row, sender_id: scope.owner },
    { ...row, creation_event_id: id(335) },
    { ...row, id: id(336) },
    { ...row, creation_event_id: undefined },
  ]);
  await journal.confirmHistory(id(337), [row]);
  await db.scope({ ...scope, catalog: id(338) }).confirmHistory(channel, [row]);
  expect(await journal.read(channel, receipt.request_id)).toEqual([receipt]);
  await journal.confirmHistory(channel, [row, row]);
  expect(await journal.read(channel, receipt.request_id)).toEqual([
    {
      ...receipt,
      status: "accepted",
      confirmed_by: "approved_history",
    },
  ]);
});
