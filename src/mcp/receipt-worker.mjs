// Fixed worker entry. Only the authenticated host supplies the database directory.
import { parentPort, workerData } from "node:worker_threads";
import { DatabaseSync } from "node:sqlite";
import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
} from "node:fs";
import { join } from "node:path";

const dir = workerData;
mkdirSync(dir, { recursive: true, mode: 0o700 });
const directory = lstatSync(dir);
if (
  !directory.isDirectory() ||
  directory.uid !== process.getuid() ||
  directory.mode & 0o077
)
  throw Error("Private outbox directory required");
const path = join(dir, "send-receipts-v1.sqlite");
const fd = openSync(
  path,
  constants.O_CREAT |
    constants.O_RDWR |
    constants.O_NOFOLLOW |
    constants.O_NONBLOCK,
  0o600,
);
try {
  const stat = fstatSync(fd);
  if (
    !stat.isFile() ||
    stat.nlink !== 1 ||
    stat.uid !== process.getuid() ||
    stat.mode & 0o077
  )
    throw Error("Private outbox file required");
} finally {
  closeSync(fd);
}
const db = new DatabaseSync(path, { timeout: 1000 });
db.exec(`PRAGMA synchronous=FULL;
  CREATE TABLE IF NOT EXISTS receipts (
    scope TEXT NOT NULL, channel TEXT NOT NULL, id TEXT NOT NULL, hash TEXT NOT NULL,
    event TEXT NOT NULL, receipt TEXT NOT NULL, settled INTEGER,
    PRIMARY KEY (scope, id)
  );
  CREATE INDEX IF NOT EXISTS settled_receipts ON receipts(scope,settled);
  CREATE INDEX IF NOT EXISTS pending_receipts ON receipts(scope,channel,id) WHERE settled IS NULL;
  CREATE INDEX IF NOT EXISTS pending_event ON receipts(scope,channel,event) WHERE settled IS NULL;`);
const lookup = db.prepare(
  "SELECT channel,hash,receipt FROM receipts WHERE scope=? AND id=?",
);
const count = db.prepare("SELECT COUNT(*) AS n FROM receipts WHERE scope=?");
const countAll = db.prepare("SELECT COUNT(*) AS n FROM receipts");
const insert = db.prepare(
  "INSERT INTO receipts(scope,channel,id,hash,event,receipt) VALUES(?,?,?,?,?,?)",
);
const finish = db.prepare(
  "UPDATE receipts SET receipt=?,settled=? WHERE scope=? AND channel=? AND id=? AND event=? AND settled IS NULL",
);
const confirmHistory = db.prepare(`
  UPDATE receipts SET receipt=json_object(
    'request_id',id,'message_id',?,'event_id',event,
    'batch_request_id',json_extract(receipt,'$.batch_request_id'),
    'status','accepted','confirmed_by','approved_history'
  ), settled=?
  WHERE scope=? AND channel=? AND event=? AND settled IS NULL
    AND json_extract(receipt,'$.message_id')=?`);
const pending = db.prepare(
  "SELECT receipt FROM receipts WHERE scope=? AND channel=? AND settled IS NULL AND id>? ORDER BY id LIMIT 33",
);
const storeError = (reason) => {
  throw Object.assign(new Error(), { reason });
};

function reserve(scope, channel, items) {
  const rows = items.map((item) => {
    const prior = lookup.get(scope, item.id);
    if (prior) {
      if (prior.channel !== channel || prior.hash !== item.hash)
        storeError("conflict");
      return { fresh: false, receipt: JSON.parse(prior.receipt) };
    }
    if (!item.event || !item.message) storeError("invalid");
    return {
      fresh: true,
      receipt: {
        request_id: item.id,
        message_id: item.message,
        event_id: item.event,
        status: "unconfirmed",
      },
    };
  });
  const fresh = rows.filter((r) => r.fresh);
  if (!fresh.length) return rows;
  // Never evict an uncertain receipt, or one used in this same batch.
  const excess = count.get(scope).n + fresh.length - 512;
  if (excess > 0) {
    const ids = items.map((i) => i.id);
    const removed = db
      .prepare(
        `DELETE FROM receipts WHERE rowid IN (
      SELECT rowid FROM receipts WHERE scope=? AND settled IS NOT NULL AND id NOT IN (${ids.map(() => "?").join(",")})
      ORDER BY settled,rowid LIMIT ?)`,
      )
      .run(scope, ...ids, excess);
    if (removed.changes < excess) storeError("full");
  }
  if (countAll.get().n + fresh.length > 32768) {
    // At global pressure only expired, settled entries may be reclaimed from other scopes.
    db.prepare("DELETE FROM receipts WHERE scope<>? AND settled < ?").run(
      scope,
      Date.now() - 7 * 86400000,
    );
    if (countAll.get().n + fresh.length > 32768) storeError("full");
  }
  const batch = fresh[0].receipt.event_id;
  rows.forEach(({ fresh, receipt }, i) => {
    if (!fresh) return;
    receipt.batch_request_id = batch;
    insert.run(
      scope,
      channel,
      receipt.request_id,
      items[i].hash,
      receipt.event_id,
      JSON.stringify(receipt),
    );
  });
  return rows;
}
function execute({ op, scope, channel, items, id, after }) {
  if (op === "read") {
    if (id) {
      const row = lookup.get(scope, id);
      return row?.channel === channel ? [JSON.parse(row.receipt)] : [];
    }
    return pending
      .all(scope, channel, after ?? "")
      .map((r) => JSON.parse(r.receipt));
  }
  db.exec("BEGIN IMMEDIATE");
  try {
    let result;
    if (op === "reserve") result = reserve(scope, channel, items);
    else if (op === "confirmHistory") {
      for (const { message, event } of items)
        confirmHistory.run(message, Date.now(), scope, channel, event, message);
    } else if (op === "finish") {
      for (const r of items)
        finish.run(
          JSON.stringify(r),
          r.status === "unconfirmed" ? null : Date.now(),
          scope,
          channel,
          r.request_id,
          r.event_id,
        );
    } else throw Error();
    db.exec("COMMIT");
    return result;
  } catch (e) {
    db.exec("ROLLBACK");
    throw e;
  }
}
parentPort.on("message", ({ seq, request }) => {
  try {
    parentPort.postMessage({ seq, result: execute(request) });
  } catch (e) {
    parentPort.postMessage({ seq, error: e.reason ?? "unavailable" });
  }
});
