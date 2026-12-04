/**
 * purge_old_by_id.js — delete documents older than N days, using the ObjectId
 * creation time embedded in _id (uses the existing _id index; no backfill).
 *
 * Configuration (environment variables):
 *   DAYS          (required) delete documents whose _id time is older than this many days
 *   DB            database name                                   (required)
 *   COLLECTION    collection name                                 (required)
 *   DRY_RUN       "true" (default) only counts; set "false" to actually delete
 *   BATCH_SIZE    documents per deleteMany                        (default 5000)
 *   SLEEP_MS      pause between batches                           (default 200)
 *   MAX_LAG_SEC   pause while any secondary lags more than this   (default 10)
 *   MAX_RUNTIME_MIN  stop after this many minutes, 0 = no limit   (default 0)
 *   MIN_DAYS      safety floor; DAYS below this is refused        (default 30)
 *
 *   MONGO_URI     connection string; if set, run mongosh with --nodb (keeps password out of `ps`)
 *
 * Usage:
 *   MONGO_URI=... DB=mydb COLLECTION=requests DAYS=90 mongosh --nodb --quiet --file purge_old_by_id.js
 *   DB=mydb COLLECTION=requests DAYS=90 mongosh "$MONGO_URI" --quiet --file purge_old_by_id.js
 *   DB=mydb COLLECTION=requests DAYS=90 DRY_RUN=false MAX_RUNTIME_MIN=240 \
 *     mongosh "$MONGO_URI" --quiet --file purge_old_by_id.js
 *
 * Safe to stop (Ctrl-C) and re-run at any time: each run starts from the oldest
 * remaining _id. Assumes every _id is a driver/server-generated ObjectId.
 */

const env = process.env;

// When run with `mongosh --nodb`, connect from MONGO_URI so credentials never appear in argv / `ps`.
if (env.MONGO_URI) db = connect(env.MONGO_URI);

const int = (name, def) => {
  const raw = env[name] ?? String(def);
  const v = Number(raw);
  if (!Number.isInteger(v) || v < 0) throw new Error(`${name} must be a non-negative integer, got "${raw}"`);
  return v;
};

if (!env.DAYS) throw new Error("DAYS is required");
const DAYS = int("DAYS", 0);
const DB_NAME = env.DB;
const COLL_NAME = env.COLLECTION;
const DRY_RUN = (env.DRY_RUN ?? "true").toLowerCase() !== "false";
const BATCH_SIZE = int("BATCH_SIZE", 5000);
const SLEEP_MS = int("SLEEP_MS", 200);
const MAX_LAG_SEC = int("MAX_LAG_SEC", 10);
const MAX_RUNTIME_MIN = int("MAX_RUNTIME_MIN", 0);
const MIN_DAYS = int("MIN_DAYS", 30);

if (!DB_NAME || !COLL_NAME) throw new Error("DB and COLLECTION are required");
if (DAYS < MIN_DAYS) throw new Error(`DAYS=${DAYS} is below MIN_DAYS=${MIN_DAYS}; lower MIN_DAYS explicitly if intended`);
if (BATCH_SIZE < 1) throw new Error("BATCH_SIZE must be >= 1");

const log = (...a) => print(new Date().toISOString(), ...a);

const target = db.getSiblingDB(DB_NAME);
const coll = target.getCollection(COLL_NAME);

if (!target.getCollectionNames().includes(COLL_NAME)) throw new Error(`Collection ${DB_NAME}.${COLL_NAME} not found`);
if (!DRY_RUN && !db.hello().isWritablePrimary) throw new Error("Not connected to the primary");

const cutoffDate = new Date(Date.now() - DAYS * 86400 * 1000);
const cutoff = ObjectId.createFromTime(Math.floor(cutoffDate.getTime() / 1000));

// Largest secondary lag in seconds, or null if it cannot be determined (standalone / no clusterMonitor role).
function maxReplLagSec() {
  try {
    const st = db.adminCommand({ replSetGetStatus: 1 });
    if (!st.ok) return null;
    const primary = st.members.find(m => m.stateStr === "PRIMARY");
    if (!primary) return null;
    const secs = st.members.filter(m => m.stateStr === "SECONDARY");
    if (!secs.length) return 0;
    return Math.max(...secs.map(m => (primary.optimeDate - m.optimeDate) / 1000));
  } catch (e) {
    return null;
  }
}

function waitForReplication() {
  let lag = maxReplLagSec();
  while (lag !== null && lag > MAX_LAG_SEC) {
    log(`replication lag ${lag.toFixed(1)}s > ${MAX_LAG_SEC}s, pausing 5s`);
    sleep(5000);
    lag = maxReplLagSec();
  }
  return lag;
}

function withRetry(fn, what) {
  for (let attempt = 1; ; attempt++) {
    try {
      return fn();
    } catch (e) {
      if (attempt >= 5) throw e;
      const wait = 1000 * 2 ** attempt;
      log(`${what} failed (attempt ${attempt}): ${e.message}; retrying in ${wait / 1000}s`);
      sleep(wait);
    }
  }
}

log(`target=${DB_NAME}.${COLL_NAME} days=${DAYS} cutoff=${cutoffDate.toISOString()} (${cutoff}) dryRun=${DRY_RUN}`);

const toDelete = coll.countDocuments({ _id: { $lt: cutoff } });
log(`documents older than cutoff: ${toDelete}`);

if (DRY_RUN) {
  const oldest = coll.find({}, { _id: 1 }).sort({ _id: 1 }).limit(1).toArray()[0];
  if (oldest) log(`oldest document: ${oldest._id.getTimestamp().toISOString()}`);
  log("DRY_RUN=true, nothing deleted. Set DRY_RUN=false to delete.");
  quit(0);
}

const started = Date.now();
const deadline = MAX_RUNTIME_MIN > 0 ? started + MAX_RUNTIME_MIN * 60 * 1000 : Infinity;
let last = ObjectId("000000000000000000000000");
let deleted = 0;
let batches = 0;

while (true) {
  if (Date.now() > deadline) {
    log(`MAX_RUNTIME_MIN=${MAX_RUNTIME_MIN} reached, stopping. Re-run to continue.`);
    break;
  }

  const ids = withRetry(
    () => coll.find({ _id: { $gt: last, $lt: cutoff } }, { _id: 1 })
              .sort({ _id: 1 }).limit(BATCH_SIZE).toArray().map(d => d._id),
    "find"
  );
  if (!ids.length) break;

  const res = withRetry(
    () => coll.deleteMany({ _id: { $in: ids } }, { writeConcern: { w: "majority", wtimeout: 60000 } }),
    "deleteMany"
  );

  last = ids[ids.length - 1];
  deleted += res.deletedCount;
  batches++;

  if (batches % 20 === 0 || ids.length < BATCH_SIZE) {
    const elapsed = (Date.now() - started) / 1000;
    const rate = deleted / Math.max(elapsed, 1);
    const remaining = Math.max(toDelete - deleted, 0);
    const lag = maxReplLagSec();
    log(`deleted=${deleted}/${toDelete} upTo=${last.getTimestamp().toISOString()} ` +
        `rate=${rate.toFixed(0)}/s eta=${(remaining / Math.max(rate, 1) / 60).toFixed(1)}min ` +
        `lag=${lag === null ? "n/a" : lag.toFixed(1) + "s"}`);
  }

  waitForReplication();
  if (SLEEP_MS) sleep(SLEEP_MS);
}

log(`done: deleted=${deleted} batches=${batches} in ${((Date.now() - started) / 60000).toFixed(1)} min`);
