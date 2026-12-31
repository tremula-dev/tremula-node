import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { after, before, describe, it } from "node:test";
import {
  Client,
  ClientError,
  InvalidPathError,
  TremulaError,
  ValidationError,
  WrongTypeError,
  defineModel,
  t,
  type InferModel,
  type ParseSchema,
  type StandardSchemaV1,
} from "../src/index.js";

const DEFAULT_BIN = path.resolve("../tremula/bin/tremula");
const TREMULA_BIN = process.env["TREMULA_BIN"] ?? DEFAULT_BIN;
const HAS_BINARY = fs.existsSync(TREMULA_BIN);

async function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      if (!addr || typeof addr === "string") {
        srv.close(() => reject(new Error("Could not allocate free port")));
        return;
      }
      const port = addr.port;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

async function waitForServer(port: number, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const client = await Client.connect({ host: "127.0.0.1", port, connectTimeoutMs: 500 });
      try {
        await client.ping();
        return;
      } finally {
        await client.close();
      }
    } catch {
      await delay(50);
    }
  }
  throw new Error(`Tremula server on port ${port} did not become ready within ${timeoutMs}ms`);
}

async function stopProcess(proc: ChildProcess): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) return;
  const exited = new Promise<void>((resolve) => {
    proc.once("exit", () => resolve());
  });
  proc.kill("SIGTERM");
  const timedOut = await Promise.race([
    exited.then(() => false),
    delay(3000).then(() => true),
  ]);
  if (timedOut) {
    proc.kill("SIGKILL");
    await exited;
  }
}

describe("Standalone Live Integration Tests", { skip: !HAS_BINARY }, () => {
  let proc: ChildProcess;
  let port: number;
  let client: Client;

  before(async () => {
    port = await getFreePort();
    proc = spawn(
      TREMULA_BIN,
      ["--host=127.0.0.1", `--port=${port}`, "--workers=4", "--allow-unauthenticated"],
      { stdio: "ignore" },
    );
    await waitForServer(port);
    client = await Client.connect({ host: "127.0.0.1", port });
  });

  after(async () => {
    await client?.close();
    if (proc) await stopProcess(proc);
  });

  it("supports ping, hello, info, metrics, dbsize, and memory/shard admin ops", async () => {
    assert.equal(await client.ping(), "pong");
    assert.equal(await client.ping("hello"), "hello");

    const hello = await client.hello();
    assert.equal(hello["server"], "tremula");
    assert.equal(hello["wire_version"], 1);
    assert.equal(hello["encoding"], "cbor");

    const info = await client.info();
    assert.equal(typeof info["slot_count"], "number");

    const metrics = await client.metrics();
    assert.equal(typeof metrics, "object");

    assert.equal(await client.shardSetDepth("custom_ns", 2), true);
    const rules = await client.shardRules();
    assert.equal(rules["custom_ns"], 2);
    const route = await client.shardRoute("custom_ns.k1.field");
    assert.equal(route["single_shard"], true);
    assert.equal(route["owner_key"], "custom_ns.k1");
    assert.equal(await client.shardDelDepth("custom_ns"), true);

    const memStats = await client.memoryStats();
    assert.equal(typeof memStats["used_bytes"], "number");
    const shardStats = await client.shardStats();
    assert.ok(Array.isArray(shardStats));
  });

  it("supports tree ops, filter queries, counters, toggles, TTL/expiry", async () => {
    assert.equal(await client.set("users.alice", { name: "Alice", age: 30 }), true);
    assert.equal(await client.exists("users.alice"), true);
    assert.equal(await client.type("users.alice"), "map");
    assert.deepEqual(await client.get("users.alice.name"), "Alice");

    assert.equal(await client.merge("users.alice", { role: "admin" }), true);
    assert.deepEqual(await client.get("users.alice"), { name: "Alice", age: 30, role: "admin" });

    const meta = await client.getMeta("users.alice");
    assert.ok(meta !== null);
    assert.equal(typeof meta["version"], "number");
    const ver = meta["version"] as number;

    // if_version & nx/xx guards
    assert.equal(await client.set("users.alice.age", 31, { nx: true }), false);
    assert.equal(await client.set("users.alice.age", 31, { xx: true }), true);
    assert.equal(await client.set("users.alice", { name: "Wrong" }, { ifVersion: ver + 99 }), false);

    const kids = await client.children("users");
    assert.ok(kids.includes("alice"));
    assert.ok((await client.dbsize()) >= 1);
    assert.ok((await client.memoryUsage("users.alice"))! > 0);
    assert.ok(Array.isArray(await client.memoryTop(5)));

    // Filter query
    await client.set("cart", [
      { sku: "apple", qty: 1 },
      { sku: "banana", qty: 3 },
      { sku: "cherry", qty: 2 },
    ]);
    const filtered = await client.get("cart[?(@.qty > 1)].sku");
    assert.deepEqual(filtered, ["banana", "cherry"]);

    // Counters & toggle
    assert.equal(await client.incr("counters.views"), 1);
    assert.equal(await client.incr("counters.views", 4), 5);
    assert.equal(await client.decr("counters.views", 2), 3);
    assert.equal(await client.incrFloat("counters.score", 1.5), 1.5);
    assert.equal(await client.incrFloat("counters.score", 2.25), 3.75);
    assert.equal(await client.toggle("flags.dark_mode"), true);
    assert.equal(await client.toggle("flags.dark_mode"), false);

    // Expiry / pttl / ttl / persist / touch
    await client.set("ephemeral.key", "val", { idleTtlMs: 30_000 });
    assert.equal(await client.touch("ephemeral.key"), true);
    assert.equal(await client.expire("ephemeral.key", { ttlMs: 10_000 }), true);
    const pttl = await client.pttl("ephemeral.key");
    assert.ok(pttl > 0 && pttl <= 10_000);
    const ttl = await client.ttl("ephemeral.key");
    assert.ok(ttl >= 0 && ttl <= 10);
    assert.equal(await client.persist("ephemeral.key"), true);
    assert.equal(await client.pttl("ephemeral.key"), -1);

    // Date (Tag 0) and binary bytes round-trip
    const ts = new Date("2026-01-02T03:04:05.000Z");
    await client.set("types.timestamp", ts);
    const gotTs = await client.get("types.timestamp");
    assert.ok(gotTs instanceof Date);
    assert.equal(gotTs.toISOString(), ts.toISOString());

    const rawBytes = Buffer.from([0xde, 0xad, 0xbe, 0xef]);
    await client.set("types.bytes", rawBytes);
    const gotBytes = await client.get("types.bytes");
    assert.ok(gotBytes instanceof Uint8Array);
    assert.deepEqual(Buffer.from(gotBytes), rawBytes);

    assert.equal(await client.del("ephemeral.key"), 1);
    assert.equal(await client.exists("ephemeral.key"), false);
  });

  it("supports atomic batches with passing and failing guards", async () => {
    await client.set("acct.balance", 100);
    const ok = await client.batch(
      [
        { op: "decr", path: "acct.balance", value: 25 },
        { op: "incr", path: "acct.spent", value: 25 },
      ],
      { guards: [{ path: "acct.balance", op: ">=", value: 25 }] },
    );
    assert.equal(ok["committed"], true);
    assert.deepEqual(ok["results"], [75, 25]);

    const fail = await client.batch(
      [{ op: "decr", path: "acct.balance", value: 200 }],
      { guards: [{ path: "acct.balance", op: ">=", value: 200 }] },
    );
    assert.equal(fail["committed"], false);
    assert.equal(fail["failed_guard"], 0);
    assert.equal(await client.get("acct.balance"), 75);
  });

  it("supports leases (acquire, renew, release)", async () => {
    const acq = await client.leaseAcquire("locks.job1", 5000, "worker-a");
    assert.equal(acq["acquired"], true);
    assert.equal(acq["owner"], "worker-a");
    const fence1 = acq["fence"] as number;

    const acq2 = await client.leaseAcquire("locks.job1", 5000, "worker-b");
    assert.equal(acq2["acquired"], false);

    const ren = await client.leaseRenew("locks.job1", fence1, 10_000);
    assert.equal(ren["renewed"], true);
    const fence2 = ren["fence"] as number;
    assert.ok(fence2 > fence1);

    assert.equal(await client.leaseRelease("locks.job1", fence2), true);
  });

  it("supports lists, sets (Tag 258), and sorted sets", async () => {
    // Lists
    assert.equal(await client.listPush("lists.q", ["b", "c"]), 2);
    assert.equal(await client.listPush("lists.q", ["a"], { left: true }), 3);
    assert.equal(await client.listLen("lists.q"), 3);
    assert.deepEqual(await client.listRange("lists.q", 0, -1), ["a", "b", "c"]);
    assert.equal(await client.listPop("lists.q", { left: true }), "a");
    assert.equal(await client.listPop("lists.q"), "c");

    // Sets (Tag 258)
    assert.equal(await client.setAdd("sets.tags", ["ts", "node", "cbor"]), 3);
    assert.equal(await client.setCard("sets.tags"), 3);
    assert.equal(await client.setIsMember("sets.tags", "ts"), true);
    const members = await client.setMembers("sets.tags");
    assert.ok(members instanceof Set);
    assert.equal(members.size, 3);
    assert.ok(members.has("cbor"));
    assert.equal(await client.setRem("sets.tags", ["node"]), 1);
    assert.equal(await client.setCard("sets.tags"), 2);

    // Sorted Sets
    assert.equal(await client.zsetAdd("zsets.lb", "alice", 100), 1);
    assert.equal(
      await client.zsetAdd("zsets.lb", [
        ["bob", 200],
        ["carol", 150],
      ]),
      2,
    );
    assert.equal(await client.zsetCard("zsets.lb"), 3);
    assert.equal(await client.zsetScore("zsets.lb", "bob"), 200);
    assert.equal(await client.zsetRank("zsets.lb", "bob", { reverse: true }), 0);
    assert.equal(await client.zsetIncr("zsets.lb", "alice", 75), 175);

    const top = await client.zsetRange("zsets.lb", { start: 0, stop: 1, reverse: true });
    assert.equal(top[0]!["member"], "bob");
    assert.equal(top[1]!["member"], "alice");

    const byScore = await client.zsetRangeByScore("zsets.lb", { min: 140, max: 180 });
    assert.equal(byScore.length, 2);

    const poppedMin = await client.zsetPopMin("zsets.lb", 1);
    assert.equal(poppedMin[0]!["member"], "carol");
    const poppedMax = await client.zsetPopMax("zsets.lb", 1);
    assert.equal(poppedMax[0]!["member"], "bob");
    assert.equal(await client.zsetRem("zsets.lb", ["alice"]), 1);
  });

  it("supports streams and consumer groups", async () => {
    const id1 = await client.streamAdd("streams.events", { kind: "signup", user: "u1" });
    const id2 = await client.streamAdd("streams.events", { kind: "purchase", user: "u1" });
    assert.equal(await client.streamLen("streams.events"), 2);

    const entries = await client.streamRange("streams.events");
    assert.equal(entries.length, 2);
    assert.equal(entries[0]!["id"], id1);
    assert.equal(entries[1]!["id"], id2);

    assert.equal(
      await client.streamGroupCreate("streams.events", "workers", { start: "0-0" }),
      true,
    );
    const read = await client.streamGroupRead("streams.events", "workers", "c1", { count: 10 });
    assert.equal(read.length, 2);

    const pending = await client.streamGroupPending("streams.events", "workers");
    assert.equal(pending.length, 2);

    assert.equal(await client.streamGroupAck("streams.events", "workers", [id1, id2]), 2);
    assert.equal((await client.streamGroupPending("streams.events", "workers")).length, 0);

    assert.equal(await client.streamTrim("streams.events", { maxLen: 1 }), 1);
    assert.equal(await client.streamLen("streams.events"), 1);
  });

  it("supports bloom filters, HyperLogLog, time series, bitmaps, and secondary indexes", async () => {
    // Bloom
    assert.equal(await client.bloomAdd("prob.bf", ["alpha", "beta"], { capacity: 1000 }), 2);
    assert.equal(await client.bloomExists("prob.bf", "alpha"), true);
    assert.equal(await client.bloomExists("prob.bf", "missing-xyz"), false);
    const bfInfo = await client.bloomInfo("prob.bf");
    assert.ok(bfInfo !== null && Number(bfInfo["count"]) >= 2);

    // HyperLogLog
    assert.equal(await client.hllAdd("prob.hll1", ["a", "b", "c"]), true);
    assert.equal(await client.hllAdd("prob.hll2", ["c", "d", "e"]), true);
    assert.ok((await client.hllCount("prob.hll1")) >= 2);
    assert.ok((await client.hllMerge("prob.hll_merged", ["prob.hll1", "prob.hll2"])) >= 4);

    // Time Series
    await client.tsAdd("metrics.cpu", 10.0, { timestampMs: 1000 });
    await client.tsAdd("metrics.cpu", 20.0, { timestampMs: 1500 });
    await client.tsAdd("metrics.cpu", 40.0, { timestampMs: 2500 });
    assert.equal(await client.tsLen("metrics.cpu"), 3);
    assert.deepEqual(await client.tsLatest("metrics.cpu"), [2500, 40]);
    assert.equal((await client.tsRange("metrics.cpu", { fromMs: 1000, toMs: 2000 })).length, 2);
    const agg = await client.tsAggregate("metrics.cpu", 1000, { agg: "avg" });
    assert.deepEqual(agg, [
      [1000, 15],
      [2000, 40],
    ]);

    // Bitmaps
    assert.equal(await client.bitSet("bits.b1", 1, 1), 0);
    assert.equal(await client.bitSet("bits.b1", 5, 1), 0);
    assert.equal(await client.bitGet("bits.b1", 5), 1);
    assert.equal(await client.bitCount("bits.b1"), 2);
    await client.bitSet("bits.b2", 5, 1);
    await client.bitSet("bits.b2", 7, 1);
    assert.ok((await client.bitOp("bits.and", "and", ["bits.b1", "bits.b2"])) >= 1);
    assert.equal(await client.bitCount("bits.and"), 1);

    // Secondary Indexes
    await client.set("docs.d1", { status: "open", title: "Bug 1" });
    await client.set("docs.d2", { status: "closed", title: "Bug 2" });
    await client.set("docs.d3", { status: "open", title: "Bug 3" });
    const idx = await client.indexCreate("docs_by_status", "docs", "status");
    assert.equal(idx["name"], "docs_by_status");
    const list = await client.indexList();
    assert.ok(list.some((i) => i["name"] === "docs_by_status"));
    const matches = (await client.indexQuery("docs_by_status", "open")) as string[];
    assert.deepEqual(matches.sort(), ["docs.d1", "docs.d3"]);
    const withValues = (await client.indexQuery("docs_by_status", "open", {
      includeValues: true,
    })) as Record<string, unknown>;
    assert.ok("docs.d1" in withValues && "docs.d3" in withValues);
    assert.equal(await client.indexDrop("docs_by_status"), true);
  });

  it("supports preparePath ('PH' handle), pipeline, and sendNoReply", async () => {
    const handle = await client.preparePath("prepared.item");
    assert.equal(handle.length, 6);
    assert.equal(handle.subarray(0, 2).toString("ascii"), "PH");

    assert.equal(await client.set(handle, "fast"), true);
    assert.equal(await client.get(handle), "fast");

    const pipeRes = await client.pipeline([
      { op: "set", path: "pipe.a", value: 10 },
      { op: "incr", path: "pipe.a", value: 5 },
      { op: "get", path: "pipe.a" },
    ]);
    assert.deepEqual(pipeRes, [true, 15, 15]);

    await client.sendNoReply("incr", "noreply.hits");
    await client.sendNoReply("incr", "noreply.hits");
    // A subsequent request on the same connection sees prior NO_REPLY writes in order.
    assert.equal(await client.get("noreply.hits"), 2);
  });

  it("supports live subscriptions (watch, streamFollow, liveQuery, unsubscribe)", async () => {
    const writer = await Client.connect({ host: "127.0.0.1", port });
    try {
      // watch (via AsyncIterable)
      const watchSub = await client.watch("sub_watch");
      await writer.set("sub_watch.x", 42);
      let watchEv = null;
      for await (const ev of watchSub) {
        watchEv = ev;
        break;
      }
      assert.ok(watchEv !== null);
      assert.equal(watchEv["kind"], "watch");
      assert.equal(watchEv["event"], "change");
      assert.equal(watchEv["path"], "sub_watch.x");
      assert.equal(watchEv["value"], 42);
      assert.equal(await client.unsubscribe(watchSub), true);
      assert.equal(watchSub.closed, true);

      // streamFollow
      const followSub = await client.streamFollow("sub_stream", "$");
      const entryId = await writer.streamAdd("sub_stream", { msg: "hi" });
      const streamEv = await followSub.next(2000);
      assert.ok(streamEv !== null);
      assert.equal(streamEv["kind"], "stream");
      assert.equal(streamEv["event"], "entry");
      assert.equal(streamEv["id"], entryId);
      assert.deepEqual(streamEv["payload"], { msg: "hi" });
      assert.equal(await followSub.unsubscribe(), true);

      // liveQuery
      await writer.set("sub_lq", [
        { name: "a", score: 10 },
        { name: "b", score: 50 },
      ]);
      const lqSub = await client.liveQuery("sub_lq[?(@.score >= 30)].name");
      const initial = await lqSub.next(2000);
      assert.ok(initial !== null);
      assert.equal(initial["kind"], "live_query");
      assert.equal(initial["event"], "initial");
      assert.deepEqual(initial["value"], ["b"]);

      await writer.set("sub_lq", [
        { name: "a", score: 40 },
        { name: "b", score: 50 },
      ]);
      const update = await lqSub.next(2000);
      assert.ok(update !== null);
      assert.equal(update["event"], "update");
      assert.deepEqual(update["value"], ["a", "b"]);
      assert.equal(await lqSub.unsubscribe(), true);
    } finally {
      await writer.close();
    }
  });

  it("raises typed errors for WRONGTYPE and INVALIDPATH", async () => {
    await client.set("err.str", "not-a-list");
    await assert.rejects(
      () => client.listPush("err.str", ["x"]),
      (err: unknown) => err instanceof WrongTypeError && err.code === "WRONGTYPE",
    );

    await assert.rejects(
      () => client.set("err..bad", 1),
      (err: unknown) => err instanceof InvalidPathError && err.code === "INVALIDPATH",
    );
  });

  it("supports --acl token authentication", async () => {
    const authPort = await getFreePort();
    const authProc = spawn(
      TREMULA_BIN,
      ["--host=127.0.0.1", `--port=${authPort}`, "--workers=2", "--acl=secret:admin:*=rwsa"],
      { stdio: "ignore" },
    );
    try {
      await waitForServer(authPort);

      // Unauthenticated call fails with NOAUTH
      const unauth = await Client.connect({ host: "127.0.0.1", port: authPort });
      try {
        await assert.rejects(
          () => unauth.get("foo"),
          (err: unknown) => err instanceof ClientError && err.code === "NOAUTH",
        );
        const res = await unauth.auth("secret");
        assert.equal(res["authenticated"], true);
        assert.equal(res["name"], "admin");
        assert.equal(await unauth.set("foo", "bar"), true);
      } finally {
        await unauth.close();
      }

      // Auto-auth via connect({ token })
      const authed = await Client.connect({
        host: "127.0.0.1",
        port: authPort,
        token: "secret",
      });
      try {
        assert.equal(await authed.get("foo"), "bar");
      } finally {
        await authed.close();
      }
    } finally {
      await stopProcess(authProc);
    }
  });

  it("supports typed object mapping (defineModel, surgical incr + getAs, mergeAs, Zod & Standard Schema)", async () => {
    const MetaModel = defineModel({
      ipAddr: t.field("ip_addr", t.string()),
      region: t.string({ default: "us-east" }),
    });

    const SessionModel = defineModel({
      userId: t.field("user_id", t.string()),
      views: t.int({ default: 0 }),
      active: t.bool({ default: true }),
      createdAt: t.field("created_at", t.date()),
      roles: t.set(t.string()),
      token: t.optional(t.bytes()),
      tags: t.array(t.string(), { default: () => [] }),
      meta: t.optional(MetaModel),
    });

    type Session = InferModel<typeof SessionModel>;

    const createdAt = new Date("2026-04-05T06:07:08.000Z");
    const token = new Uint8Array([0x01, 0x02, 0x03, 0x04]);

    assert.equal(
      await client.setAs(
        "sessions.s1",
        {
          userId: "alice",
          createdAt,
          roles: new Set(["admin", "member"]),
          token,
          meta: { ipAddr: "10.0.0.1" },
        },
        SessionModel,
        { ttlMs: 60_000 },
      ),
      true,
    );

    // Wire layout uses renamed snake_case keys
    assert.equal(await client.get<string>("sessions.s1.user_id"), "alice");

    // Surgical server-side increment + partial mergeAs
    assert.equal(await client.incr("sessions.s1.views"), 1);
    assert.equal(await client.incr("sessions.s1.views", 4), 5);
    assert.equal(
      await client.mergeAs(
        "sessions.s1",
        { active: false, tags: ["vip"], meta: { ipAddr: "10.0.0.2", region: "eu-west" } },
        SessionModel,
      ),
      true,
    );

    // Hydrate back as typed Session
    const session: Session | null = await client.getAs("sessions.s1", SessionModel);
    assert.ok(session !== null);
    assert.equal(session.userId, "alice");
    assert.equal(session.views, 5);
    assert.equal(session.active, false);
    assert.ok(session.createdAt instanceof Date);
    assert.equal(session.createdAt.toISOString(), createdAt.toISOString());
    assert.ok(session.roles instanceof Set);
    assert.deepEqual(Array.from(session.roles).sort(), ["admin", "member"]);
    assert.ok(session.token instanceof Uint8Array);
    assert.deepEqual(session.token, token);
    assert.deepEqual(session.tags, ["vip"]);
    assert.deepEqual(session.meta, { ipAddr: "10.0.0.2", region: "eu-west" });

    // Missing path returns null
    assert.equal(await client.getAs("sessions.missing", SessionModel), null);

    // Duck-typed Zod ({ parse }) & Standard Schema (~standard) against live data
    const ZodMeta: ParseSchema<{ ip_addr: string; region: string }> = {
      parse(input: unknown) {
        const obj = input as Record<string, unknown>;
        if (!obj || typeof obj["ip_addr"] !== "string" || typeof obj["region"] !== "string") {
          throw new Error("invalid meta");
        }
        return { ip_addr: obj["ip_addr"], region: obj["region"] };
      },
    };
    const stdViews: StandardSchemaV1<unknown, number> = {
      "~standard": {
        version: 1,
        vendor: "test",
        validate(input: unknown) {
          return typeof input === "number"
            ? { value: input }
            : { issues: [{ message: "expected number" }] };
        },
      },
    };

    assert.deepEqual(await client.getAs("sessions.s1.meta", ZodMeta), {
      ip_addr: "10.0.0.2",
      region: "eu-west",
    });
    assert.equal(await client.getAs("sessions.s1.views", stdViews), 5);

    // Validation failure surfaces as ValidationError (instanceof TremulaError)
    await client.set("sessions.broken", { user_id: 123, created_at: "bad" });
    await assert.rejects(
      () => client.getAs("sessions.broken", SessionModel),
      (err: unknown) => err instanceof ValidationError && err instanceof TremulaError,
    );
  });
});
