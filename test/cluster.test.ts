import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { after, before, describe, it } from "node:test";
import { Client, ClusterClient } from "../src/index.js";

const DEFAULT_BIN = "/Users/stephenbelanger/Code/crystal/tremula/tremula/bin/tremula";
const TREMULA_BIN = process.env["TREMULA_BIN"] ?? DEFAULT_BIN;
const HAS_BINARY = fs.existsSync(TREMULA_BIN);

async function getFreePorts(count: number): Promise<number[]> {
  const servers: net.Server[] = [];
  const ports: number[] = [];
  try {
    for (let i = 0; i < count; i++) {
      const srv = net.createServer();
      srv.unref();
      await new Promise<void>((resolve, reject) => {
        srv.on("error", reject);
        srv.listen(0, "127.0.0.1", () => resolve());
      });
      const addr = srv.address();
      if (!addr || typeof addr === "string") throw new Error("Failed to bind ephemeral port");
      servers.push(srv);
      ports.push(addr.port);
    }
  } finally {
    await Promise.all(
      servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))),
    );
  }
  return ports;
}

async function stopProcess(proc: ChildProcess, signal: NodeJS.Signals = "SIGTERM"): Promise<void> {
  if (proc.exitCode !== null || proc.signalCode !== null) return;
  const exited = new Promise<void>((resolve) => {
    proc.once("exit", () => resolve());
  });
  proc.kill(signal);
  const timedOut = await Promise.race([
    exited.then(() => false),
    delay(3000).then(() => true),
  ]);
  if (timedOut) {
    proc.kill("SIGKILL");
    await exited;
  }
}

async function waitForClusterReady(ports: number[], timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const c = await Client.connect({ host: "127.0.0.1", port: ports[0]!, connectTimeoutMs: 500 });
      try {
        const topo = await c.clusterTopology();
        const nodes = topo["nodes"] as Record<string, Record<string, unknown>> | undefined;
        const slots = topo["slots"] as Array<Record<string, unknown>> | undefined;
        const activeCount = nodes
          ? Object.values(nodes).filter((n) => !n["suspended"]).length
          : 0;
        const allAssigned =
          Array.isArray(slots) &&
          slots.length > 0 &&
          slots.every((s) => typeof s["primary"] === "string");
        if (activeCount === ports.length && allAssigned) {
          return;
        }
      } finally {
        await c.close();
      }
    } catch {
      // retry
    }
    await delay(100);
  }
  throw new Error(`3-node cluster did not become ready within ${timeoutMs}ms`);
}

describe("3-Node Cluster Integration Tests", { skip: !HAS_BINARY }, () => {
  let tmpDir: string;
  let ports: number[] = [];
  let procs: ChildProcess[] = [];
  let cluster: ClusterClient;

  before(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "tremula-node-cluster-"));
    const storeDir = path.join(tmpDir, "store");
    fs.mkdirSync(storeDir, { recursive: true });
    ports = await getFreePorts(3);

    for (let i = 0; i < 3; i++) {
      const port = ports[i]!;
      const proc = spawn(
        TREMULA_BIN,
        [
          "--host=127.0.0.1",
          `--port=${port}`,
          `--node-name=node${i + 1}`,
          `--store=file://${storeDir}`,
          "--no-journal",
          "--workers=4",
          "--shard-depth=sessions=2",
          "--replication-factor=2",
          "--failover-timeout=150",
          "--allow-unauthenticated",
        ],
        { stdio: "ignore" },
      );
      procs.push(proc);
    }

    await waitForClusterReady(ports);
    cluster = await ClusterClient.connect({
      seeds: ports.map((p) => ["127.0.0.1", p] as [string, number]),
      writeTimeoutMs: 15_000,
    });
  });

  after(async () => {
    await cluster?.close();
    await Promise.all(procs.map((p) => stopProcess(p)));
    if (tmpDir) {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("discovers topology and applies shard-depth routing", () => {
    assert.equal(cluster.nodes.length, 3);
    assert.ok(cluster.epoch >= 1);
    assert.equal(cluster.router.slotFor("sessions.s1.user"), 140);
    assert.equal(cluster.router.slotFor("sessions.s2"), 165);
    assert.equal(cluster.router.slotFor("counter"), 99);
  });

  it("supports durable and replicated writes and read-your-writes stickiness", async () => {
    assert.equal(
      await cluster.set("sessions.s1.user", "alice", { consistency: "durable" }),
      true,
    );
    // Immediate read-your-writes must see the written value
    assert.equal(await cluster.get("sessions.s1.user"), "alice");

    assert.equal(
      await cluster.set("sessions.s2.user", "bob", { consistency: "replicated" }),
      true,
    );
    assert.equal(await cluster.get("sessions.s2.user"), "bob");
    assert.equal(await cluster.get("sessions.s2.user", { consistency: "primary" }), "bob");
  });

  it("supports multi-slot pipelines in order", async () => {
    const res = await cluster.pipeline([
      { op: "set", path: "sessions.p1.v", value: 10 },
      { op: "set", path: "sessions.p2.v", value: 20 },
      { op: "incr", path: "sessions.p1.v", value: 5 },
      { op: "incr", path: "sessions.p2.v", value: 7 },
      { op: "get", path: "sessions.p1.v" },
      { op: "get", path: "sessions.p2.v" },
    ]);
    assert.deepEqual(res, [true, true, 15, 27, 15, 27]);
  });

  it("automatically retries and succeeds across single-node failover", async () => {
    const key = "sessions.failover.counter";
    await cluster.set(key, 1, { consistency: "durable" });

    // Deterministically find and kill the primary node hosting this key's slot
    const slot = cluster.router.slotFor(key)!;
    const topo = await cluster.clusterTopology();
    const slots = topo["slots"] as Array<Record<string, unknown>>;
    const nodes = topo["nodes"] as Record<string, Record<string, unknown>>;
    const primaryId = slots[slot]!["primary"] as string;
    const primaryPort = Number(nodes[primaryId]!["port"]);
    const victimIdx = ports.indexOf(primaryPort);
    assert.ok(victimIdx >= 0, `Expected primary port ${primaryPort} in ${ports.join(",")}`);

    await stopProcess(procs[victimIdx]!, "SIGKILL");

    // ClusterClient must refresh topology and retry idempotently across the primary failover
    const nextVal = await cluster.incr(key, 1, {
      consistency: "durable",
    });
    assert.equal(nextVal, 2);
    assert.equal(await cluster.get(key), 2);

    // Multi-slot pipeline also continues working on the 2 surviving nodes
    const afterFailover = await cluster.pipeline([
      { op: "set", path: "sessions.post1.ok", value: true },
      { op: "set", path: "sessions.post2.ok", value: true },
      { op: "get", path: "sessions.post1.ok" },
      { op: "get", path: "sessions.post2.ok" },
    ]);
    assert.deepEqual(afterFailover, [true, true, true, true]);
  });
});
