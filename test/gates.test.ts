import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { after, before, describe, it } from "node:test";
import {
  Client,
  ClientError,
  ClusterClient,
  type TremulaMap,
  type TremulaValue,
} from "../src/index.js";

// No default as in the other tests, because an older server doesn't have any of this.
const TREMULA_BIN = process.env["TREMULA_BIN"] ?? "";
const HAS_BINARY = fs.existsSync(TREMULA_BIN);

// Both are from `spec/objects` of the server, where their source is.
const fixture = (name: string) =>
  fs.readFileSync(new URL(`../../test/fixtures/${name}`, import.meta.url));

async function getFreePorts(count: number): Promise<number[]> {
  const servers = await Promise.all(
    Array.from(
      { length: count },
      () =>
        new Promise<net.Server>((resolve, reject) => {
          const server = net.createServer();
          server.on("error", reject);
          server.listen(0, "127.0.0.1", () => resolve(server));
        }),
    ),
  );
  const ports = servers.map((server) => (server.address() as net.AddressInfo).port);
  await Promise.all(servers.map((s) => new Promise<void>((resolve) => s.close(() => resolve()))));
  return ports;
}

class Nodes {
  readonly directory = fs.mkdtempSync(path.join(os.tmpdir(), "tremula-node-gates-"));
  ports: number[] = [];
  private processes: ChildProcess[] = [];

  async start(count: number): Promise<void> {
    this.ports = await getFreePorts(count);
    this.processes = this.ports.map((port, i) =>
      spawn(
        TREMULA_BIN,
        [
          "--host=127.0.0.1",
          `--port=${port}`,
          `--node-name=node${i + 1}`,
          `--store=file://${this.directory}/store`,
          "--no-journal",
          "--workers=2",
          "--slots=16",
          "--failover-timeout=500",
          "--shard-depth=orders=2",
          "--shard-depth=probe=2",
          "--allow-unauthenticated",
        ],
        { stdio: "ignore", cwd: this.directory },
      ),
    );
    const deadline = Date.now() + 20_000;
    while (!(await Promise.all(this.ports.map((port) => this.isReady(port)))).every(Boolean)) {
      if (Date.now() > deadline) throw new Error("The nodes did not become ready");
      await delay(100);
    }
  }

  private async isReady(port: number): Promise<boolean> {
    try {
      const client = await Client.connect({ port, connectTimeoutMs: 500 });
      try {
        const topology = await client.clusterTopology();
        return (
          Object.keys(topology["nodes"] as TremulaMap).length === this.ports.length &&
          (topology["slots"] as TremulaMap[]).every((slot) => slot["primary"] !== null)
        );
      } finally {
        await client.close();
      }
    } catch {
      return false;
    }
  }

  async stop(): Promise<void> {
    await Promise.all(
      this.processes.map(async (proc) => {
        if (proc.exitCode !== null || proc.signalCode !== null) return;
        const exited = new Promise((resolve) => proc.once("exit", resolve));
        proc.kill("SIGTERM");
        const timer = setTimeout(() => proc.kill("SIGKILL"), 3000);
        await exited;
        clearTimeout(timer);
      }),
    );
    fs.rmSync(this.directory, { recursive: true, force: true });
  }
}

async function rejectsWith(code: string, action: () => Promise<unknown>): Promise<ClientError> {
  let error: unknown;
  await assert.rejects(action, (err) => {
    error = err;
    return true;
  });
  assert.ok(error instanceof ClientError, String(error));
  assert.equal(error.code, code, error.message);
  assert.ok(error.detail.length > 0);
  return error;
}

const SECRET = { state: "new", owner: "ann", secret: 7 };

function gateTests(kind: string, size: number, connect: (ports: number[]) => Promise<Client | ClusterClient>) {
  describe(`Gates, methods and plugins with ${kind}`, { skip: !HAS_BINARY }, () => {
    const nodes = new Nodes();
    let app: Client | ClusterClient;

    before(async () => {
      await nodes.start(size);
      app = await connect(nodes.ports);
      await app.clusterUpgrade();
    });

    after(async () => {
      await app?.close();
      await nodes.stop();
    });

    it("attaches a gate, reports, goes back, detaches and prunes", async () => {
      await app.set("orders.bad", { state: "unknown" });
      const component = await app.pluginPut(fixture("gatekeeper.wasm"));
      const settings = await app.pluginPut(Buffer.from("rules"));
      assert.match(component, /^[0-9a-f]{64}$/);

      await rejectsWith("BADPLUGIN", () => app.pluginAttach("orders.*", "rules"));
      const reported = await app.pluginAttach("orders.*", "rules", { component, settings, report: true });
      assert.equal(reported["changed"], true);
      assert.deepEqual(reported["unconfirmed"], []);
      const plugins = async () => (await app.pluginList())["plugins"] as TremulaMap[];
      assert.deepEqual((await plugins()).map((p) => [p["name"], p["mode"]]), [["rules", "report"]]);

      // The gate has no objection to what is there already, but only to this order when it is written.
      const checked = await app.gateCheck();
      assert.equal(checked["checked"], 1);
      assert.equal(checked["failed"], 0);
      await app.set("orders.bad.note", "x");

      const names = await app.pluginPut(Buffer.from("name"));
      const refused = await rejectsWith("INVALIDDATA", () =>
        app.pluginAttach("orders.*", "rules", { settings: names, report: false }),
      );
      assert.match(refused.detail, /orders\.bad/);
      const forced = await app.pluginAttach("orders.*", "rules", { settings: names, report: false, force: true });
      assert.equal((forced["before"] as TremulaMap)["refused"], 1);
      const found = await app.gateCheck("orders", 1);
      assert.equal(found["refused"], 1);
      assert.equal((found["problems"] as TremulaMap[])[0]!["path"], "orders.bad");
      await rejectsWith("REFUSED", () => app.set("orders.bad.note", "y"));

      assert.equal((await app.pluginRollBack("orders.*", "rules"))["changed"], true);
      assert.deepEqual((await plugins()).map((p) => p["mode"]), ["report"]);
      assert.deepEqual((await app.pluginDetach("orders.*", "rules"))["unconfirmed"], []);
      assert.deepEqual(await plugins(), []);
      assert.deepEqual((await app.pluginPrune()).sort(), [component, settings, names].sort());
      assert.deepEqual(await app.pluginPrune(), []);
      await app.del("orders");
    });

    it("lets objects do something, on whose behalf it says", async () => {
      await rejectsWith("NOCLASS", () => app.callMethod("probe.p1.incr"));
      await app.pluginAttach("probe.*", "probe", {
        component: await app.pluginPut(fixture("probe.wasm")),
      });
      for (let i = 0; i < 6; i++) {
        assert.equal(await app.callMethod(`probe.p${i}.incr`), 1);
        assert.equal(await app.callMethod<number>(`probe.p${i}.incr`, null, { consistency: "eventual" }), 2);
        assert.deepEqual(await app.callMethod(`probe.p${i}.echo`, { a: [1, "x"] }), { a: [1, "x"] });
        assert.equal(await app.callMethod(`probe.p${i}.who`), null);
        assert.equal(await app.withIdentity("ann").callMethod(`probe.p${i}.who`), "ann");
        assert.equal(await app.get(`probe.p${i}.number`, { consistency: "primary" }), 2);
      }
      const error = await rejectsWith("REFUSED", () => app.callMethod("probe.p1.change_and_refuse"));
      assert.match(error.message, /^REFUSED no: on purpose/);

      const identities: TremulaValue[] = [0, "", false, { id: 1, roles: ["a"] }];
      for (const identity of identities) {
        assert.deepEqual(await app.withIdentity(identity as string).callMethod("probe.p1.who"), identity);
      }
    });

    it("decides by the identity in everything that is sent", async () => {
      await app.pluginAttach("orders.*", "rules", {
        component: await app.pluginPut(fixture("gatekeeper.wasm")),
        settings: await app.pluginPut(Buffer.from("rules")),
      });
      const ann = app.withIdentity("ann");
      const bob = app.withIdentity("bob");
      for (let i = 0; i < 6; i++) {
        const order = `orders.o${i}`;
        await app.set(order, SECRET);
        await ann.set(`${order}.note`, "hers");
        await app.set(`${order}.note`, "ours");
        for (const allowed of [app, ann]) {
          assert.equal(await allowed.get(`${order}.secret`, { consistency: "primary" }), 7);
          await allowed.batch([{ op: "set", path: `${order}.x`, value: 1 }]);
          assert.deepEqual(
            await allowed.pipeline([{ op: "get", path: `${order}.x`, opts: { consistency: "primary" } }]),
            [1],
          );
        }

        await rejectsWith("DENIED", () => bob.get(`${order}.secret`, { consistency: "primary" }));
        await rejectsWith("DENIED", () => bob.get(order, { consistency: "primary" }));
        const written = { op: "set", path: `${order}.x`, value: 2 };
        await rejectsWith("DENIED", () => bob.set(`${order}.x`, 2));
        await rejectsWith("DENIED", () => bob.request(written));
        await rejectsWith("DENIED", () => bob.request({ ...written, opts: { identity: "ann" } }));
        await rejectsWith("DENIED", () => bob.batch([written]));
        await rejectsWith("DENIED", () => bob.pipeline([{ op: "ping" }, written]));
        assert.equal(await bob.get(`${order}.x`, { consistency: "primary" }), 1);
      }
      // One pipeline for several slots.
      await rejectsWith("DENIED", () =>
        bob.pipeline(Array.from({ length: 6 }, (_, i) => ({ op: "set", path: `orders.o${i}.x`, value: 3 }))),
      );
      for (let i = 0; i < 6; i++) {
        assert.equal(await app.get(`orders.o${i}.x`, { consistency: "primary" }), 1);
      }
      await rejectsWith("REFUSED", () => app.set("orders.o1.state", "sent"));
      await rejectsWith("NOPERM", () => bob.pluginList());
      assert.equal((await bob.hello())["server"], "tremula");
    });

    it("shows subscribers only what they may see", async () => {
      const client = app instanceof Client ? app : await Client.connect({ port: nodes.ports[0] });
      try {
        const bob = client.withIdentity("bob");
        const handle = await bob.preparePath("orders.o1.secret");
        assert.equal(await client.get(handle), 7);
        await rejectsWith("DENIED", () => bob.get(handle, { consistency: "primary" }));
        await rejectsWith("DENIED", () => bob.liveQuery("orders.o1.secret"));

        await bob.sendNoReply("set", "orders.o1.x", 9);
        assert.equal(await client.get("orders.o1.x", { consistency: "primary" }), 1);

        const his = await bob.watch("orders");
        const all = await client.watch("orders");
        const query = await bob.liveQuery("orders.o2.x");
        assert.equal((await query.next(5000))!["event"], "initial");
        await client.set("orders.o1.secret", 8);
        await client.set("orders.o2.x", 5);
        assert.equal((await all.next(5000))!["path"], "orders.o1.secret");
        assert.equal((await all.next(5000))!["path"], "orders.o2.x");
        assert.equal((await his.next(5000))!["path"], "orders.o2.x");
        assert.equal((await query.next(5000))!["value"], 5);
        assert.equal(await bob.unsubscribe(his), true);
        assert.equal(await query.unsubscribe(), true);
        assert.equal(await all.unsubscribe(), true);
      } finally {
        if (client !== app) await client.close();
      }
    });
  });
}

gateTests("a single connection", 1, (ports) => Client.connect({ port: ports[0] }));
gateTests("a cluster", 3, (ports) =>
  ClusterClient.connect({
    seeds: ports.map((port) => ["127.0.0.1", port] as [string, number]),
    writeTimeoutMs: 15_000,
  }),
);
