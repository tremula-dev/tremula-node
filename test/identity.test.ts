import assert from "node:assert/strict";
import net from "node:net";
import { after, afterEach, before, beforeEach, describe, it } from "node:test";
import {
  Client,
  ClusterClient,
  ConnectionOperations,
  FrameDecoder,
  FrameFlags,
  FrameType,
  TremulaOperations,
  decodeCbor,
  encodeCbor,
  encodeError,
  encodeFrame,
  isWriteOp,
  ConnectionError,
  NotSentError,
  t,
  type IdentifiedClient,
  type IdentifiedClusterClient,
  type TremulaMap,
  type TremulaValue,
} from "../src/index.js";

interface Seen {
  op: string;
  path: TremulaValue;
  value: TremulaValue;
  opts: TremulaMap;
  noReply: boolean;
}

/** Records requests, and answers each with something that the client accepts. */
class FakeServer {
  readonly seen: Seen[] = [];
  /** What to do with the next requests instead. */
  readonly failures: Array<"TRYAGAIN" | "hang up" | "ignore" | "ok"> = [];
  port = 0;
  connections = 0;
  /** The nodes of its cluster. */
  nodes: FakeServer[] = [this];
  private readonly sockets = new Set<net.Socket>();
  private readonly server = net.createServer((socket) => {
    this.sockets.add(socket);
    this.connections++;
    socket.on("close", () => this.sockets.delete(socket));
    socket.on("error", () => {});
    const decoder = new FrameDecoder();
    socket.on("data", (chunk) => {
      for (const frame of decoder.push(chunk)) {
        const [op, path, value, opts] = decodeCbor(frame.payload) as TremulaValue[];
        const noReply = (frame.flags & FrameFlags.NoReply) !== 0;
        if (op === "cluster.topology" && opts === undefined) {
          // The client asks for this itself, on behalf of nobody.
          socket.write(encodeFrame(FrameType.Response, frame.id, encodeCbor(this.topology())));
          continue;
        }
        this.seen.push({
          op: op as string,
          path: path ?? null,
          value: value ?? null,
          opts: (opts ?? {}) as TremulaMap,
          noReply,
        });
        const failure = this.failures.shift();
        if (failure === "hang up") {
          // After what was answered before.
          socket.end();
          return;
        }
        if (noReply || failure === "ignore") continue;
        socket.write(
          failure === "TRYAGAIN"
            ? encodeFrame(FrameType.Error, frame.id, encodeError(failure, "not now"))
            : encodeFrame(FrameType.Response, frame.id, encodeCbor(this.answer(op as string))),
        );
      }
    });
  });

  async start(): Promise<void> {
    await new Promise<void>((resolve) => this.server.listen(0, "127.0.0.1", resolve));
    this.port = (this.server.address() as net.AddressInfo).port;
  }

  async stop(): Promise<void> {
    for (const socket of this.sockets) socket.destroy();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  private answer(op: string): TremulaValue {
    if (op === "path.prepare") return Buffer.from("PH\0\0\0\x01", "latin1");
    if (op === "plugin.put") return { digest: "abc" };
    if (op === "plugin.prune") return { deleted: ["abc"] };
    return {};
  }

  private topology(): TremulaMap {
    return {
      epoch: 1,
      slot_count: 256,
      default_depth: 1,
      rules: {},
      nodes: Object.fromEntries(
        this.nodes.map(({ port }, i) => [
          `n${i + 1}`,
          { name: `n${i + 1}`, host: "127.0.0.1", port },
        ]),
      ),
      slots: Array.from({ length: 256 }, () => ({ primary: "n1", in_sync: [] })),
    };
  }
}

// Arguments for operations that can't be called with ("a.b", "x", 1).
const ARGUMENTS: Record<string, unknown[]> = {
  hello: [],
  flush: [{ consistency: "durable" }],
  getAs: ["a.b", t.record(t.string())],
  setAs: ["a.b", "x", t.string()],
  mergeAs: ["a.b", "x", t.string()],
  set: ["a.b", 1],
  merge: ["a.b", { x: 1 }],
  expire: ["a.b", { ttlMs: 1 }],
  streamTrim: ["a.b", { maxLen: 1 }],
  batch: [[{ op: "set", path: "a.b", value: 1 }]],
  listPush: ["a.b", ["x"]],
  zsetAdd: ["a.b", "x", 1],
  incr: ["a.b", 2],
  decr: ["a.b", 2],
  callMethod: ["a.b", { x: 1 }],
  gateCheck: ["a.b", 5],
  pluginPut: [new Uint8Array([1])],
  pluginAttach: ["a.*", "x", {}],
  pluginRollBack: ["a.*", "x"],
  save: [true],
  memoryTop: [1],
};

function methodsOf(type: { prototype: object }): string[] {
  return Object.getOwnPropertyNames(type.prototype).filter((name) => name !== "constructor");
}

const SHARED = methodsOf(TremulaOperations);
const CONNECTION = methodsOf(ConnectionOperations).filter((name) => name !== "call");

async function invoke(target: object, name: string): Promise<void> {
  const method = (target as Record<string, (...args: unknown[]) => Promise<unknown>>)[name]!;
  await method.apply(target, ARGUMENTS[name] ?? ["a.b", "x", 1]);
}

function methodsReachableFrom(object: object): Set<string> {
  const names = new Set<string>();
  for (let p = Object.getPrototypeOf(object); p !== Object.prototype; p = Object.getPrototypeOf(p)) {
    for (const name of Object.getOwnPropertyNames(p)) names.add(name);
  }
  names.delete("constructor");
  return names;
}

describe("withIdentity on the wire", () => {
  const server = new FakeServer();
  const ann = { user: "ann", roles: ["a", 1] };
  let client: Client;
  let cluster: ClusterClient;

  before(async () => {
    await server.start();
    client = await Client.connect({ port: server.port });
    cluster = await ClusterClient.connect({ seeds: [["127.0.0.1", server.port]] });
  });

  after(async () => {
    await client.close();
    await cluster.close();
    await server.stop();
  });

  afterEach(() => {
    server.seen.length = 0;
  });

  function take(count: number): Seen[] {
    assert.equal(server.seen.length, count);
    return server.seen.splice(0);
  }

  it("is part of every operation of both clients", async () => {
    assert.ok(SHARED.length > 90, `only ${SHARED.length} operations`);
    const cases: Array<[object, object, string[]]> = [
      [client, client.withIdentity(ann), [...SHARED, ...CONNECTION]],
      [cluster, cluster.withIdentity(ann), SHARED],
    ];
    for (const [plain, view, names] of cases) {
      for (const name of names) {
        await invoke(view, name);
        const [request] = take(1);
        assert.deepEqual(request!.opts["identity"], ann, name);

        if (name === "clusterTopology") continue;
        await invoke(plain, name);
        const [same] = take(1);
        assert.ok(!("identity" in same!.opts), name);
        // Otherwise, both are the same.
        delete request!.opts["identity"];
        delete request!.opts["write_id"];
        delete same!.opts["write_id"];
        assert.deepEqual(request, same, name);
      }
    }
  });

  it("is part of raw calls, pipelines, NO_REPLY requests and subscriptions", async () => {
    const view = client.withIdentity(ann);
    await view.call("get", "a", null, null, { params: [1] });
    await view.request({ op: "get", path: "a" });
    await view.pipeline([{ op: "get", path: "a" }, { op: "incr", path: "b", opts: { x: 1 } }]);
    await view.subscribe({ op: "watch", path: "a" });
    await view.sendNoReply("incr", "a", 2, { consistency: "eventual" });
    await view.sendNoReply("incr", "a");
    await view.ping();
    const seen = take(8);
    for (const request of seen) assert.deepEqual(request.opts["identity"], ann, request.op);
    assert.deepEqual(seen[0]!.opts["params"], [1]);
    assert.equal(seen[3]!.opts["x"], 1);
    assert.deepEqual(seen.map((r) => r.noReply), [false, false, false, false, false, true, true, false]);
    assert.equal(seen[5]!.value, 2);
    assert.equal(seen[5]!.opts["consistency"], "eventual");

    const clustered = cluster.withIdentity(ann);
    await clustered.call("get", "a");
    await clustered.request({ op: "set", path: "a", value: 1 });
    await clustered.pipeline([
      { op: "get", path: "a" },
      { op: "set", path: "b", value: 1 },
      { op: "call", path: "c.go" },
    ]);
    for (const request of take(5)) {
      assert.deepEqual(request.opts["identity"], ann, request.op);
      assert.equal("write_id" in request.opts, isWriteOp(request.op), request.op);
    }
  });

  it("belongs to a batch as a whole", async () => {
    for (const view of [client.withIdentity(ann), cluster.withIdentity(ann)]) {
      await view.batch([{ op: "set", path: "a.b", value: 1 }], { guards: [{ path: "a.c" }] });
      const [batch] = take(1);
      assert.deepEqual(batch!.opts["identity"], ann);
      assert.deepEqual(batch!.value, [["set", "a.b", 1]]);
    }
  });

  it("stays when a cluster client repeats a request", async () => {
    const view = cluster.withIdentity("ann");
    for (const failure of ["TRYAGAIN", "hang up"] as const) {
      const actions = [
        () => view.get("a"),
        () => view.set("a", 1),
        () => view.callMethod("a.go"),
        () => view.pipeline([{ op: "set", path: "a", value: 1 }]),
      ];
      for (const [i, action] of actions.entries()) {
        server.failures.push(failure);
        await action();
        const [first, second] = take(2);
        assert.equal(first!.opts["identity"], "ann");
        assert.deepEqual(second, first);
        assert.equal("write_id" in first!.opts, i > 0);
      }
    }
  });

  it("can't be replaced by an option, nor by changing what was passed", async () => {
    const identity = { user: "ann" };
    const view = client.withIdentity(identity);
    const clustered = cluster.withIdentity(identity);
    identity.user = "root";
    for (const other of ["bob", null, undefined]) {
      const opts = { identity: other } as TremulaMap;
      await view.call("get", "a", null, opts);
      await view.request({ op: "get", path: "a", opts });
      await view.pipeline([{ op: "get", path: "a", opts }]);
      await view.subscribe({ op: "watch", path: "a", opts });
      await view.sendNoReply("get", "a", null, opts);
      await view.ping();
      await clustered.call("get", "a", null, opts);
      await clustered.request({ op: "set", path: "a", value: 1, opts });
      await clustered.pipeline([{ op: "get", path: "a", opts }]);
      for (const request of take(9)) assert.deepEqual(request.opts["identity"], { user: "ann" });
      assert.deepEqual(opts, { identity: other });
    }
  });

  it("must not be null or undefined, but can be anything else", async () => {
    for (const nobody of [null, undefined]) {
      assert.throws(() => client.withIdentity(nobody as never), TypeError);
      assert.throws(() => cluster.withIdentity(nobody as never), TypeError);
    }
    for (const identity of ["", 0, false, 1.5, new Uint8Array([1]), new Date(0), [], {}, new Set(["a"])]) {
      await client.withIdentity(identity).get("a");
      assert.deepEqual(encodeCbor(take(1)[0]!.opts["identity"]!), encodeCbor(identity));
    }
  });

  it("keeps views apart, also at the same time", async () => {
    await Promise.all(
      Array.from({ length: 30 }, (_, i) => {
        const who = i % 3 === 0 ? client : client.withIdentity(i % 3);
        return who.get(`k${i}`);
      }),
    );
    for (const request of take(30)) {
      const i = Number((request.path as string).slice(1));
      assert.equal(request.opts["identity"], i % 3 === 0 ? undefined : i % 3);
    }
  });

  it("has nothing on the view that would work without it or end the connection", () => {
    const view: IdentifiedClient = client.withIdentity("ann");
    const own = ["call", "request", "subscribe", "pipeline", "sendNoReply", "unsubscribe"];
    assert.deepEqual(methodsReachableFrom(view), new Set([...SHARED, ...CONNECTION, ...own]));
    const clustered: IdentifiedClusterClient = cluster.withIdentity("ann");
    assert.deepEqual(methodsReachableFrom(clustered), new Set([...SHARED, "call", "request", "pipeline"]));
    for (const object of [view, clustered]) assert.deepEqual(Object.keys(object), []);
  });

  it("sends only what is given for plugins, calls and gate checks", async () => {
    await client.pluginAttach("a.*", "x");
    await client.pluginAttach("a.*", "x", {
      component: "c",
      settings: "s",
      report: true,
      instructions: 5,
      isolated: false,
      force: true,
    });
    await client.pluginAttach("a.*", "x", { report: false, force: false });
    await client.pluginRollBack("a.*", "x");
    await client.pluginRollBack("a.*", "x", { force: true });
    await client.pluginDetach("a.*", "x");
    const base = { pattern: "a.*", name: "x" };
    assert.deepEqual(
      take(6).map((r) => [r.op, r.path, r.value, r.opts]),
      [
        ["plugin.attach", null, null, base],
        ["plugin.attach", null, null, { ...base, component: "c", settings: "s", mode: "report", instructions: 5, isolated: false, force: true }],
        ["plugin.attach", null, null, { ...base, mode: "enforce" }],
        ["plugin.attach", null, null, { ...base, former: true }],
        ["plugin.attach", null, null, { ...base, former: true, force: true }],
        ["plugin.detach", null, null, base],
      ],
    );

    assert.equal(await client.pluginPut(new Uint8Array([1, 2])), "abc");
    assert.deepEqual(await client.pluginPrune(), ["abc"]);
    await client.gateCheck();
    await client.callMethod("a.b.go");
    await client.callMethod("a.b.go", { n: 1 }, { consistency: "eventual" });
    assert.deepEqual(
      take(5).slice(2).map((r) => [r.op, r.path, r.value, r.opts]),
      [
        ["gate.check", ".", null, { examples: 20 }],
        ["call", "a.b.go", null, {}],
        ["call", "a.b.go", { n: 1 }, { consistency: "eventual" }],
      ],
    );
  });
});

describe("ClusterClient and what must not be repeated", () => {
  const server = new FakeServer();
  let cluster: ClusterClient;

  before(() => server.start());
  after(() => server.stop());
  beforeEach(async () => {
    server.seen.length = 0;
    server.failures.length = 0;
    cluster = await ClusterClient.connect({ seeds: [["127.0.0.1", server.port]] });
  });
  afterEach(() => cluster.close());

  const back = { op: "plugin.attach", opts: { pattern: "a.*", name: "x", former: true } };
  const write = { op: "set", path: "a", value: 1 };
  const ops = () => server.seen.map((request) => request.op);

  it("sends a roll back only once if it may have been carried out", async () => {
    for (const failure of ["TRYAGAIN", "hang up"] as const) {
      const actions = [
        () => cluster.pluginRollBack("a.*", "x"),
        () => cluster.withIdentity("ann").pluginRollBack("a.*", "x", { force: true }),
        () => cluster.call("plugin.attach", null, null, back.opts),
        () => cluster.request(back),
        () => cluster.pipeline([back]),
      ];
      for (const action of actions) {
        server.failures.push(failure);
        await assert.rejects(
          action,
          failure === "TRYAGAIN" ? { code: "TRYAGAIN" } : (err) => err instanceof ConnectionError,
        );
        assert.deepEqual(ops(), ["plugin.attach"]);
        server.seen.length = 0;
      }
      // Attaching one twice does no harm.
      server.failures.push(failure);
      await cluster.pluginAttach("a.*", "x");
      assert.equal(server.seen.length, 2);
      server.seen.length = 0;
    }
  });

  it("repeats it if there was no connection", async () => {
    const { peers } = cluster as unknown as { peers: { get: (node: unknown) => Promise<Client> } };
    const get = peers.get.bind(peers);
    for (const action of [() => cluster.request(back), () => cluster.pipeline([back, write])]) {
      let attempts = 0;
      peers.get = (node) =>
        ++attempts === 1 ? Promise.reject(new ConnectionError("refused")) : get(node);
      await action();
      assert.equal(ops().filter((op) => op === "plugin.attach").length, 1);
      assert.ok(attempts > 1);
      server.seen.length = 0;
    }
  });

  it("judges each request of a pipeline by its own error", async () => {
    // The roll back was answered, and the other one wasn't.
    for (const failure of ["TRYAGAIN", "hang up"] as const) {
      server.failures.push("ok", failure);
      assert.deepEqual(await cluster.pipeline([back, write]), [{}, {}]);
      assert.deepEqual(ops(), ["plugin.attach", "set", "set"]);
      server.seen.length = 0;

      server.failures.push(failure);
      await assert.rejects(() => cluster.pipeline([back, write]));
      assert.equal(ops().filter((op) => op === "plugin.attach").length, 1);
      server.seen.length = 0;
    }
    // Lost along with an earlier one: it may have been sent.
    server.failures.push("hang up");
    await assert.rejects(() => cluster.pipeline([write, back]), ConnectionError);
    assert.deepEqual(ops(), ["set", "set"]);
  });

  it("repeats nothing in a pipeline that changes plugins", async () => {
    const attach = { op: "plugin.attach", opts: { pattern: "a.*", name: "x" } };
    // Attaching again would undo the roll back.
    server.failures.push("TRYAGAIN", "ok", "TRYAGAIN");
    await assert.rejects(() => cluster.pipeline([attach, back, write]), { code: "TRYAGAIN" });
    assert.deepEqual(ops(), ["plugin.attach", "plugin.attach", "set", "set"]);

    for (const op of ["plugin.attach", "plugin.detach", "plugin.prune"]) {
      const change = { op, opts: attach.opts };
      server.seen.length = 0;
      server.failures.push("ok", "TRYAGAIN", "TRYAGAIN");
      assert.equal((await cluster.pipeline([change, write])).length, 2);
      assert.deepEqual(ops(), [op, "set", "set", "set"]);

      // The answer to the first one is lost.
      server.seen.length = 0;
      server.failures.push("ignore", "hang up");
      await assert.rejects(() => cluster.pipeline([change, write]), ConnectionError);
      assert.deepEqual(ops(), [op, "set", "set"]);
    }
  });

  it("sends everything for plugins in a pipeline to one node, in its order", async () => {
    const nodes = [server, new FakeServer(), new FakeServer()];
    await Promise.all(nodes.slice(1).map((node) => node.start()));
    for (const node of nodes) node.nodes = nodes;
    try {
      await cluster.refresh();
      const names = ["put", "attach", "list", "attach", "detach", "prune"].map((n) => `plugin.${n}`);
      for (let i = 0; i < 10; i++) {
        await cluster.pipeline(names.flatMap((op) => [{ op }, { op: "get", path: `k${i}` }]));
        const seen = nodes.map((node) =>
          node.seen.splice(0).flatMap(({ op }) => (op.startsWith("plugin.") ? [op] : [])),
        );
        assert.deepEqual(
          seen.filter((ops) => ops.length > 0),
          [names],
        );
      }
    } finally {
      await cluster.close();
      server.nodes = [server];
      await Promise.all(nodes.slice(1).map((node) => node.stop()));
    }
  });

  it("sends the rest of a long pipeline after a plugin change that has failed", async () => {
    const pings = Array.from({ length: 16_383 }, () => ({ op: "ping" }));
    server.failures.push("TRYAGAIN");
    await assert.rejects(() => cluster.pipeline([{ op: "plugin.prune" }, ...pings, write]), {
      code: "TRYAGAIN",
    });
    assert.equal(ops().filter((op) => op === "plugin.prune").length, 1);
    assert.equal(ops().filter((op) => op === "set").length, 1);
  });

  it("doesn't claim that nothing was sent after an attempt that was", async () => {
    const lost = (err: unknown) =>
      err instanceof ConnectionError && err.cause instanceof NotSentError;
    for (const action of [
      () => cluster.get("a"),
      () => cluster.set("a", 1),
      () => cluster.pipeline([write]),
    ]) {
      for (const sent of [true, false]) {
        await cluster.close();
        cluster = await ClusterClient.connect({ seeds: [["127.0.0.1", server.port]] });
        const { peers } = cluster as unknown as {
          peers: { get: (node: unknown) => Promise<Client> };
        };
        const get = peers.get.bind(peers);
        let attempts = 0;
        peers.get = (node) => {
          if (sent && ++attempts === 1) return get(node);
          void cluster.close();
          return Promise.reject(new NotSentError("dropped"));
        };
        if (sent) server.failures.push("TRYAGAIN");
        await assert.rejects(action, sent ? lost : NotSentError);
        assert.equal(server.seen.length, sent ? 1 : 0);
        server.seen.length = 0;
      }
    }
  });

  it("rejects once if the connection ends before everything is written", async () => {
    const unhandled: unknown[] = [];
    const record = (err: unknown) => unhandled.push(err);
    process.on("unhandledRejection", record);
    const deaf = net.createServer((socket) => {
      socket.pause();
      socket.on("error", () => {});
    });
    await new Promise<void>((resolve) => deaf.listen(0, "127.0.0.1", resolve));
    const { port } = deaf.address() as net.AddressInfo;
    try {
      const large = { op: "set", path: "a", value: Buffer.alloc(30_000_000) };
      for (const send of [
        (client: Client) => client.request(large),
        (client: Client) => client.request(large, { timeoutMs: 20 }),
        (client: Client) => client.subscribe(large),
        (client: Client) => client.pipeline([large]),
      ]) {
        const client = await Client.connect({ host: "127.0.0.1", port });
        const sending = assert.rejects(() => send(client), ConnectionError);
        await new Promise((resolve) => setTimeout(resolve, 50));
        await client.close();
        await sending;
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
      assert.deepEqual(unhandled, []);
    } finally {
      process.off("unhandledRejection", record);
      deaf.close();
    }
  });

  it("frees the id of a lagging subscription once unsubscribe is answered", async () => {
    for (const end of [false, true]) {
      let socket!: net.Socket;
      const seen: Array<{ id: number; op: TremulaValue }> = [];
      const manual = net.createServer((s) => {
        socket = s;
        s.on("error", () => {});
        const decoder = new FrameDecoder();
        s.on("data", (chunk) => {
          for (const { id, payload } of decoder.push(chunk)) {
            const [op] = decodeCbor(payload) as TremulaValue[];
            seen.push({ id, op: op! });
            if (op !== "unsubscribe") {
              s.write(encodeFrame(FrameType.Response, id, encodeCbor({})));
            }
          }
        });
      });
      await new Promise<void>((resolve) => manual.listen(0, "127.0.0.1", resolve));
      const { port } = manual.address() as net.AddressInfo;
      const client = await Client.connect({ host: "127.0.0.1", port });
      try {
        const sub = await client.subscribe({ op: "watch", path: "a" }, 1);
        const event = encodeCbor({ event: "change" });
        for (let i = 0; i < 3; i++) socket.write(encodeFrame(FrameType.Push, sub.id, event));
        while (seen.length < 2) await new Promise((resolve) => setTimeout(resolve, 2));
        const { id, op } = seen[1]!;
        assert.equal(op, "unsubscribe");
        assert.ok(sub.lagged);
        // The server has ended it at the same time.
        if (end) {
          socket.write(encodeFrame(FrameType.Push, sub.id, event, FrameFlags.EndOfStream));
        }

        const inner = client as unknown as { nextId: number };
        for (const free of [false, true]) {
          if (free) socket.write(encodeFrame(FrameType.Response, id, encodeCbor(!end)));
          // Once this is answered, so is what was sent before.
          await client.get("b");
          inner.nextId = sub.id;
          await client.get("b");
          assert.equal(seen.at(-1)!.id === sub.id, free);
        }
      } finally {
        await client.close();
        manual.close();
      }
    }
  });

  it("ends the connection if it can't tell whether there is a subscription", async () => {
    const broken = net.createServer((socket) => {
      socket.on("error", () => {});
      socket.once("data", () =>
        socket.write(encodeFrame(FrameType.Response, 1, Buffer.from([0xff]))),
      );
    });
    await new Promise<void>((resolve) => broken.listen(0, "127.0.0.1", resolve));
    const { port } = broken.address() as net.AddressInfo;
    const client = await Client.connect({ host: "127.0.0.1", port });
    // Otherwise, its events could be taken for those of another one with the same id.
    await assert.rejects(() => client.subscribe({ op: "watch", path: "a" }));
    assert.ok(client.closed);
    broken.close();
  });

  it("doesn't claim it for a pipeline of which a portion was sent", async () => {
    const client = await Client.connect({ host: "127.0.0.1", port: server.port });
    const inner = client as unknown as {
      pipelineBatch: (batch: unknown[]) => Promise<unknown[]>;
    };
    const send = inner.pipelineBatch.bind(client);
    inner.pipelineBatch = async (batch) => {
      const outcomes = await send(batch);
      client.close();
      return outcomes;
    };
    const pings = Array.from({ length: 16_385 }, () => ({ op: "ping" }));
    await assert.rejects(() => client.pipeline(pings), ConnectionError);
    assert.equal(server.seen.length, 16_384);
    await assert.rejects(() => client.pipeline(pings), NotSentError);
  });

  it("repeats it if an earlier portion of a pipeline has kept it from being sent", async () => {
    const pings = Array.from({ length: 16_384 }, () => ({ op: "ping" }));
    server.failures.push("TRYAGAIN");
    assert.equal((await cluster.pipeline([...pings, back])).length, 16_385);
    assert.equal(ops().filter((op) => op === "plugin.attach").length, 1);
  });

  it("doesn't connect again once it is closed", async () => {
    server.failures.push("ignore", "ignore", "ignore");
    const waiting = [cluster.get("a"), cluster.set("a", 1), cluster.pipeline([write])];
    const settled = Promise.allSettled(waiting);
    while (server.seen.length < 3) await new Promise((resolve) => setTimeout(resolve, 5));
    const { connections } = server;
    await cluster.close();
    for (const result of await settled) assert.equal(result.status, "rejected");
    for (const action of [
      () => cluster.get("a"),
      () => cluster.set("a", 1),
      () => cluster.pipeline([write]),
      () => cluster.withIdentity("ann").get("a"),
      () => cluster.refresh(),
    ]) {
      await assert.rejects(action, NotSentError);
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(server.connections, connections);
    assert.equal(server.seen.length, 3);
  });
});
