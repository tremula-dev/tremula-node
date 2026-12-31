import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import net from "node:net";
import { describe, it } from "node:test";
import { promisify } from "node:util";
import {
  ClusterClient,
  FrameDecoder,
  FrameType,
  encodeCbor,
  encodeFrame,
  type TremulaMap,
} from "../src/index.js";

function topology(port: number): TremulaMap {
  return {
    epoch: 1,
    slot_count: 1,
    default_depth: 1,
    rules: {},
    nodes: { n1: { name: "n1", host: "127.0.0.1", port } },
    slots: [{ primary: "n1", in_sync: [] }],
  };
}

/** Answers each request with the topology after some time. */
async function withNode(delayMs: number, work: (port: number) => Promise<void>): Promise<void> {
  const sockets = new Set<net.Socket>();
  let port = 0;
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    const decoder = new FrameDecoder();
    socket.on("data", (chunk) => {
      for (const { id } of decoder.push(chunk)) {
        const reply = encodeFrame(FrameType.Response, id, encodeCbor(topology(port)));
        setTimeout(() => socket.write(reply), delayMs);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  port = (server.address() as net.AddressInfo).port;
  try {
    await work(port);
  } finally {
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

/** Accepts connections, and closes them after some time without an answer. */
async function withBrokenNode(delayMs: number, work: (port: number) => Promise<void>): Promise<void> {
  const server = net.createServer((socket) => {
    socket.on("error", () => {});
    setTimeout(() => socket.destroy(), delayMs);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  try {
    await work((server.address() as net.AddressInfo).port);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

describe("ClusterClient when nodes fail", () => {
  it("still waits for a slow node after another one has failed", async () => {
    await withNode(150, (good) =>
      withBrokenNode(60, async (broken) => {
        const cluster = await ClusterClient.connect({
          seeds: [
            ["127.0.0.1", broken],
            ["127.0.0.1", good],
          ],
        });
        assert.equal(cluster.epoch, 1);
        await cluster.close();
      }),
    );
  });

  it("keeps the process alive until a request is decided", async () => {
    await withNode(0, async (port) => {
      const library = new URL("../src/index.js", import.meta.url).href;
      const script = `
        import { ClusterClient, ConnectionError } from ${JSON.stringify(library)};
        const cluster = await ClusterClient.connect({ seeds: [["127.0.0.1", ${port}]], writeTimeoutMs: 300 });
        // From now on, nothing can be reached.
        cluster.peers.closeAll();
        cluster.peers.get = async () => { throw new ConnectionError("gone"); };
        await cluster.set("a", 1).catch((err) => console.log(err.message));
        await cluster.close();
      `;
      const { stdout } = await promisify(execFile)(process.execPath, [
        "--input-type=module",
        "--eval",
        script,
      ]);
      assert.equal(stdout, "gone\n");
    });
  });
});
