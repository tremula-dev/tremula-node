# @tremula/client

Official Node.js / TypeScript client for [Tremula](https://tremula.dev) — zero runtime dependencies, native multiplexed binary CBOR protocol, live push subscriptions, and topology-aware cluster routing.

## Requirements

- Node.js >= 20

## Installation

```bash
npm install @tremula/client
# or
pnpm add @tremula/client
```

## Quick Start (Standalone)

```ts
import { Client } from "@tremula/client";

const client = await Client.connect({
  host: "127.0.0.1",
  port: 7420,
  // token: "my-acl-token",
  // tls: true,
});

// Tree & JSON-like operations
await client.set("users.alice", { name: "Alice", age: 30 }, { ttlMs: 60_000 });
const name = await client.get("users.alice.name"); // "Alice"

// Pathological filter queries
await client.set("cart", [
  { sku: "apple", qty: 1 },
  { sku: "banana", qty: 3 },
]);
const bulkSkus = await client.get("cart[?(@.qty > 1)].sku"); // ["banana"]

// Coalesced pipelines
const results = await client.pipeline([
  { op: "incr", path: "counters.views" },
  { op: "incr", path: "counters.views", value: 4 },
  { op: "get", path: "counters.views" },
]); // [1, 5, 5]

// Prepared path handles ("PH")
const handle = await client.preparePath("users.alice.age");
await client.set(handle, 31);

// Live push subscriptions (AsyncIterable)
const sub = await client.watch("users");
for await (const event of sub) {
  console.log(event);
  break;
}
await sub.unsubscribe();

await client.close();
```

## Quick Start (Cluster)

`ClusterClient` discovers and caches `cluster.topology`, routes writes directly to slot primaries via 64-bit FNV-1a, enforces 1,500 ms read-your-writes stickiness per slot, and attaches per-slot idempotent `write_id`s to safely retry across failover.

```ts
import { ClusterClient } from "@tremula/client";

const cluster = await ClusterClient.connect({
  seeds: [
    ["127.0.0.1", 7421],
    ["127.0.0.1", 7422],
    ["127.0.0.1", 7423],
  ],
  writeTimeoutMs: 15_000,
});

await cluster.set("sessions.s1.user", "alice", { consistency: "durable" });
const user = await cluster.get("sessions.s1.user"); // "alice"

const batch = await cluster.pipeline([
  { op: "incr", path: "sessions.s1.hits" },
  { op: "incr", path: "sessions.s2.hits" },
]);

await cluster.close();
```

## Features

- **Zero runtime dependencies** — uses only Node.js built-ins (`node:net`, `node:tls`, `node:crypto`, `node:buffer`)
- **Self-contained restricted RFC 8949 CBOR codec** — supports `null`, `boolean`, `number`/`bigint` int64 & float64, `string`, `Uint8Array`/`Buffer`, arrays, maps, `Set` (Tag 258), and `Date` (Tag 0 RFC 3339 & Tag 1 epoch)
- **Full multiplexed wire framing** — concurrent requests, out-of-order replies, `NO_REPLY`, coalesced pipelines, and live push subscriptions (`watch`, `streamFollow`, `liveQuery`)
- **Complete Tremula command surface** — tree, atomic guarded batches, leases, lists, sets, sorted sets, streams & consumer groups, bloom filters, HyperLogLogs, time series, bitmaps, secondary indexes, sharding & cluster admin
- **Topology-aware `ClusterClient`** — FNV-1a slot routing, 1,500 ms read-your-writes stickiness, per-slot `write_id` idempotent retries, and multi-slot pipelines

## Development

```bash
pnpm install
pnpm run typecheck
pnpm run build
pnpm test
```

Set `TREMULA_BIN=/path/to/tremula` to run the live standalone and 3-node cluster integration tests (skipped automatically if the binary is not found).

## License

MIT © Stephen Belanger
