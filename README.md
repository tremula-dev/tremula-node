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

## Identities, Methods and Plugins

On behalf of somebody who uses the application, for clusters with gates that decide about access:

```ts
const ada = client.withIdentity({ user: 17 });
await ada.get("orders.1"); // rejects with a ClientError with the code DENIED if that isn't for them
```

The identity can be anything that CBOR has, and only the gates know what it means. A request without one is from the application itself, so `withIdentity(null)` throws. The view uses the same connections, and has all operations, pipelines, and subscriptions, but it can't be closed.

Objects can have methods, whose errors have the code `REFUSED`:

```ts
await client.callMethod("sales.shoes.reserve", { quantity: 2 });
```

Attaching such a gate, or another component, to objects on all nodes, while they are in use:

```ts
const order = await client.pluginPut(await readFile("order.wasm"));
await client.pluginAttach("orders.*", "order", { component: order, report: true }); // only counts what it would refuse
await client.gateCheck("orders"); // what it would refuse of what is there already
await client.pluginAttach("orders.*", "order", { report: false }); // rejects if there is anything like that
await client.pluginRollBack("orders.*", "order");
```

`pluginDetach`, `pluginList` and `pluginPrune` do the rest. All of this works the same with `ClusterClient`.

## Object Mapping & Schema Validation

Both `Client` and `ClusterClient` support three zero-dependency ways to map typed TypeScript objects:

### 1. Declarative Models (`defineModel` + `t.*`)

```ts
import { defineModel, t, type InferModel } from "@tremula/client";

const SessionModel = defineModel({
  userId: t.field("user_id", t.string()),
  views: t.int({ default: 0 }),
  active: t.bool({ default: true }),
  createdAt: t.field("created_at", t.date()),
  roles: t.set(t.string()),
  token: t.optional(t.bytes()),
});

type Session = InferModel<typeof SessionModel>;

// Store typed object (defaulted fields optional on input; snake_case on the wire)
await client.setAs(
  "sessions.s1",
  { userId: "alice", createdAt: new Date(), roles: new Set(["admin"]) },
  SessionModel,
  { ttlMs: 60_000 },
);

// Surgical server-side update + partial typed merge
await client.incr("sessions.s1.views");
await client.mergeAs("sessions.s1", { active: false }, SessionModel);

// Hydrate & validate back as `Session | null`
const session: Session | null = await client.getAs("sessions.s1", SessionModel);
```

Supported field helpers: `t.string()`, `t.int()`, `t.bigint()`, `t.float()`, `t.bool()`, `t.bytes()`, `t.date()`, `t.set(item)`, `t.array(item)`, `t.record(item)`, `t.enum([...])`, `t.nullable(item)`, `t.optional(item, defaultValue?)`, `t.default(item, value)`, `t.field("wire_name", codec)`, and nested `defineModel(...)` codecs. Validation failures throw `ValidationError` (a subclass of `TremulaError`).

### 2. Standard Schema (`~standard`) & Zod / Valibot / ArkType

Pass any Standard Schema v1 object (Zod 3.24+, Valibot 1.0+, ArkType 2.0+) or Zod-compatible `{ parse(input) }` schema directly to `getAs`, `setAs`, or `mergeAs`:

```ts
const user = await client.getAs("users.alice", UserSchema);
await client.setAs("users.alice", { name: "Alice", age: 30 }, UserSchema);
```

### 3. Compile-Time Generics

```ts
const views = await client.get<number>("sessions.s1.views");
```

## Features

- **Zero runtime dependencies** — uses only Node.js built-ins (`node:net`, `node:tls`, `node:crypto`, `node:buffer`)
- **Idiomatic TypeScript object mapping** — declarative `defineModel` + `t.*` codecs with full `InferModel<T>` inference, field renaming, defaults, nested models, `Date`/`Set`/`Uint8Array` hydration, plus native Standard Schema (`~standard`) and Zod-compatible `{ parse }` adapter support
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

Set `TREMULA_BIN=/path/to/tremula` to run the live standalone and 3-node cluster integration tests (skipped automatically if the binary is not found). Those of gates and plugins use the components in `test/fixtures`, which are from `spec/objects` of the server.

## License

MIT © Stephen Belanger
