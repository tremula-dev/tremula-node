import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { describe, it } from "node:test";
import {
  TremulaError,
  TremulaOperations,
  ValidationError,
  decodeWithSchema,
  decodeWithSchemaAsync,
  defineModel,
  encodeWithSchemaAsync,
  isModelCodec,
  t,
  type InferModel,
  type InferModelInput,
  type ParseSchema,
  type PathArg,
  type StandardSchemaV1,
  type TremulaMap,
  type TremulaValue,
} from "../src/index.js";

// Compile-time type assertion helper
type AssertEqual<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function assertType<T extends true>(_check?: T): void {
  // compile-time only
}

const AddressModel = defineModel({
  city: t.string(),
  postalCode: t.field("postal_code", t.string()),
});

const SessionModel = defineModel({
  userId: t.field("user_id", t.string()),
  views: t.int({ default: 0 }),
  score: t.float({ default: 1.5 }),
  active: t.bool({ default: true }),
  createdAt: t.field("created_at", t.date()),
  roles: t.set(t.string(), { default: () => new Set(["viewer"]) }),
  tags: t.array(t.string(), { default: [] }),
  counts: t.record(t.int(), { default: {} }),
  token: t.optional(t.bytes()),
  nickname: t.field("nick_name", t.optional(t.string())),
  altName: t.optional(t.field("alt_name", t.string())),
  address: t.optional(AddressModel),
  status: t.enum(["open", "closed"] as const, { default: "open" }),
});

type Session = InferModel<typeof SessionModel>;
type SessionInput = InferModelInput<typeof SessionModel>;

// Verify exact inferred output and input types at compile time
assertType<
  AssertEqual<
    Session,
    {
      userId: string;
      views: number;
      score: number;
      active: boolean;
      createdAt: Date;
      roles: Set<string>;
      tags: string[];
      counts: Record<string, number>;
      status: "open" | "closed";
      token?: Uint8Array;
      nickname?: string;
      altName?: string;
      address?: { city: string; postalCode: string };
    }
  >
>();

// Full output must always be assignable to input
const _assignCheck = (s: Session): SessionInput => s;
void _assignCheck;

class MockOps extends TremulaOperations {
  readonly store = new Map<string, TremulaValue>();
  readonly calls: Array<{
    op: string;
    path?: PathArg | null;
    value?: TremulaValue;
    opts?: TremulaMap | null;
  }> = [];

  override async call(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<TremulaValue> {
    this.calls.push({ op, path, value, opts });
    const key = typeof path === "string" ? path : "";
    if (op === "set") {
      this.store.set(key, value ?? null);
      return true;
    }
    if (op === "merge") {
      const existing = this.store.get(key);
      if (
        existing &&
        typeof existing === "object" &&
        !Array.isArray(existing) &&
        !(existing instanceof Date) &&
        !(existing instanceof Set) &&
        !(existing instanceof Uint8Array) &&
        value &&
        typeof value === "object" &&
        !Array.isArray(value)
      ) {
        this.store.set(key, {
          ...(existing as TremulaMap),
          ...(value as TremulaMap),
        });
      } else {
        this.store.set(key, value ?? null);
      }
      return true;
    }
    if (op === "get") {
      return this.store.has(key) ? (this.store.get(key) ?? null) : null;
    }
    return null;
  }
}

describe("Declarative defineModel & field codecs", () => {
  it("round-trips full models with field renaming, nested models, Date, Set, Uint8Array", () => {
    assert.equal(isModelCodec(SessionModel), true);
    assert.equal(isModelCodec(t.string()), false);

    const createdAt = new Date("2026-06-15T12:30:00.000Z");
    const token = new Uint8Array([0xca, 0xfe, 0xba, 0xbe]);
    const input: SessionInput = {
      userId: "u-42",
      views: 7,
      score: 4.25,
      active: false,
      createdAt,
      roles: new Set(["admin", "editor"]),
      tags: ["vip", "beta"],
      counts: { logins: 3, clicks: 12 },
      token,
      nickname: "Ace",
      altName: "A",
      address: { city: "Toronto", postalCode: "M5V 2T6" },
      status: "closed",
    };

    const wire = SessionModel.toValue(input);
    assert.equal(wire["user_id"], "u-42");
    assert.equal(wire["views"], 7);
    assert.equal(wire["score"], 4.25);
    assert.equal(wire["active"], false);
    assert.equal(wire["created_at"], createdAt);
    assert.ok(wire["roles"] instanceof Set);
    assert.deepEqual(Array.from(wire["roles"]), ["admin", "editor"]);
    assert.deepEqual(wire["tags"], ["vip", "beta"]);
    assert.deepEqual(wire["counts"], { logins: 3, clicks: 12 });
    assert.deepEqual(wire["token"], token);
    assert.equal(wire["nick_name"], "Ace");
    assert.equal(wire["alt_name"], "A");
    assert.deepEqual(wire["address"], { city: "Toronto", postal_code: "M5V 2T6" });
    assert.equal(wire["status"], "closed");
    // Ensure camelCase keys were renamed on the wire
    assert.equal("userId" in wire, false);
    assert.equal("createdAt" in wire, false);
    assert.equal("nickname" in wire, false);

    const hydrated = SessionModel.fromValue(wire);
    assert.deepEqual(hydrated, {
      userId: "u-42",
      views: 7,
      score: 4.25,
      active: false,
      createdAt,
      roles: new Set(["admin", "editor"]),
      tags: ["vip", "beta"],
      counts: { logins: 3, clicks: 12 },
      token,
      nickname: "Ace",
      altName: "A",
      address: { city: "Toronto", postalCode: "M5V 2T6" },
      status: "closed",
    });
  });

  it("applies defaults on both toValue and fromValue, and isolates mutable defaults", () => {
    const createdAt = new Date("2026-01-01T00:00:00.000Z");

    const wire = SessionModel.toValue({ userId: "alice", createdAt });
    assert.equal(wire["user_id"], "alice");
    assert.equal(wire["views"], 0);
    assert.equal(wire["score"], 1.5);
    assert.equal(wire["active"], true);
    assert.ok(wire["roles"] instanceof Set);
    assert.deepEqual(Array.from(wire["roles"]), ["viewer"]);
    assert.deepEqual(wire["tags"], []);
    assert.deepEqual(wire["counts"], {});
    assert.equal(wire["status"], "open");
    assert.equal("token" in wire, false);
    assert.equal("nick_name" in wire, false);

    // Hydrate from minimal wire payload (missing defaulted & optional fields)
    const a = SessionModel.fromValue({
      user_id: "alice",
      created_at: "2026-01-01T00:00:00.000Z", // ISO string hydration
    });
    const b = SessionModel.fromValue({
      user_id: "bob",
      created_at: createdAt,
      nick_name: null, // null for optional field omits it
      views: null, // null for defaulted field falls back to default
    });

    assert.equal(a.views, 0);
    assert.equal(a.createdAt.toISOString(), createdAt.toISOString());
    assert.equal(a.nickname, undefined);
    assert.equal("nickname" in a, false);
    assert.equal(b.views, 0);
    assert.equal("nickname" in b, false);

    // Mutating defaults on instance `a` must not leak into `b`
    a.tags.push("mutated");
    a.roles.add("superadmin");
    a.counts["x"] = 99;
    assert.deepEqual(b.tags, []);
    assert.deepEqual(Array.from(b.roles), ["viewer"]);
    assert.deepEqual(b.counts, {});
  });

  it("hydrates Node Buffers to Uint8Array, arrays to Set, safe bigints to int, and supports bigint/nullable/fluent helpers", () => {
    const RichModel = defineModel({
      id: t.bigint(),
      smallInt: t.int(),
      note: t.nullable(t.string()),
      label: t.string().optional("untitled"),
      optFlag: t.bool().optional(),
      raw: t.bytes(),
      tags: t.set(t.string()),
      items: t.array(AddressModel),
      payload: t.any(),
    });

    const hydrated = RichModel.fromValue({
      id: 1234567890123456789n,
      smallInt: 42n,
      note: null,
      raw: Buffer.from([1, 2, 3]),
      tags: ["x", "y", "x"],
      items: [{ city: "NYC", postal_code: "10001" }],
      payload: { nested: [1, true, null] },
    });

    assert.equal(hydrated.id, 1234567890123456789n);
    assert.equal(hydrated.smallInt, 42);
    assert.equal(hydrated.note, null);
    assert.equal(hydrated.label, "untitled");
    assert.equal(hydrated.optFlag, undefined);
    assert.ok(hydrated.raw instanceof Uint8Array);
    assert.deepEqual(hydrated.raw, new Uint8Array([1, 2, 3]));
    assert.ok(hydrated.tags instanceof Set);
    assert.deepEqual(Array.from(hydrated.tags), ["x", "y"]);
    assert.deepEqual(hydrated.items, [{ city: "NYC", postalCode: "10001" }]);
    assert.deepEqual(hydrated.payload, { nested: [1, true, null] });
  });

  it("encodes partial updates via toPartialValue without materializing omitted defaults", () => {
    const partial = SessionModel.toPartialValue({
      userId: "new-user",
      views: 99,
      address: { city: "Montreal" } as Partial<{ city: string; postalCode: string }> as {
        city: string;
        postalCode: string;
      },
    });
    assert.deepEqual(partial, {
      user_id: "new-user",
      views: 99,
      address: { city: "Montreal" },
    });
    assert.equal("active" in partial, false);
    assert.equal("tags" in partial, false);
  });

  it("raises clear ValidationError (subclass of TremulaError) with field paths on invalid data", () => {
    // Missing required field
    assert.throws(
      () => SessionModel.fromValue({ created_at: new Date() }),
      (err: unknown) =>
        err instanceof ValidationError &&
        err instanceof TremulaError &&
        err.path === "userId" &&
        err.message.includes("user_id"),
    );

    // Float passed to t.int()
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          views: 3.14,
        }),
      (err: unknown) =>
        err instanceof ValidationError &&
        err.path === "views" &&
        err.message.includes("integer"),
    );

    // Unsafe bigint passed to t.int()
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          views: 9223372036854775807n,
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "views",
    );

    // Invalid nested model field
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          address: { city: "NYC", postal_code: 10001 },
        }),
      (err: unknown) =>
        err instanceof ValidationError &&
        err.path === "address.postalCode" &&
        err.message.includes("expected string"),
    );

    // Invalid array element
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          tags: ["ok", 123],
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "tags[1]",
    );

    // Invalid record value
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          counts: { good: 1, bad: "nope" },
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "counts.bad",
    );

    // Invalid date string
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: "not-a-date",
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "createdAt",
    );

    // Non-finite float
    assert.throws(
      () =>
        SessionModel.toValue({
          userId: "u1",
          createdAt: new Date(),
          score: Number.NaN,
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "score",
    );

    // Invalid enum value
    assert.throws(
      () =>
        SessionModel.fromValue({
          user_id: "u1",
          created_at: new Date(),
          status: "archived",
        }),
      (err: unknown) => err instanceof ValidationError && err.path === "status",
    );
  });
});

describe("Standard Schema (~standard) & Zod-compatible duck-typed adapters", () => {
  interface User {
    name: string;
    age: number;
  }

  // Duck-typed Zod schema ({ parse(input: unknown): User })
  const ZodUserSchema: ParseSchema<User> = {
    parse(input: unknown): User {
      if (typeof input !== "object" || input === null) {
        throw new Error("Expected object");
      }
      const obj = input as Record<string, unknown>;
      if (typeof obj["name"] !== "string" || typeof obj["age"] !== "number") {
        throw new Error("Invalid User shape");
      }
      return { name: obj["name"], age: obj["age"] };
    },
  };

  // Duck-typed Standard Schema v1 (Valibot / ArkType / Zod 3.24+ style)
  const ValibotUserSchema: StandardSchemaV1<unknown, User> = {
    "~standard": {
      version: 1,
      vendor: "valibot",
      validate(input: unknown) {
        if (typeof input !== "object" || input === null) {
          return { issues: [{ message: "Expected object" }] };
        }
        const obj = input as Record<string, unknown>;
        const issues: Array<{ message: string; path: Array<{ key: string }> }> = [];
        if (typeof obj["name"] !== "string") {
          issues.push({ message: "Expected string", path: [{ key: "name" }] });
        }
        if (typeof obj["age"] !== "number" || obj["age"] < 0) {
          issues.push({ message: "Expected non-negative number", path: [{ key: "age" }] });
        }
        if (issues.length > 0) return { issues };
        return { value: { name: obj["name"] as string, age: obj["age"] as number } };
      },
    },
  };

  // Async Standard Schema v1
  const AsyncUserSchema: StandardSchemaV1<unknown, User> = {
    "~standard": {
      version: 1,
      vendor: "async-validator",
      async validate(input: unknown) {
        return ValibotUserSchema["~standard"].validate(input);
      },
    },
  };

  it("validates and wraps errors cleanly for Zod-like { parse } schemas", async () => {
    const u = decodeWithSchema(ZodUserSchema, { name: "Alice", age: 30 });
    assertType<AssertEqual<typeof u, User>>();
    assert.deepEqual(u, { name: "Alice", age: 30 });

    assert.throws(
      () => decodeWithSchema(ZodUserSchema, { name: "Alice", age: "thirty" }),
      (err: unknown) =>
        err instanceof ValidationError &&
        err instanceof TremulaError &&
        err.message.includes("Invalid User shape") &&
        err.cause instanceof Error,
    );

    const wire = await encodeWithSchemaAsync(ZodUserSchema, { name: "Alice", age: 30 });
    assert.deepEqual(wire, { name: "Alice", age: 30 });
  });

  it("validates sync and async Standard Schema v1 objects and formats issue paths", async () => {
    const u = decodeWithSchema(ValibotUserSchema, { name: "Bob", age: 25 });
    assertType<AssertEqual<typeof u, User>>();
    assert.deepEqual(u, { name: "Bob", age: 25 });

    assert.throws(
      () => decodeWithSchema(ValibotUserSchema, { name: 123, age: -5 }),
      (err: unknown) =>
        err instanceof ValidationError &&
        err instanceof TremulaError &&
        err.path === "name" &&
        err.issues.length === 2 &&
        err.issues[1]?.path === "age",
    );

    // Sync call on async Standard Schema rejects with guidance; async call succeeds
    assert.throws(
      () => decodeWithSchema(AsyncUserSchema, { name: "Carol", age: 40 }),
      ValidationError,
    );
    const asyncUser = await decodeWithSchemaAsync(AsyncUserSchema, { name: "Carol", age: 40 });
    assert.deepEqual(asyncUser, { name: "Carol", age: 40 });
  });

  it("integrates seamlessly with TremulaOperations get<T>, getAs, setAs, mergeAs", async () => {
    const ops = new MockOps();

    // Missing key returns null from getAs
    assert.equal(await ops.getAs("sessions.missing", SessionModel), null);

    // setAs with defaulted fields omitted & SetOptions
    const createdAt = new Date("2026-03-04T05:06:07.000Z");
    assert.equal(
      await ops.setAs("sessions.s1", { userId: "alice", createdAt }, SessionModel, {
        ttlMs: 60_000,
      }),
      true,
    );

    // Verify wire keys and TTL option were forwarded
    const lastSet = ops.calls.at(-1)!;
    assert.equal(lastSet.op, "set");
    assert.deepEqual(lastSet.opts, { ttl_ms: 60_000 });
    assert.equal((lastSet.value as TremulaMap)["user_id"], "alice");

    // getAs with inferred type and explicit generic type
    const inferred = await ops.getAs("sessions.s1", SessionModel);
    assertType<AssertEqual<typeof inferred, Session | null>>();
    assert.ok(inferred !== null);
    assert.equal(inferred.userId, "alice");
    assert.equal(inferred.views, 0);

    const explicit = await ops.getAs<Session>("sessions.s1", SessionModel);
    assert.deepEqual(explicit, inferred);

    // mergeAs partial update with wire field renaming
    assert.equal(
      await ops.mergeAs("sessions.s1", { views: 10, nickname: "Al" }, SessionModel),
      true,
    );
    const lastMerge = ops.calls.at(-1)!;
    assert.equal(lastMerge.op, "merge");
    assert.deepEqual(lastMerge.value, { views: 10, nick_name: "Al" });

    const afterMerge = await ops.getAs("sessions.s1", SessionModel);
    assert.equal(afterMerge?.views, 10);
    assert.equal(afterMerge?.nickname, "Al");

    // Compile-time generic get<T>
    const rawMap = await ops.get<Record<string, unknown>>("sessions.s1");
    assert.equal(rawMap["user_id"], "alice");

    // Zod & Standard Schema through setAs / getAs
    await ops.setAs("users.z1", { name: "Zoe", age: 29 }, ZodUserSchema);
    const zoe = await ops.getAs("users.z1", ZodUserSchema);
    assertType<AssertEqual<typeof zoe, User | null>>();
    assert.deepEqual(zoe, { name: "Zoe", age: 29 });

    await ops.setAs("users.v1", { name: "Val", age: 31 }, AsyncUserSchema);
    const val = await ops.getAs("users.v1", AsyncUserSchema);
    assertType<AssertEqual<typeof val, User | null>>();
    assert.deepEqual(val, { name: "Val", age: 31 });
  });
});
