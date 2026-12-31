import {
  requestToArray,
  type TremulaArray,
  type TremulaMap,
  type TremulaSet,
  type TremulaValue,
  type WireRequest,
} from "./cbor.js";
import {
  decodeWithSchemaAsync,
  encodeWithSchemaAsync,
  isModelCodec,
  type Codec,
  type DecodeSchema,
  type ModelCodec,
  type ParseSchema,
  type SchemaLike,
  type StandardSchemaV1,
} from "./mapper.js";

export type PathArg = string | Uint8Array;
export type ReadConsistency = "eventual" | "primary";
export type WriteConsistency = "eventual" | "replicated" | "durable";

export interface ReadOptions {
  consistency?: ReadConsistency;
  params?: TremulaValue[];
}

export interface WriteOptions {
  consistency?: WriteConsistency;
  params?: TremulaValue[];
}

export interface SetOptions extends WriteOptions {
  ttlMs?: number;
  ttlS?: number;
  idleTtlMs?: number;
  expiresAt?: Date;
  nx?: boolean;
  xx?: boolean;
  keepTtl?: boolean;
  ifVersion?: number | bigint;
}

export interface MergeOptions extends WriteOptions {
  ttlMs?: number;
  ttlS?: number;
  expiresAt?: Date;
}

export interface ExpireOptions extends WriteOptions {
  ttlMs?: number;
  ttlS?: number;
  idleTtlMs?: number;
  expiresAt?: Date;
}

export interface BatchGuard {
  path: string;
  op?: "exists" | "not_exists" | "version" | "==" | "!=" | "<" | "<=" | ">" | ">=";
  value?: TremulaValue;
}

export interface BatchOptions {
  guards?: BatchGuard[];
  path?: string;
  consistency?: WriteConsistency;
}

export interface ListMutationOptions extends WriteOptions {
  left?: boolean;
}

export interface ZSetRankOptions extends ReadOptions {
  reverse?: boolean;
}

export interface ZSetRangeOptions extends ReadOptions {
  start?: number;
  stop?: number;
  reverse?: boolean;
}

export interface ZSetRangeByScoreOptions extends ReadOptions {
  min?: number;
  max?: number;
  limit?: number;
  reverse?: boolean;
}

export interface StreamAddOptions extends WriteOptions {
  id?: string;
  maxLen?: number;
  maxAgeMs?: number;
}

export interface StreamRangeOptions extends ReadOptions {
  start?: string;
  end?: string;
  count?: number;
}

export interface StreamTrimOptions extends WriteOptions {
  maxLen?: number;
  maxAgeMs?: number;
}

export interface StreamGroupCreateOptions extends WriteOptions {
  start?: string;
  mkstream?: boolean;
}

export interface StreamGroupReadOptions extends WriteOptions {
  count?: number;
}

export interface StreamGroupPendingOptions extends ReadOptions {
  consumer?: string;
}

export interface BloomAddOptions extends WriteOptions {
  capacity?: number;
  errorRate?: number;
}

export interface TsAddOptions extends WriteOptions {
  timestampMs?: number;
  maxLen?: number;
  maxAgeMs?: number;
}

export interface TsRangeOptions extends ReadOptions {
  fromMs?: number;
  toMs?: number;
}

export interface TsAggregateOptions extends ReadOptions {
  agg?: "avg" | "sum" | "min" | "max" | "count" | "first" | "last" | string;
  fromMs?: number;
  toMs?: number;
}

export interface BitCountOptions extends ReadOptions {
  start?: number;
  end?: number;
}

export interface IndexQueryOptions extends ReadOptions {
  includeValues?: boolean;
}

export interface CallMethodOptions {
  consistency?: WriteConsistency;
}

export interface PluginAttachOptions {
  /** Hash of the component from `pluginPut`. Everything that isn't given stays as it is, also with a new component. */
  component?: string;
  /** Hash of the settings from `pluginPut`. An empty text removes them. */
  settings?: string;
  /** Whether it only counts what it would refuse (`true`), or refuses it (`false`). */
  report?: boolean;
  /** How many instructions a call may take. */
  instructions?: number;
  /** Whether each call gets a memory of its own. */
  isolated?: boolean;
  /** Attach it even if it would refuse what is there already. */
  force?: boolean;
}

export interface PluginRollBackOptions {
  /** Go back even if the former version would refuse what is there already. */
  force?: boolean;
}

function buildCommonOpts(
  opts?: { consistency?: string; params?: TremulaValue[] },
): TremulaMap | undefined {
  if (!opts) return undefined;
  const out: TremulaMap = {};
  let hasAny = false;
  if (opts.consistency !== undefined) {
    out["consistency"] = opts.consistency;
    hasAny = true;
  }
  if (opts.params !== undefined) {
    out["params"] = opts.params;
    hasAny = true;
  }
  return hasAny ? out : undefined;
}

function finalizeOpts(out: TremulaMap): TremulaMap | undefined {
  return Object.keys(out).length > 0 ? out : undefined;
}

/**
 * Shared high-level convenience API implemented by both `Client` and `ClusterClient`.
 */
export abstract class TremulaOperations {
  abstract call(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<TremulaValue>;

  // --- Connection & Admin ---

  ping(msg?: TremulaValue): Promise<TremulaValue> {
    return this.call("ping", null, msg);
  }

  async hello(): Promise<TremulaMap> {
    return (await this.call("hello")) as TremulaMap;
  }

  async info(): Promise<TremulaMap> {
    return (await this.call("info")) as TremulaMap;
  }

  async metrics(): Promise<TremulaMap> {
    return (await this.call("metrics")) as TremulaMap;
  }

  async dbsize(): Promise<number> {
    return Number(await this.call("dbsize"));
  }

  async flush(opts?: Pick<WriteOptions, "consistency">): Promise<boolean> {
    return (await this.call("flush", null, undefined, buildCommonOpts(opts))) as boolean;
  }

  async save(all = false): Promise<number> {
    return Number(await this.call("save", null, undefined, all ? { all: true } : undefined));
  }

  async memoryUsage(path: string): Promise<number | null> {
    const res = await this.call("memory.usage", path);
    return res === null ? null : Number(res);
  }

  async memoryStats(): Promise<TremulaMap> {
    return (await this.call("memory.stats")) as TremulaMap;
  }

  async memoryTop(limit = 10): Promise<TremulaValue[]> {
    return (await this.call("memory.top", null, undefined, { limit })) as TremulaValue[];
  }

  async shardSetDepth(prefix: string, depth: number): Promise<boolean> {
    return (await this.call("shard.set_depth", prefix, depth)) as boolean;
  }

  async shardDelDepth(prefix: string): Promise<boolean> {
    return (await this.call("shard.del_depth", prefix)) as boolean;
  }

  async shardRules(): Promise<Record<string, number>> {
    const raw = (await this.call("shard.rules")) as TremulaMap;
    const result: Record<string, number> = {};
    for (const [k, v] of Object.entries(raw)) {
      result[k] = Number(v);
    }
    return result;
  }

  async shardRoute(path: string): Promise<TremulaMap> {
    return (await this.call("shard.route", path)) as TremulaMap;
  }

  async shardStats(): Promise<TremulaMap[]> {
    return (await this.call("shard.stats")) as TremulaMap[];
  }

  async clusterTopology(): Promise<TremulaMap> {
    return (await this.call("cluster.topology")) as TremulaMap;
  }

  async clusterDrain(node?: string): Promise<TremulaMap> {
    return (await this.call("cluster.drain", null, node)) as TremulaMap;
  }

  async clusterUpgrade(): Promise<TremulaMap> {
    return (await this.call("cluster.upgrade")) as TremulaMap;
  }

  // --- Tree ---

  get<T = TremulaValue>(path: PathArg, opts?: ReadOptions): Promise<T> {
    return this.call("get", path, undefined, buildCommonOpts(opts)) as Promise<T>;
  }

  /**
   * Fetches the value at `path` and hydrates/validates it using a `defineModel` codec,
   * `FieldCodec`, Standard Schema (`~standard`), or Zod-compatible `{ parse }` schema.
   * Returns `null` if the path does not exist.
   */
  async getAs<T>(
    path: PathArg,
    schema: DecodeSchema<T>,
    opts?: ReadOptions,
  ): Promise<T | null> {
    const raw = await this.call("get", path, undefined, buildCommonOpts(opts));
    if (raw === null) return null;
    return decodeWithSchemaAsync(schema, raw);
  }

  async getMeta(path: PathArg, opts?: ReadOptions): Promise<TremulaMap | null> {
    return (await this.call("get_meta", path, undefined, buildCommonOpts(opts))) as TremulaMap | null;
  }

  async set(path: PathArg, value: TremulaValue, opts?: SetOptions): Promise<boolean> {
    const wireOpts: TremulaMap = {};
    if (opts) {
      if (opts.consistency !== undefined) wireOpts["consistency"] = opts.consistency;
      if (opts.params !== undefined) wireOpts["params"] = opts.params;
      if (opts.ttlMs !== undefined) wireOpts["ttl_ms"] = opts.ttlMs;
      if (opts.ttlS !== undefined) wireOpts["ttl_ms"] = opts.ttlS * 1000;
      if (opts.idleTtlMs !== undefined) wireOpts["idle_ttl_ms"] = opts.idleTtlMs;
      if (opts.expiresAt !== undefined) wireOpts["expires_at"] = opts.expiresAt;
      if (opts.nx) wireOpts["nx"] = true;
      if (opts.xx) wireOpts["xx"] = true;
      if (opts.keepTtl) wireOpts["keep_ttl"] = true;
      if (opts.ifVersion !== undefined) wireOpts["if_version"] = opts.ifVersion;
    }
    return (await this.call("set", path, value, finalizeOpts(wireOpts))) as boolean;
  }

  /**
   * Validates and encodes `value` via `codec` (or Standard Schema / `{ parse }` schema)
   * and writes it to `path`.
   */
  setAs<T, TInput = T>(
    path: PathArg,
    value: TInput,
    codec: Codec<T, TInput>,
    opts?: SetOptions,
  ): Promise<boolean>;
  setAs<T>(
    path: PathArg,
    value: T,
    schema: StandardSchemaV1<unknown, T> | ParseSchema<T>,
    opts?: SetOptions,
  ): Promise<boolean>;
  async setAs<T, TInput = T>(
    path: PathArg,
    value: TInput | T,
    codec: SchemaLike<T, TInput>,
    opts?: SetOptions,
  ): Promise<boolean> {
    const wireValue = await encodeWithSchemaAsync(codec, value as TInput);
    return this.set(path, wireValue, opts);
  }

  async merge(path: PathArg, value: TremulaValue, opts?: MergeOptions): Promise<boolean> {
    const wireOpts: TremulaMap = {};
    if (opts) {
      if (opts.consistency !== undefined) wireOpts["consistency"] = opts.consistency;
      if (opts.params !== undefined) wireOpts["params"] = opts.params;
      if (opts.ttlMs !== undefined) wireOpts["ttl_ms"] = opts.ttlMs;
      if (opts.ttlS !== undefined) wireOpts["ttl_ms"] = opts.ttlS * 1000;
      if (opts.expiresAt !== undefined) wireOpts["expires_at"] = opts.expiresAt;
    }
    return (await this.call("merge", path, value, finalizeOpts(wireOpts))) as boolean;
  }

  /**
   * Validates and encodes a full or partial model value via `codec` (applying field renaming
   * on present fields for `ModelCodec`) and merges it into `path`.
   */
  mergeAs<T, TInput = T>(
    path: PathArg,
    value: Partial<TInput>,
    codec: ModelCodec<T, TInput>,
    opts?: MergeOptions,
  ): Promise<boolean>;
  mergeAs<T, TInput = T>(
    path: PathArg,
    value: TInput,
    codec: Codec<T, TInput>,
    opts?: MergeOptions,
  ): Promise<boolean>;
  mergeAs<T>(
    path: PathArg,
    value: T,
    schema: StandardSchemaV1<unknown, T> | ParseSchema<T>,
    opts?: MergeOptions,
  ): Promise<boolean>;
  async mergeAs<T, TInput = T>(
    path: PathArg,
    value: Partial<TInput> | TInput | T,
    codec: ModelCodec<T, TInput> | SchemaLike<T, TInput>,
    opts?: MergeOptions,
  ): Promise<boolean> {
    const wireValue = isModelCodec(codec)
      ? codec.toPartialValue(value as Partial<TInput>)
      : await encodeWithSchemaAsync(codec, value as TInput);
    return this.merge(path, wireValue, opts);
  }

  async del(path: PathArg, opts?: WriteOptions): Promise<number> {
    return Number(await this.call("del", path, undefined, buildCommonOpts(opts)));
  }

  async exists(path: PathArg, opts?: ReadOptions): Promise<boolean> {
    return (await this.call("exists", path, undefined, buildCommonOpts(opts))) as boolean;
  }

  async type(path: PathArg, opts?: ReadOptions): Promise<string> {
    return (await this.call("type", path, undefined, buildCommonOpts(opts))) as string;
  }

  async children(path: PathArg = ".", opts?: ReadOptions): Promise<string[]> {
    return (await this.call("children", path, undefined, buildCommonOpts(opts))) as string[];
  }

  async incr(path: PathArg, delta = 1, opts?: WriteOptions): Promise<number> {
    return Number(
      await this.call("incr", path, delta === 1 ? undefined : delta, buildCommonOpts(opts)),
    );
  }

  async decr(path: PathArg, delta = 1, opts?: WriteOptions): Promise<number> {
    return Number(
      await this.call("decr", path, delta === 1 ? undefined : delta, buildCommonOpts(opts)),
    );
  }

  async incrFloat(path: PathArg, delta: number, opts?: WriteOptions): Promise<number> {
    return Number(await this.call("incr_float", path, delta, buildCommonOpts(opts)));
  }

  async toggle(path: PathArg, opts?: WriteOptions): Promise<boolean> {
    return (await this.call("toggle", path, undefined, buildCommonOpts(opts))) as boolean;
  }

  async expire(path: PathArg, opts: ExpireOptions): Promise<boolean> {
    const wireOpts: TremulaMap = {};
    if (opts.consistency !== undefined) wireOpts["consistency"] = opts.consistency;
    if (opts.params !== undefined) wireOpts["params"] = opts.params;
    if (opts.ttlMs !== undefined) wireOpts["ttl_ms"] = opts.ttlMs;
    if (opts.ttlS !== undefined) wireOpts["ttl_ms"] = opts.ttlS * 1000;
    if (opts.idleTtlMs !== undefined) wireOpts["idle_ttl_ms"] = opts.idleTtlMs;
    if (opts.expiresAt !== undefined) wireOpts["expires_at"] = opts.expiresAt;
    return (await this.call("expire", path, undefined, finalizeOpts(wireOpts))) as boolean;
  }

  async persist(path: PathArg, opts?: WriteOptions): Promise<boolean> {
    return (await this.call("persist", path, undefined, buildCommonOpts(opts))) as boolean;
  }

  async touch(path: PathArg, opts?: WriteOptions): Promise<boolean> {
    return (await this.call("touch", path, undefined, buildCommonOpts(opts))) as boolean;
  }

  async pttl(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("pttl", path, undefined, buildCommonOpts(opts)));
  }

  async ttl(path: PathArg, opts?: ReadOptions): Promise<number> {
    const ms = await this.pttl(path, opts);
    return ms < 0 ? ms : Math.floor((ms + 500) / 1000);
  }

  async batch(ops: Array<WireRequest | TremulaArray>, opts?: BatchOptions): Promise<TremulaMap> {
    const encodedOps: TremulaArray = ops.map((op) =>
      Array.isArray(op) ? op : requestToArray(op),
    );
    const wireOpts: TremulaMap = {};
    if (opts?.consistency !== undefined) wireOpts["consistency"] = opts.consistency;
    if (opts?.guards && opts.guards.length > 0) {
      wireOpts["guards"] = opts.guards.map((g) => {
        const m: TremulaMap = { path: g.path };
        if (g.op !== undefined) m["op"] = g.op;
        if (g.value !== undefined) m["value"] = g.value;
        return m;
      });
    }
    return (await this.call(
      "batch",
      opts?.path ?? null,
      encodedOps,
      finalizeOpts(wireOpts),
    )) as TremulaMap;
  }

  // --- Leases ---

  async leaseAcquire(
    path: PathArg,
    ttlMs: number,
    owner: string,
    opts?: WriteOptions,
  ): Promise<TremulaMap> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), ttl_ms: ttlMs };
    return (await this.call("lease.acquire", path, owner, wireOpts)) as TremulaMap;
  }

  async leaseRenew(
    path: PathArg,
    fence: number | bigint,
    ttlMs: number,
    opts?: WriteOptions,
  ): Promise<TremulaMap> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), ttl_ms: ttlMs };
    return (await this.call("lease.renew", path, fence, wireOpts)) as TremulaMap;
  }

  async leaseRelease(
    path: PathArg,
    fence: number | bigint,
    opts?: WriteOptions,
  ): Promise<boolean> {
    return (await this.call("lease.release", path, fence, buildCommonOpts(opts))) as boolean;
  }

  // --- Lists ---

  async listPush(
    path: PathArg,
    values: TremulaValue[],
    opts?: boolean | ListMutationOptions,
  ): Promise<number> {
    const normalized: ListMutationOptions | undefined =
      typeof opts === "boolean" ? { left: opts } : opts;
    const wireOpts: TremulaMap = { ...(buildCommonOpts(normalized) ?? {}) };
    if (normalized?.left) wireOpts["left"] = true;
    return Number(await this.call("list.push", path, values, finalizeOpts(wireOpts)));
  }

  listPop(path: PathArg, opts?: boolean | ListMutationOptions): Promise<TremulaValue> {
    const normalized: ListMutationOptions | undefined =
      typeof opts === "boolean" ? { left: opts } : opts;
    const wireOpts: TremulaMap = { ...(buildCommonOpts(normalized) ?? {}) };
    if (normalized?.left) wireOpts["left"] = true;
    return this.call("list.pop", path, undefined, finalizeOpts(wireOpts));
  }

  async listRange(
    path: PathArg,
    start = 0,
    stop = -1,
    opts?: ReadOptions,
  ): Promise<TremulaValue[]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), start, stop };
    return (await this.call("list.range", path, undefined, wireOpts)) as TremulaValue[];
  }

  async listLen(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("list.len", path, undefined, buildCommonOpts(opts)));
  }

  // --- Sets ---

  async setAdd(path: PathArg, members: TremulaValue[], opts?: WriteOptions): Promise<number> {
    return Number(await this.call("set.add", path, members, buildCommonOpts(opts)));
  }

  async setRem(path: PathArg, members: TremulaValue[], opts?: WriteOptions): Promise<number> {
    return Number(await this.call("set.rem", path, members, buildCommonOpts(opts)));
  }

  async setMembers(path: PathArg, opts?: ReadOptions): Promise<TremulaSet> {
    const res = await this.call("set.members", path, undefined, buildCommonOpts(opts));
    if (res instanceof Set) return res;
    if (Array.isArray(res)) return new Set(res);
    return new Set();
  }

  async setIsMember(
    path: PathArg,
    member: TremulaValue,
    opts?: ReadOptions,
  ): Promise<boolean> {
    return (await this.call("set.is_member", path, member, buildCommonOpts(opts))) as boolean;
  }

  async setCard(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("set.card", path, undefined, buildCommonOpts(opts)));
  }

  // --- Sorted Sets ---

  zsetAdd(
    path: PathArg,
    entries: Array<[TremulaValue, number]>,
    opts?: WriteOptions,
  ): Promise<number>;
  zsetAdd(
    path: PathArg,
    member: TremulaValue,
    score: number,
    opts?: WriteOptions,
  ): Promise<number>;
  async zsetAdd(
    path: PathArg,
    memberOrEntries: TremulaValue | Array<[TremulaValue, number]>,
    scoreOrOpts?: number | WriteOptions,
    maybeOpts?: WriteOptions,
  ): Promise<number> {
    let pairs: TremulaArray;
    let opts: WriteOptions | undefined;
    if (typeof scoreOrOpts === "number") {
      pairs = [[memberOrEntries as TremulaValue, scoreOrOpts]];
      opts = maybeOpts;
    } else {
      pairs = (memberOrEntries as Array<[TremulaValue, number]>).map(([m, s]) => [m, s]);
      opts = scoreOrOpts;
    }
    return Number(await this.call("zset.add", path, pairs, buildCommonOpts(opts)));
  }

  async zsetRem(path: PathArg, members: TremulaValue[], opts?: WriteOptions): Promise<number> {
    return Number(await this.call("zset.rem", path, members, buildCommonOpts(opts)));
  }

  async zsetScore(
    path: PathArg,
    member: TremulaValue,
    opts?: ReadOptions,
  ): Promise<number | null> {
    const res = await this.call("zset.score", path, member, buildCommonOpts(opts));
    return res === null ? null : Number(res);
  }

  async zsetRank(
    path: PathArg,
    member: TremulaValue,
    opts?: ZSetRankOptions,
  ): Promise<number | null> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.reverse !== undefined) wireOpts["reverse"] = opts.reverse;
    const res = await this.call("zset.rank", path, member, finalizeOpts(wireOpts));
    return res === null ? null : Number(res);
  }

  async zsetRange(path: PathArg, opts?: ZSetRangeOptions): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = {
      ...(buildCommonOpts(opts) ?? {}),
      start: opts?.start ?? 0,
      stop: opts?.stop ?? -1,
      reverse: opts?.reverse ?? false,
    };
    return (await this.call("zset.range", path, undefined, wireOpts)) as TremulaMap[];
  }

  async zsetRangeByScore(
    path: PathArg,
    opts?: ZSetRangeByScoreOptions,
  ): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.min !== undefined) wireOpts["min"] = opts.min;
    if (opts?.max !== undefined) wireOpts["max"] = opts.max;
    if (opts?.limit !== undefined) wireOpts["limit"] = opts.limit;
    if (opts?.reverse !== undefined) wireOpts["reverse"] = opts.reverse;
    return (await this.call(
      "zset.range_by_score",
      path,
      undefined,
      finalizeOpts(wireOpts),
    )) as TremulaMap[];
  }

  async zsetIncr(
    path: PathArg,
    member: TremulaValue,
    delta: number,
    opts?: WriteOptions,
  ): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), delta };
    return Number(await this.call("zset.incr", path, member, wireOpts));
  }

  async zsetCard(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("zset.card", path, undefined, buildCommonOpts(opts)));
  }

  async zsetPopMin(path: PathArg, count?: number, opts?: WriteOptions): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (count !== undefined) wireOpts["count"] = count;
    return (await this.call(
      "zset.pop_min",
      path,
      undefined,
      finalizeOpts(wireOpts),
    )) as TremulaMap[];
  }

  async zsetPopMax(path: PathArg, count?: number, opts?: WriteOptions): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (count !== undefined) wireOpts["count"] = count;
    return (await this.call(
      "zset.pop_max",
      path,
      undefined,
      finalizeOpts(wireOpts),
    )) as TremulaMap[];
  }

  // --- Streams ---

  async streamAdd(
    path: PathArg,
    payload?: TremulaValue,
    opts?: StreamAddOptions,
  ): Promise<string> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.id !== undefined) wireOpts["id"] = opts.id;
    if (opts?.maxLen !== undefined) wireOpts["max_len"] = opts.maxLen;
    if (opts?.maxAgeMs !== undefined) wireOpts["max_age_ms"] = opts.maxAgeMs;
    return (await this.call(
      "stream.add",
      path,
      payload,
      finalizeOpts(wireOpts),
    )) as string;
  }

  async streamRange(path: PathArg, opts?: StreamRangeOptions): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = {
      ...(buildCommonOpts(opts) ?? {}),
      start: opts?.start ?? "-",
      end: opts?.end ?? "+",
    };
    if (opts?.count !== undefined) wireOpts["count"] = opts.count;
    return (await this.call("stream.range", path, undefined, wireOpts)) as TremulaMap[];
  }

  async streamLen(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("stream.len", path, undefined, buildCommonOpts(opts)));
  }

  async streamTrim(path: PathArg, opts: StreamTrimOptions): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts.maxLen !== undefined) wireOpts["max_len"] = opts.maxLen;
    if (opts.maxAgeMs !== undefined) wireOpts["max_age_ms"] = opts.maxAgeMs;
    return Number(await this.call("stream.trim", path, undefined, finalizeOpts(wireOpts)));
  }

  async streamGroupCreate(
    path: PathArg,
    group: string,
    opts?: StreamGroupCreateOptions,
  ): Promise<boolean> {
    const wireOpts: TremulaMap = {
      ...(buildCommonOpts(opts) ?? {}),
      group,
      start: opts?.start ?? "$",
    };
    if (opts?.mkstream === false) wireOpts["mkstream"] = false;
    return (await this.call("stream.group.create", path, undefined, wireOpts)) as boolean;
  }

  async streamGroupRead(
    path: PathArg,
    group: string,
    consumer: string,
    opts?: StreamGroupReadOptions,
  ): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = {
      ...(buildCommonOpts(opts) ?? {}),
      group,
      consumer,
      count: opts?.count ?? 10,
    };
    return (await this.call("stream.group.read", path, undefined, wireOpts)) as TremulaMap[];
  }

  async streamGroupAck(
    path: PathArg,
    group: string,
    ids: string[],
    opts?: WriteOptions,
  ): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), group };
    return Number(await this.call("stream.group.ack", path, ids, wireOpts));
  }

  async streamGroupPending(
    path: PathArg,
    group: string,
    opts?: StreamGroupPendingOptions,
  ): Promise<TremulaMap[]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), group };
    if (opts?.consumer !== undefined) wireOpts["consumer"] = opts.consumer;
    return (await this.call(
      "stream.group.pending",
      path,
      undefined,
      wireOpts,
    )) as TremulaMap[];
  }

  // --- Bloom, HyperLogLog, Time Series, Bitmaps ---

  async bloomAdd(
    path: PathArg,
    items: TremulaValue | TremulaValue[],
    opts?: BloomAddOptions,
  ): Promise<number> {
    const arr = Array.isArray(items) ? items : [items];
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.capacity !== undefined) wireOpts["capacity"] = opts.capacity;
    if (opts?.errorRate !== undefined) wireOpts["error_rate"] = opts.errorRate;
    return Number(await this.call("bloom.add", path, arr, finalizeOpts(wireOpts)));
  }

  async bloomExists(
    path: PathArg,
    item: TremulaValue,
    opts?: ReadOptions,
  ): Promise<boolean> {
    return (await this.call("bloom.exists", path, item, buildCommonOpts(opts))) as boolean;
  }

  async bloomInfo(path: PathArg, opts?: ReadOptions): Promise<TremulaMap | null> {
    return (await this.call(
      "bloom.info",
      path,
      undefined,
      buildCommonOpts(opts),
    )) as TremulaMap | null;
  }

  async hllAdd(path: PathArg, items: TremulaValue[], opts?: WriteOptions): Promise<boolean> {
    return (await this.call("hll.add", path, items, buildCommonOpts(opts))) as boolean;
  }

  async hllCount(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("hll.count", path, undefined, buildCommonOpts(opts)));
  }

  async hllMerge(path: PathArg, sources: string[], opts?: WriteOptions): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), sources };
    return Number(await this.call("hll.merge", path, undefined, wireOpts));
  }

  async tsAdd(
    path: PathArg,
    value: number,
    opts?: TsAddOptions,
  ): Promise<[number, number]> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.timestampMs !== undefined) wireOpts["timestamp_ms"] = opts.timestampMs;
    if (opts?.maxLen !== undefined) wireOpts["max_len"] = opts.maxLen;
    if (opts?.maxAgeMs !== undefined) wireOpts["max_age_ms"] = opts.maxAgeMs;
    const res = (await this.call("ts.add", path, value, finalizeOpts(wireOpts))) as [
      number,
      number,
    ];
    return [Number(res[0]), Number(res[1])];
  }

  async tsRange(path: PathArg, opts?: TsRangeOptions): Promise<Array<[number, number]>> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.fromMs !== undefined) wireOpts["from_ms"] = opts.fromMs;
    if (opts?.toMs !== undefined) wireOpts["to_ms"] = opts.toMs;
    return (await this.call(
      "ts.range",
      path,
      undefined,
      finalizeOpts(wireOpts),
    )) as Array<[number, number]>;
  }

  async tsLatest(path: PathArg, opts?: ReadOptions): Promise<[number, number] | null> {
    return (await this.call(
      "ts.latest",
      path,
      undefined,
      buildCommonOpts(opts),
    )) as [number, number] | null;
  }

  async tsAggregate(
    path: PathArg,
    bucketMs: number,
    opts?: TsAggregateOptions,
  ): Promise<Array<[number, number]>> {
    const wireOpts: TremulaMap = {
      ...(buildCommonOpts(opts) ?? {}),
      bucket_ms: bucketMs,
    };
    if (opts?.agg !== undefined) wireOpts["agg"] = opts.agg;
    if (opts?.fromMs !== undefined) wireOpts["from_ms"] = opts.fromMs;
    if (opts?.toMs !== undefined) wireOpts["to_ms"] = opts.toMs;
    return (await this.call("ts.aggregate", path, undefined, wireOpts)) as Array<
      [number, number]
    >;
  }

  async tsLen(path: PathArg, opts?: ReadOptions): Promise<number> {
    return Number(await this.call("ts.len", path, undefined, buildCommonOpts(opts)));
  }

  async bitGet(path: PathArg, offset: number, opts?: ReadOptions): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), offset };
    return Number(await this.call("bit.get", path, undefined, wireOpts));
  }

  async bitSet(
    path: PathArg,
    offset: number,
    value: 0 | 1,
    opts?: WriteOptions,
  ): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), offset };
    return Number(await this.call("bit.set", path, value, wireOpts));
  }

  async bitCount(path: PathArg, opts?: BitCountOptions): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}) };
    if (opts?.start !== undefined) wireOpts["start"] = opts.start;
    if (opts?.end !== undefined) wireOpts["end"] = opts.end;
    return Number(await this.call("bit.count", path, undefined, finalizeOpts(wireOpts)));
  }

  async bitOp(
    path: PathArg,
    op: "and" | "or" | "xor" | "not",
    sources: string[],
    opts?: WriteOptions,
  ): Promise<number> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), op, sources };
    return Number(await this.call("bit.op", path, undefined, wireOpts));
  }

  // --- Secondary Indexes ---

  async indexCreate(name: string, prefix: string, field: string): Promise<TremulaMap> {
    return (await this.call("index.create", prefix, undefined, { name, field })) as TremulaMap;
  }

  async indexDrop(name: string): Promise<boolean> {
    return (await this.call("index.drop", null, undefined, { name })) as boolean;
  }

  async indexList(): Promise<TremulaMap[]> {
    return (await this.call("index.list")) as TremulaMap[];
  }

  indexQuery(
    name: string,
    value: TremulaValue,
    opts?: IndexQueryOptions,
  ): Promise<TremulaValue> {
    const wireOpts: TremulaMap = { ...(buildCommonOpts(opts) ?? {}), name };
    if (opts?.includeValues) wireOpts["include_values"] = true;
    return this.call("index.query", null, value, wireOpts);
  }
  // --- Objects ---

  /**
   * Has an object do something. `path` ends with the name of the method. Unless `consistency` says something
   * else, this waits in a cluster until the effects are durable.
   *
   * Rejects with a `ClientError` with the code `REFUSED` if the method returned an error. Nothing has changed then.
   */
  callMethod<T = TremulaValue>(
    path: string,
    args?: TremulaMap | null,
    opts?: CallMethodOptions,
  ): Promise<T> {
    return this.call("call", path, args, buildCommonOpts(opts)) as Promise<T>;
  }

  /**
   * Asks the gates whether what is at `path` already would be accepted. Changes nothing.
   */
  async gateCheck(path = ".", examples = 20): Promise<TremulaMap> {
    return (await this.call("gate.check", path, undefined, { examples })) as TremulaMap;
  }

  // --- Plugins ---

  /**
   * Uploads a component or its settings. Resolves to the hash that `pluginAttach` needs.
   */
  async pluginPut(bytes: Uint8Array): Promise<string> {
    return ((await this.call("plugin.put", null, bytes)) as TremulaMap)["digest"] as string;
  }

  /**
   * Attaches a component to the objects at `pattern`, or replaces the one with the same pattern and name.
   *
   * Resolves once all nodes use it, which can take more than 30 seconds. If it validates changes, everything that
   * is there already is checked first. If any of that is refused, this rejects with a `ClientError` with the code
   * `INVALIDDATA` and changes nothing, unless `force` is true.
   */
  async pluginAttach(
    pattern: string,
    name: string,
    opts: PluginAttachOptions = {},
  ): Promise<TremulaMap> {
    const wireOpts: TremulaMap = { pattern, name };
    if (opts.component != null) wireOpts["component"] = opts.component;
    if (opts.settings != null) wireOpts["settings"] = opts.settings;
    if (opts.report != null) wireOpts["mode"] = opts.report ? "report" : "enforce";
    if (opts.instructions != null) wireOpts["instructions"] = opts.instructions;
    if (opts.isolated != null) wireOpts["isolated"] = opts.isolated;
    if (opts.force) wireOpts["force"] = true;
    return (await this.call("plugin.attach", null, undefined, wireOpts)) as TremulaMap;
  }

  /**
   * Goes back to the version of a plugin that was there before. Doing it twice leads back, so a `ClusterClient`
   * doesn't repeat it if it can't know whether it was done. `pluginList` tells after such an error.
   */
  async pluginRollBack(
    pattern: string,
    name: string,
    opts: PluginRollBackOptions = {},
  ): Promise<TremulaMap> {
    const wireOpts: TremulaMap = { pattern, name, former: true };
    if (opts.force) wireOpts["force"] = true;
    return (await this.call("plugin.attach", null, undefined, wireOpts)) as TremulaMap;
  }

  async pluginDetach(pattern: string, name: string): Promise<TremulaMap> {
    return (await this.call("plugin.detach", null, undefined, { pattern, name })) as TremulaMap;
  }

  /**
   * What is attached, and which nodes can use it.
   */
  async pluginList(): Promise<TremulaMap> {
    return (await this.call("plugin.list")) as TremulaMap;
  }

  /**
   * Deletes components and settings that aren't attached, and weren't until the last change. Resolves to their hashes.
   */
  async pluginPrune(): Promise<string[]> {
    return ((await this.call("plugin.prune")) as TremulaMap)["deleted"] as string[];
  }
}
