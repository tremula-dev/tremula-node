import crypto from "node:crypto";
import type tls from "node:tls";
import type { TremulaArray, TremulaMap, TremulaValue, WireRequest } from "./cbor.js";
import { Client, decidingError, maybeSent, type PipelineOutcome } from "./client.js";
import { ClientError, ConnectionError, NotSentError, TremulaError } from "./errors.js";
import { IdentifiedClusterClient, type IdentityValue } from "./identified-client.js";
import { TremulaOperations, type PathArg } from "./operations.js";
import { ShardRouter } from "./router.js";

const READ_YOUR_WRITES_MS = 1500;
const READ_ATTEMPTS = 8;
const PATIENCE_MS = 30;
const WATCH_MS = 10;
const MAX_REFRESH_BACKOFF_MS = 1000;
const AVOID_MS = 1000;
const HEDGE_MS = 25;
const TOPOLOGY_TIMEOUT_MS = 5000;
const DEFAULT_CONNECT_TIMEOUT_MS = 2000;

/**
 * Operations that mutate state and receive idempotent `write_id`s on `ClusterClient`.
 */
export const WRITE_OPS: ReadonlySet<string> = new Set([
  "set",
  "merge",
  "incr",
  "decr",
  "incr_float",
  "toggle",
  "lease.acquire",
  "list.push",
  "set.add",
  "stream.add",
  "stream.group.create",
  "stream.group.read",
  "zset.add",
  "zset.incr",
  "bloom.add",
  "hll.add",
  "hll.merge",
  "ts.add",
  "bit.set",
  "bit.op",
  "call",
  "batch",
  "flush",
  "del",
  "expire",
  "persist",
  "touch",
  "lease.renew",
  "lease.release",
  "list.pop",
  "set.rem",
  "stream.trim",
  "stream.group.ack",
  "zset.rem",
  "zset.pop_min",
  "zset.pop_max",
]);

export function isWriteOp(op: string): boolean {
  return WRITE_OPS.has(op);
}

/**
 * Whether a request goes back to the former version of a plugin. Doing that twice leads back, and there is no
 * `write_id` for it, so it must not be repeated once it may have been sent.
 */
function isRollBack(req: WireRequest): boolean {
  const former = req.opts?.["former"];
  return req.op === "plugin.attach" && former !== undefined && former !== null && former !== false;
}

/**
 * Whether a request changes plugins. In a pipeline, such a request must not be repeated once it may
 * have been sent: after an attach and a roll back, a repeated attach would undo the roll back.
 */
function changesPlugins(req: WireRequest): boolean {
  return req.op === "plugin.attach" || req.op === "plugin.detach" || req.op === "plugin.prune";
}

/**
 * Idempotency identifier `[session, number, oldest]` attached to mutating cluster requests.
 */
export interface WriteId {
  readonly session: string;
  readonly number: number;
  readonly oldest: number;
}

/**
 * Tracks monotonically increasing write numbers and the lowest unanswered number (`oldest`)
 * for a single session (typically one per slot).
 */
export class WriteIds {
  readonly session: string;
  private current = 0;
  // JS Set preserves insertion order, so the first element is always the lowest unanswered number.
  private readonly unanswered = new Set<number>();

  constructor(session: string = crypto.randomBytes(8).toString("hex")) {
    this.session = session;
  }

  take(): WriteId {
    const number = ++this.current;
    this.unanswered.add(number);
    const oldest = this.unanswered.values().next().value!;
    return { session: this.session, number, oldest };
  }

  answered(id: WriteId): void {
    this.unanswered.delete(id.number);
  }

  get pendingCount(): number {
    return this.unanswered.size;
  }
}

export function attachWriteId(req: WireRequest, id: WriteId): WireRequest {
  const opts: TremulaMap = {
    ...(req.opts ?? {}),
    write_id: [id.session, id.number, id.oldest],
  };
  return { ...req, opts };
}

export type SeedAddress = [host: string, port: number] | { host: string; port: number };

export interface ClusterClientOptions {
  seeds: SeedAddress[];
  token?: string;
  tls?: boolean | tls.ConnectionOptions;
  writeTimeoutMs?: number;
  connectTimeoutMs?: number;
}

export interface NodeInfo {
  readonly id: string;
  readonly name: string;
  readonly host: string;
  readonly port: number;
  readonly tlsName: string | null;
  readonly leaving: boolean;
  readonly suspended: boolean;
  readonly version: string;
  readonly formats: [number, number];
}

interface Placement {
  readonly primary: string | null;
  readonly copies: string[];
}

interface TopologySnapshot {
  readonly epoch: number;
  readonly router: ShardRouter;
  readonly nodes: Map<string, NodeInfo>;
  readonly nodeList: NodeInfo[];
  readonly slots: Placement[];
  readonly lastWritten: Float64Array;
}

function nowMs(): number {
  return performance.now();
}

function sleep(ms: number): Promise<void> {
  // Without `unref`, because this can be all that keeps the process alive while no node can be reached.
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function shuffle<T>(arr: readonly T[]): T[] {
  const copy = arr.slice();
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    const tmp = copy[i]!;
    copy[i] = copy[j]!;
    copy[j] = tmp;
  }
  return copy;
}

function pickRandom<T>(arr: readonly T[]): T {
  return arr[Math.floor(Math.random() * arr.length)]!;
}

class PeerPool {
  private readonly peers = new Map<
    string,
    { client: Client | null; connecting: Promise<Client> | null }
  >();
  private readonly token: string | undefined;
  private readonly tlsOpts: boolean | tls.ConnectionOptions | undefined;
  private readonly connectTimeoutMs: number;
  private closed = false;

  constructor(
    token?: string,
    tlsOpts?: boolean | tls.ConnectionOptions,
    connectTimeoutMs = DEFAULT_CONNECT_TIMEOUT_MS,
  ) {
    this.token = token;
    this.tlsOpts = tlsOpts;
    this.connectTimeoutMs = connectTimeoutMs;
  }

  async get(node: NodeInfo): Promise<Client> {
    if (this.closed) throw new NotSentError("ClusterClient is closed");
    let entry = this.peers.get(node.id);
    if (!entry) {
      entry = { client: null, connecting: null };
      this.peers.set(node.id, entry);
    }
    if (entry.client && !entry.client.closed) {
      return entry.client;
    }
    if (entry.connecting) {
      return entry.connecting;
    }
    const connectPromise = Client.connect({
      host: node.host,
      port: node.port,
      tls: this.tlsOpts,
      tlsName: node.tlsName ?? undefined,
      token: this.token,
      connectTimeoutMs: this.connectTimeoutMs,
    })
      .then((client) => {
        if (this.peers.get(node.id) === entry && entry.connecting === connectPromise) {
          entry.client = client;
          entry.connecting = null;
          return client;
        }
        void client.close();
        throw new ConnectionError(`Node ${node.id} connection was dropped`);
      })
      .catch((err) => {
        if (entry!.connecting === connectPromise) {
          entry!.connecting = null;
        }
        throw err;
      });
    entry.connecting = connectPromise;
    return connectPromise;
  }

  drop(id: string): void {
    const entry = this.peers.get(id);
    if (!entry) return;
    this.peers.delete(id);
    entry.connecting = null;
    if (entry.client) {
      const c = entry.client;
      entry.client = null;
      void c.close();
    }
  }

  keepOnly(activeIds: ReadonlySet<string>): void {
    for (const id of Array.from(this.peers.keys())) {
      if (!activeIds.has(id)) {
        this.drop(id);
      }
    }
  }

  /** For good. */
  closeAll(): void {
    this.closed = true;
    this.keepOnly(new Set());
  }
}

/**
 * Topology-aware Tremula cluster client.
 *
 * - Automatically discovers and refreshes `cluster.topology`
 * - Routes writes directly to slot primaries and eventual reads to primaries or in-sync replicas
 * - Enforces 1,500 ms read-your-writes stickiness per slot
 * - Attaches per-slot `write_id`s (`[session, number, oldest]`) and retries idempotently across
 *   `TRYAGAIN` and connection failures after topology failover
 */
export class ClusterClient extends TremulaOperations {
  private readonly seeds: Array<{ host: string; port: number }>;
  private readonly writeTimeoutMs: number | undefined;
  private readonly peers: PeerPool;
  private readonly runId: string;
  private readonly slotWriteIds = new Map<number, WriteIds>();
  private readonly nilWriteIds: WriteIds;
  private readonly failedNodes = new Map<string, number>();
  private readonly outstanding = new Set<{ since: number }>();
  // Errors of requests that had no connection.
  private readonly unsent = new WeakSet<object>();

  private snapshot: TopologySnapshot;
  private refreshing: Promise<void> | null = null;
  private watcherTimer: ReturnType<typeof setInterval> | null = null;
  private watcherIdleTicks = 0;
  private watcherBackoffMs = WATCH_MS;
  private watcherLastRefresh = 0;
  private _closed = false;

  constructor(options: ClusterClientOptions) {
    super();
    if (!options.seeds || options.seeds.length === 0) {
      throw new RangeError("ClusterClient requires at least one seed address");
    }
    this.seeds = options.seeds.map((s) =>
      Array.isArray(s) ? { host: s[0], port: s[1] } : { host: s.host, port: s.port },
    );
    this.writeTimeoutMs = options.writeTimeoutMs;
    this.peers = new PeerPool(
      options.token,
      options.tls,
      options.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS,
    );
    this.runId = crypto.randomBytes(8).toString("hex");
    this.nilWriteIds = new WriteIds(`${this.runId}.all`);
    this.snapshot = {
      epoch: 0,
      router: new ShardRouter(1),
      nodes: new Map(),
      nodeList: [],
      slots: [],
      lastWritten: new Float64Array(0),
    };
  }

  /**
   * Creates a `ClusterClient` and fetches the initial cluster topology from the seed nodes.
   */
  static async connect(options: ClusterClientOptions): Promise<ClusterClient> {
    const client = new ClusterClient(options);
    try {
      await client.refresh();
      return client;
    } catch (err) {
      await client.close();
      throw err;
    }
  }

  /**
   * This client on behalf of somebody who uses the application, such as `{ user: 17 }`. What that means is
   * up to the gates of the server. It uses the same connections.
   *
   * Throws if there is no identity: a request without one is from the application itself, which may do
   * everything that its token allows.
   */
  withIdentity(identity: IdentityValue): IdentifiedClusterClient {
    return new IdentifiedClusterClient(this, identity);
  }

  get closed(): boolean {
    return this._closed;
  }

  get epoch(): number {
    return this.snapshot.epoch;
  }

  get router(): ShardRouter {
    return this.snapshot.router;
  }

  get nodes(): NodeInfo[] {
    return this.snapshot.nodeList.slice();
  }

  async close(): Promise<void> {
    if (this._closed) return;
    this._closed = true;
    this.stopWatcher();
    this.peers.closeAll();
  }

  /**
   * Refreshes cluster topology by querying known nodes and seeds with hedged requests.
   */
  async refresh(): Promise<void> {
    const now = nowMs();
    const good: NodeInfo[] = [];
    const bad: NodeInfo[] = [];
    for (const node of shuffle(this.snapshot.nodeList)) {
      if (this.avoid(node.id, now)) {
        bad.push(node);
      } else {
        good.push(node);
      }
    }
    const candidates: NodeInfo[] = [...good, ...bad];
    for (const seed of this.seeds) {
      candidates.push({
        id: `seed ${seed.host}:${seed.port}`,
        name: `${seed.host}:${seed.port}`,
        host: seed.host,
        port: seed.port,
        tlsName: null,
        leaving: false,
        suspended: false,
        version: "",
        formats: [1, 1],
      });
    }

    let lastError: Error | null = null;
    const inflight = new Set<Promise<void>>();
    let resolvedTopology: TremulaMap | null = null;
    let notifyProgress: (() => void) | null = null;

    const launchNext = () => {
      const node = candidates.shift();
      if (!node) return;
      const p = this.askTopology(node)
        .then((topo) => {
          if (!resolvedTopology) {
            resolvedTopology = topo;
          }
        })
        .catch((err: unknown) => {
          lastError = err instanceof Error ? err : new Error(String(err));
        })
        .finally(() => {
          inflight.delete(p);
          if (notifyProgress) {
            const fn = notifyProgress;
            notifyProgress = null;
            fn();
          }
        });
      inflight.add(p);
    };

    while (resolvedTopology === null && (candidates.length > 0 || inflight.size > 0)) {
      if (candidates.length > 0) {
        launchNext();
      }
      if (resolvedTopology !== null) break;
      const waitMs = candidates.length > 0 ? HEDGE_MS : TOPOLOGY_TIMEOUT_MS;
      let timedOut = false;
      await new Promise<void>((resolve) => {
        const timer = setTimeout(() => {
          timedOut = true;
          if (notifyProgress === onDone) notifyProgress = null;
          resolve();
        }, waitMs);
        timer.unref?.();
        const onDone = () => {
          clearTimeout(timer);
          resolve();
        };
        notifyProgress = onDone;
      });
      // One that has failed doesn't keep the others from answering.
      if (timedOut && candidates.length === 0) break;
    }

    if (resolvedTopology !== null) {
      this.applyTopology(resolvedTopology);
      return;
    }
    throw lastError ?? new TremulaError("Unable to reach any cluster node");
  }

  private async askTopology(node: NodeInfo): Promise<TremulaMap> {
    const client = await this.peers.get(node);
    const res = await client.request(
      { op: "cluster.topology" },
      { timeoutMs: TOPOLOGY_TIMEOUT_MS },
    );
    if (res === null || typeof res !== "object" || Array.isArray(res)) {
      throw new TremulaError("Invalid cluster.topology response");
    }
    return res as TremulaMap;
  }

  private async refreshTogether(): Promise<void> {
    if (this.refreshing) {
      return this.refreshing;
    }
    const p = this.refresh()
      .catch(() => {
        // Subsequent retries will try again.
      })
      .finally(() => {
        if (this.refreshing === p) {
          this.refreshing = null;
        }
      });
    this.refreshing = p;
    return p;
  }

  override async hello(token?: string): Promise<TremulaMap> {
    const opts = token !== undefined ? { token } : undefined;
    return (await this.call("hello", null, undefined, opts)) as TremulaMap;
  }

  async auth(token: string): Promise<TremulaMap> {
    return (await this.call("auth", null, token)) as TremulaMap;
  }

  override call(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<TremulaValue> {
    return this.request({
      op,
      path: path ?? undefined,
      value,
      opts: opts ?? undefined,
    });
  }

  async request(req: WireRequest): Promise<TremulaValue> {
    if (this._closed) {
      throw new NotSentError("ClusterClient is closed");
    }
    if (isWriteOp(req.op)) {
      return this.executeWrite(req);
    }

    let attempts = 0;
    let sent = false;
    for (;;) {
      attempts++;
      try {
        const snap = this.snapshot;
        const slot = this.slotOf(req, snap.router);
        const node = this.target(snap, req, slot, false);
        return await this.sendTo(node, (client) => client.request(req));
      } catch (err) {
        sent ||= !this.isUnsent(err);
        if (
          !this.isTemporary(err) ||
          this._closed ||
          attempts >= READ_ATTEMPTS ||
          (isRollBack(req) && !this.isUnsent(err))
        ) {
          throw sent ? maybeSent(err) : err;
        }
      }
      await this.tryElsewhere(attempts);
    }
  }

  private async executeWrite(req: WireRequest): Promise<TremulaValue> {
    const initialSnap = this.snapshot;
    const initialSlot = this.slotOf(req, initialSnap.router);
    return this.withWriteIds([req], [initialSlot], async ([identified]) => {
      let result: TremulaValue = null;
      await this.repeatUntilDone(async () => {
        const cur = this.snapshot;
        const curSlot =
          cur.router === initialSnap.router ? initialSlot : this.slotOf(req, cur.router);
        const node = this.target(cur, req, curSlot, true);
        result = await this.sendTo(node, (client) => client.request(identified!));
        if (curSlot !== null && curSlot >= 0 && curSlot < cur.lastWritten.length) {
          cur.lastWritten[curSlot] = nowMs();
        }
      });
      return result;
    });
  }

  /**
   * Sends a batch of requests across cluster nodes in parallel while preserving
   * per-slot ordering, returning results in the original order.
   *
   * What changes plugins isn't repeated if it may have been carried out. After an error,
   * `pluginList` tells whether it was.
   */
  async pipeline(requests: WireRequest[]): Promise<TremulaValue[]> {
    if (this._closed) {
      throw new NotSentError("ClusterClient is closed");
    }
    if (requests.length === 0) return [];

    const results: TremulaValue[] = new Array(requests.length).fill(null);
    const initialSnap = this.snapshot;
    const initialSlots = requests.map((r) => this.slotOf(r, initialSnap.router));
    let remaining = requests.map((_, idx) => idx);
    let failure: unknown = null;
    let pluginFailure: Error | null = null;
    let sent = false;

    await this.withWriteIds(requests, initialSlots, async (identified) => {
      await this.repeatUntilDone(async () => {
        const cur = this.snapshot;
        const curSlots =
          cur.router === initialSnap.router
            ? initialSlots
            : requests.map((r) => this.slotOf(r, cur.router));
        const attempt = await this.runPipelineGroups(cur, identified, curSlots, remaining, results);
        sent ||= attempt.sent;
        // Not thrown here, because even TRYAGAIN is final for these, and the others go on.
        pluginFailure ??= attempt.pluginError;
        if (attempt.finalError) throw attempt.finalError;
        remaining = attempt.failedIndices;
        if (attempt.temporaryError) throw attempt.temporaryError;
      }).catch((err: unknown) => {
        failure = err;
      });
    });

    failure = pluginFailure ?? failure;
    if (failure) throw sent ? maybeSent(failure) : failure;
    return results;
  }

  private async runPipelineGroups(
    snap: TopologySnapshot,
    requests: WireRequest[],
    slots: Array<number | null>,
    indices: number[],
    results: TremulaValue[],
  ): Promise<{
    failedIndices: number[];
    temporaryError: Error | null;
    finalError: Error | null;
    pluginError: Error | null;
    sent: boolean;
  }> {
    const groups = this.groupByTarget(snap, requests, slots, indices);
    const failedIndices: number[] = [];
    let temporaryError: Error | null = null;
    let finalError: Error | null = null;
    let pluginError: Error | null = null;
    let sent = false;

    const entries = Array.from(groups.entries());
    const outcomes = await Promise.all(
      entries.map(async ([node, groupIndices]) => {
        const batch = groupIndices.map((idx) => requests[idx]!);
        try {
          const replies = await this.sendTo(node, async (client) => {
            const outcomes = await client._pipelineOutcomes(batch);
            const error = decidingError(outcomes);
            if (this.isConnectionFailure(error)) this.failedNodes.set(node.id, nowMs());
            return outcomes;
          });
          return { groupIndices, replies };
        } catch (err) {
          const error = err instanceof Error ? err : new Error(String(err));
          return { groupIndices, replies: batch.map((): PipelineOutcome => ({ error })) };
        }
      }),
    );

    const now = nowMs();
    for (const { groupIndices, replies } of outcomes) {
      const others: Array<{ index: number; reply: PipelineOutcome | undefined }> = [];
      let refusal: Error | undefined;
      groupIndices.forEach((index, i) => {
        const reply = replies[i];
        const wasSent = reply !== undefined && !this.isUnsent(reply.error);
        if (wasSent) sent = true;
        if (!wasSent || !changesPlugins(requests[index]!)) {
          others.push({ index, reply });
        } else if (reply.error) {
          refusal ??= reply.error;
        } else {
          results[index] = reply.value!;
        }
      });
      if (refusal) pluginError ??= refusal;

      const answered = others.flatMap(({ reply }) => (reply ? [reply] : []));
      // Those without an outcome were kept from being sent by an error of another one.
      const error =
        decidingError(answered) ?? (answered.length < others.length ? refusal : undefined);
      if (error && this.isTemporary(error)) {
        // All of them, to keep the order. What was done already is recognised by its `write_id`.
        for (const { index } of others) failedIndices.push(index);
        temporaryError = error;
        continue;
      }
      if (error) finalError = error;
      for (const { index, reply } of others) {
        if (!reply || reply.error) continue;
        results[index] = reply.value!;
        const slot = slots[index]!;
        if (
          isWriteOp(requests[index]!.op) &&
          slot !== null &&
          slot >= 0 &&
          slot < snap.lastWritten.length
        ) {
          snap.lastWritten[slot] = now;
        }
      }
    }

    failedIndices.sort((a, b) => a - b);
    return { failedIndices, temporaryError, finalError, pluginError, sent };
  }

  private groupByTarget(
    snap: TopologySnapshot,
    requests: WireRequest[],
    slots: Array<number | null>,
    indices: number[],
  ): Map<NodeInfo, number[]> {
    const writtenSlots = new Set<number | null>();
    for (const idx of indices) {
      if (isWriteOp(requests[idx]!.op)) {
        writtenSlots.add(slots[idx]!);
      }
    }

    // Those for plugins have no slot. Their order matters, so all of them go to one node.
    const isForPlugins = (idx: number) => requests[idx]!.op.startsWith("plugin.");
    if (indices.some(isForPlugins)) writtenSlots.add(null);

    const slotTargets = new Map<number | null, NodeInfo>();
    const groups = new Map<NodeInfo, number[]>();

    for (const idx of indices) {
      const req = requests[idx]!;
      const slot = isForPlugins(idx) ? null : slots[idx]!;
      let node: NodeInfo;
      if (writtenSlots.has(slot)) {
        let pinned = slotTargets.get(slot);
        if (!pinned) {
          pinned = this.target(snap, req, slot, true);
          slotTargets.set(slot, pinned);
        }
        node = pinned;
      } else {
        node = this.target(snap, req, slot, false);
      }
      let list = groups.get(node);
      if (!list) {
        list = [];
        groups.set(node, list);
      }
      list.push(idx);
    }

    return groups;
  }

  private async withWriteIds<T>(
    requests: WireRequest[],
    slots: Array<number | null>,
    fn: (identified: WireRequest[]) => Promise<T>,
  ): Promise<T> {
    const taken: Array<{ tracker: WriteIds; id: WriteId }> = [];
    const identified = requests.map((req, i) => {
      if (!isWriteOp(req.op) || (req.opts && req.opts["write_id"] !== undefined)) {
        return req;
      }
      const tracker = this.writeIdsFor(slots[i] ?? null);
      const id = tracker.take();
      taken.push({ tracker, id });
      return attachWriteId(req, id);
    });

    try {
      return await fn(identified);
    } finally {
      for (const { tracker, id } of taken) {
        tracker.answered(id);
      }
    }
  }

  private writeIdsFor(slot: number | null): WriteIds {
    if (slot === null) return this.nilWriteIds;
    let existing = this.slotWriteIds.get(slot);
    if (!existing) {
      existing = new WriteIds(`${this.runId}.${slot}`);
      this.slotWriteIds.set(slot, existing);
    }
    return existing;
  }

  private async repeatUntilDone(fn: () => Promise<void>): Promise<void> {
    const deadline =
      this.writeTimeoutMs !== undefined ? nowMs() + this.writeTimeoutMs : undefined;
    let attempts = 0;
    let sent = false;
    for (;;) {
      attempts++;
      try {
        await fn();
        return;
      } catch (err) {
        sent ||= !this.isUnsent(err);
        if (
          !this.isTemporary(err) ||
          this._closed ||
          (deadline !== undefined && nowMs() > deadline)
        ) {
          throw sent ? maybeSent(err) : err;
        }
      }
      await this.tryElsewhere(attempts);
    }
  }

  private async tryElsewhere(attempts: number): Promise<void> {
    if (attempts > 1) {
      const cap = Math.min(250, 5 << Math.min(attempts, 6));
      const jitter = 1 + Math.floor(Math.random() * cap);
      await sleep(jitter);
    }
    await this.refreshTogether();
  }

  private async sendTo<T>(node: NodeInfo, fn: (client: Client) => Promise<T>): Promise<T> {
    const token = { since: nowMs() };
    this.outstanding.add(token);
    this.ensureWatcher();
    try {
      const client = await this.peers.get(node).catch((err: unknown) => {
        if (this.isConnectionFailure(err)) this.unsent.add(err as object);
        throw err;
      });
      return await fn(client);
    } catch (err) {
      if (this.isConnectionFailure(err)) {
        this.failedNodes.set(node.id, nowMs());
      }
      throw err;
    } finally {
      this.outstanding.delete(token);
    }
  }

  private ensureWatcher(): void {
    if (this.watcherTimer !== null || this._closed) return;
    this.watcherIdleTicks = 0;
    this.watcherBackoffMs = WATCH_MS;
    this.watcherTimer = setInterval(() => {
      if (this._closed) {
        this.stopWatcher();
        return;
      }
      if (this.outstanding.size === 0) {
        this.watcherIdleTicks++;
        this.watcherBackoffMs = WATCH_MS;
        if (this.watcherIdleTicks > 50) {
          this.stopWatcher();
        }
        return;
      }
      this.watcherIdleTicks = 0;
      const now = nowMs();
      let late = false;
      for (const entry of this.outstanding) {
        if (now - entry.since > PATIENCE_MS) {
          late = true;
          break;
        }
      }
      if (late) {
        if (now - this.watcherLastRefresh >= this.watcherBackoffMs) {
          this.watcherLastRefresh = now;
          void this.refreshTogether();
          this.watcherBackoffMs = Math.min(
            this.watcherBackoffMs * 2,
            MAX_REFRESH_BACKOFF_MS,
          );
        }
      } else {
        this.watcherBackoffMs = WATCH_MS;
      }
    }, WATCH_MS);
    this.watcherTimer.unref?.();
  }

  private stopWatcher(): void {
    if (this.watcherTimer !== null) {
      clearInterval(this.watcherTimer);
      this.watcherTimer = null;
    }
  }

  private avoid(nodeId: string, now: number): boolean {
    const failedAt = this.failedNodes.get(nodeId);
    if (failedAt === undefined) return false;
    return now - failedAt < AVOID_MS;
  }

  private isTryAgain(err: unknown): boolean {
    return err instanceof ClientError && err.code === "TRYAGAIN";
  }

  private isConnectionFailure(err: unknown): boolean {
    return err instanceof ConnectionError || err instanceof NotSentError;
  }

  /** Whether a request with this error certainly hasn't reached a node. */
  private isUnsent(err: unknown): boolean {
    return err instanceof NotSentError || this.unsent.has(err as object);
  }

  private isTemporary(err: unknown): boolean {
    return this.isTryAgain(err) || this.isConnectionFailure(err);
  }

  private slotOf(req: WireRequest, router: ShardRouter): number | null {
    if (typeof req.path === "string" && req.op !== "batch") {
      return router.slotFor(req.path);
    }
    if (typeof req.path === "string") {
      const s = router.slotFor(req.path);
      if (s !== null) return s;
    }
    const sources = req.opts?.["sources"];
    if (Array.isArray(sources)) {
      for (const src of sources) {
        if (typeof src === "string") {
          const s = router.slotFor(src);
          if (s !== null) return s;
        }
      }
    }
    if (req.op === "batch") {
      const guards = req.opts?.["guards"];
      if (Array.isArray(guards)) {
        for (const guard of guards) {
          if (guard && typeof guard === "object" && !Array.isArray(guard)) {
            const p = (guard as TremulaMap)["path"];
            if (typeof p === "string") {
              const s = router.slotFor(p);
              if (s !== null) return s;
            }
          }
        }
      }
      if (Array.isArray(req.value)) {
        for (const nested of req.value) {
          if (Array.isArray(nested)) {
            const arr = nested as TremulaArray;
            if (typeof arr[1] === "string") {
              const s = router.slotFor(arr[1]);
              if (s !== null) return s;
            }
            const nestedOpts = arr[3];
            if (nestedOpts && typeof nestedOpts === "object" && !Array.isArray(nestedOpts)) {
              const nestedSources = (nestedOpts as TremulaMap)["sources"];
              if (Array.isArray(nestedSources)) {
                for (const src of nestedSources) {
                  if (typeof src === "string") {
                    const s = router.slotFor(src);
                    if (s !== null) return s;
                  }
                }
              }
            }
          }
        }
      }
    }
    return null;
  }

  private target(
    snap: TopologySnapshot,
    req: WireRequest,
    slot: number | null,
    isWrite: boolean,
  ): NodeInfo {
    let primaryOnly = isWrite || req.opts?.["consistency"] === "primary";
    const now = nowMs();

    if (slot !== null && slot >= 0 && slot < snap.slots.length) {
      const placement = snap.slots[slot]!;
      const lastWritten = snap.lastWritten[slot]!;
      if (now - lastWritten < READ_YOUR_WRITES_MS) {
        primaryOnly = true;
      }
      const targetId = primaryOnly
        ? placement.primary
        : placement.copies.length > 0
          ? pickRandom(placement.copies)
          : null;
      if (targetId !== null) {
        const node = snap.nodes.get(targetId);
        if (node && !this.avoid(node.id, now)) {
          return node;
        }
      }
    }

    if (snap.nodeList.length === 0) {
      throw new ConnectionError("No cluster nodes available");
    }
    const good = snap.nodeList.filter((n) => !this.avoid(n.id, now));
    return good.length > 0 ? pickRandom(good) : pickRandom(snap.nodeList);
  }

  private applyTopology(topology: TremulaMap): void {
    const epoch = Number(topology["epoch"]);
    if (epoch < this.snapshot.epoch) {
      return;
    }

    const slotCount = Number(topology["slot_count"]);
    const defaultDepth = Number(topology["default_depth"]);
    const rawRules = (topology["rules"] ?? {}) as TremulaMap;
    const rules: Record<string, number> = {};
    for (const [prefix, depth] of Object.entries(rawRules)) {
      rules[prefix] = Number(depth);
    }
    const router = new ShardRouter(slotCount, defaultDepth, rules);

    const nodes = new Map<string, NodeInfo>();
    const rawNodes = (topology["nodes"] ?? {}) as TremulaMap;
    for (const [id, rawVal] of Object.entries(rawNodes)) {
      if (!rawVal || typeof rawVal !== "object" || Array.isArray(rawVal)) continue;
      const m = rawVal as TremulaMap;
      const suspended = Boolean(m["suspended"]);
      if (suspended) continue;
      const rawFormats = m["formats"] as TremulaArray | undefined;
      const formats: [number, number] =
        Array.isArray(rawFormats) && rawFormats.length >= 2
          ? [Number(rawFormats[0]), Number(rawFormats[1])]
          : [1, 1];
      nodes.set(id, {
        id,
        name: String(m["name"] ?? id),
        host: String(m["host"]),
        port: Number(m["port"]),
        tlsName: typeof m["tls_name"] === "string" ? m["tls_name"] : null,
        leaving: Boolean(m["leaving"]),
        suspended: false,
        version: String(m["version"] ?? ""),
        formats,
      });
    }

    if (nodes.size === 0) return;

    const rawSlots = (topology["slots"] ?? []) as TremulaArray;
    const slots: Placement[] = rawSlots.map((raw) => {
      const s = raw as TremulaMap;
      const primary = typeof s["primary"] === "string" ? s["primary"] : null;
      const inSync = Array.isArray(s["in_sync"])
        ? (s["in_sync"] as TremulaArray).filter((v): v is string => typeof v === "string")
        : [];
      const copies = [...inSync];
      if (primary !== null) copies.push(primary);
      return {
        primary,
        copies: copies.filter((id) => nodes.has(id)),
      };
    });

    const lastWritten =
      this.snapshot.lastWritten.length === slots.length
        ? this.snapshot.lastWritten
        : new Float64Array(slots.length).fill(-Infinity);

    for (const id of Array.from(this.failedNodes.keys())) {
      if (!nodes.has(id)) {
        this.failedNodes.delete(id);
      }
    }

    this.snapshot = {
      epoch,
      router,
      nodes,
      nodeList: Array.from(nodes.values()),
      slots,
      lastWritten,
    };

    const activeIds = new Set(nodes.keys());
    this.peers.keepOnly(activeIds);
  }
}
