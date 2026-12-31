import { Buffer } from "node:buffer";
import net from "node:net";
import tls from "node:tls";
import {
  decodeCbor,
  decodeError,
  encodeRequest,
  type TremulaMap,
  type TremulaValue,
  type WireRequest,
} from "./cbor.js";
import { ConnectionOperations, type CallOptions } from "./connection-operations.js";
import { ClientError, ConnectionError, NotSentError } from "./errors.js";
import {
  CONNECTION_ID,
  FrameDecoder,
  FrameFlags,
  FrameType,
  encodeFrame,
  type Frame,
} from "./frame.js";
import { IdentifiedClient, type IdentityValue } from "./identified-client.js";
import type { PathArg } from "./operations.js";
import { Subscription, type TremulaEvent } from "./subscription.js";

export type { CallOptions } from "./connection-operations.js";

export const DEFAULT_HOST = "127.0.0.1";
export const DEFAULT_PORT = 7420;

const MAX_REQUEST_ID = 0xffff;
const MAX_PIPELINE_BATCH = 16_384;

export interface ClientOptions {
  host?: string;
  port?: number;
  /** Unix domain socket path. When set, connects over Unix socket instead of TCP/TLS. */
  path?: string;
  /** Enable TLS (`true` or custom `tls.ConnectionOptions`). */
  tls?: boolean | tls.ConnectionOptions;
  /** Override SNI servername for TLS verification when different from `host`. */
  tlsName?: string;
  /** ACL token to authenticate with automatically after connecting. */
  token?: string;
  /** Connection (and TLS handshake / initial auth) timeout in milliseconds. */
  connectTimeoutMs?: number;
}

interface PendingWaiter {
  resolve: (frame: Frame) => void;
  reject: (err: Error) => void;
  timer?: ReturnType<typeof setTimeout>;
}

/** What became of one request of a pipeline: `error` if it failed, or else `value`. */
export interface PipelineOutcome {
  value?: TremulaValue;
  error?: Error;
}

/**
 * The error of a pipeline as a whole: that of the connection, or else the first one.
 *
 * @internal
 */
export function decidingError(outcomes: PipelineOutcome[]): Error | undefined {
  const failed = outcomes.filter((outcome) => outcome.error !== undefined);
  const lost = failed.find(
    ({ error }) => error instanceof ConnectionError || error instanceof NotSentError,
  );
  return (lost ?? failed[0])?.error;
}

/**
 * The error of something of which a part, or an earlier attempt, may have been sent. A
 * `NotSentError` would promise that it had no effect.
 */
export function maybeSent(error: unknown): unknown {
  return error instanceof NotSentError
    ? new ConnectionError(error.message, { cause: error })
    : error;
}

/**
 * Async multiplexed binary CBOR client for Tremula.
 *
 * A single connection can run concurrent requests, coalesced pipelines, and live
 * push subscriptions (`watch`, `streamFollow`, `liveQuery`) simultaneously.
 */
export class Client extends ConnectionOperations {
  private readonly socket: net.Socket | tls.TLSSocket;
  private readonly decoder = new FrameDecoder();
  private readonly pending = new Map<number, PendingWaiter>();
  private readonly subscriptions = new Map<number, Subscription>();
  private readonly unsubscribing = new Map<Subscription, Promise<boolean>>();
  private nextId = 1;
  private _closed = false;
  private closeReason: string | null = null;

  constructor(socket: net.Socket | tls.TLSSocket) {
    super();
    this.socket = socket;
    this.socket.setNoDelay(true);

    this.socket.on("data", (chunk: Buffer) => {
      this.onData(chunk);
    });
    this.socket.on("error", (err: Error) => {
      this.shutDown(err.message || "Socket error");
    });
    this.socket.on("close", () => {
      this.shutDown("Connection closed");
    });
    this.socket.on("end", () => {
      this.shutDown("Connection closed by peer");
    });
  }

  /**
   * Opens a TCP, TLS, or Unix domain socket connection to Tremula.
   */
  static async connect(options: ClientOptions = {}): Promise<Client> {
    const socket = await openSocket(options);
    const client = new Client(socket);
    if (options.token !== undefined) {
      try {
        await client.request(
          { op: "auth", value: options.token },
          { timeoutMs: options.connectTimeoutMs },
        );
      } catch (err) {
        await client.close();
        throw err;
      }
    }
    return client;
  }

  /**
   * Convenience helper to connect over a Unix domain socket.
   */
  static unix(
    socketPath: string,
    options: Pick<ClientOptions, "token" | "connectTimeoutMs"> = {},
  ): Promise<Client> {
    return Client.connect({ ...options, path: socketPath });
  }

  /**
   * This client on behalf of somebody who uses the application, such as `{ user: 17 }`. What that means is
   * up to the gates of the server. It uses the same connection.
   *
   * Throws if there is no identity: a request without one is from the application itself, which may do
   * everything that its token allows.
   */
  withIdentity(identity: IdentityValue): IdentifiedClient {
    return new IdentifiedClient(this, identity);
  }

  get closed(): boolean {
    return this._closed;
  }

  async close(): Promise<void> {
    this.shutDown("Client is closed");
  }

  override async hello(token?: string): Promise<TremulaMap> {
    const opts = token !== undefined ? { token } : undefined;
    return (await this.call("hello", null, undefined, opts)) as TremulaMap;
  }

  async auth(token: string): Promise<TremulaMap> {
    return (await this.call("auth", null, token)) as TremulaMap;
  }

  /**
   * Sends a structured `WireRequest` and awaits its decoded response.
   */
  async request(req: WireRequest, callOpts?: CallOptions): Promise<TremulaValue> {
    if (this._closed) {
      throw new NotSentError(this.closeReason ?? "Connection closed");
    }
    const flags = callOpts?.forwarded ? FrameFlags.Forwarded : FrameFlags.None;
    const payload = encodeRequest(req);
    const id = this.allocateId();
    const frameBytes = encodeFrame(FrameType.Request, id, payload, flags);

    const framePromise = new Promise<Frame>((resolve, reject) => {
      const waiter: PendingWaiter = { resolve, reject };
      if (callOpts?.timeoutMs !== undefined) {
        waiter.timer = setTimeout(() => {
          this.pending.delete(id);
          this.shutDown(`No reply within ${callOpts.timeoutMs} ms`);
          reject(new ConnectionError(this.closeReason ?? "Request timed out"));
        }, Math.max(0, callOpts.timeoutMs));
        waiter.timer.unref?.();
      }
      this.pending.set(id, waiter);
    });

    // Together, because both fail if the connection ends before everything is written.
    const [reply] = await Promise.all([framePromise, this.writeBuffer(frameBytes)]);
    return this.unwrapFrame(reply);
  }

  /**
   * Sends a `NO_REPLY` request (`id = 0`). The server sends neither a Response nor an Error.
   */
  async sendNoReply(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<void> {
    if (this._closed) {
      throw new NotSentError(this.closeReason ?? "Connection closed");
    }
    const payload = encodeRequest({ op, path: path ?? undefined, value, opts: opts ?? undefined });
    const frameBytes = encodeFrame(FrameType.Request, CONNECTION_ID, payload, FrameFlags.NoReply);
    await this.writeBuffer(frameBytes);
  }

  /**
   * Sends multiple requests pipelined in a coalesced write and returns decoded results in order.
   */
  async pipeline(requests: WireRequest[]): Promise<TremulaValue[]> {
    const outcomes = await this._pipelineOutcomes(requests);
    const error = decidingError(outcomes);
    if (error) {
      const sent = outcomes.some((outcome) => !(outcome.error instanceof NotSentError));
      throw sent ? maybeSent(error) : error;
    }
    return outcomes.map((outcome) => outcome.value!);
  }

  /**
   * Like `pipeline`, but tells for each request what became of it. Requests are sent in portions, and none
   * after one with an error. Those that were never sent for this reason are missing at the end.
   *
   * @internal
   */
  async _pipelineOutcomes(requests: WireRequest[]): Promise<PipelineOutcome[]> {
    const outcomes: PipelineOutcome[] = [];
    while (outcomes.length < requests.length && !decidingError(outcomes)) {
      const batch = requests.slice(outcomes.length, outcomes.length + MAX_PIPELINE_BATCH);
      for (const outcome of await this.pipelineBatch(batch)) outcomes.push(outcome);
    }
    return outcomes;
  }

  private async pipelineBatch(requests: WireRequest[]): Promise<PipelineOutcome[]> {
    if (this._closed) {
      const error = new NotSentError(this.closeReason ?? "Connection closed");
      return requests.map(() => ({ error }));
    }
    const ids: number[] = [];
    const encodedFrames: Buffer[] = [];
    const replies: Array<Promise<PipelineOutcome>> = [];

    try {
      for (const req of requests) {
        const payload = encodeRequest(req);
        const id = this.allocateId();
        encodedFrames.push(encodeFrame(FrameType.Request, id, payload, FrameFlags.None));
        ids.push(id);
        replies.push(
          new Promise<Frame>((resolve, reject) => {
            this.pending.set(id, { resolve, reject });
          }).then(
            (frame) => {
              try {
                return { value: this.unwrapFrame(frame) };
              } catch (err) {
                return { error: err as Error };
              }
            },
            (error: Error) => ({ error }),
          ),
        );
      }
    } catch (err) {
      for (const id of ids) this.pending.delete(id);
      throw err;
    }

    try {
      await this.writeBuffer(Buffer.concat(encodedFrames));
    } catch (err) {
      // Nobody is left waiting after this. Some may have been answered already.
      this.shutDown(`Pipeline write failed: ${(err as Error).message}`);
    }
    return Promise.all(replies);
  }

  // --- Live Push Subscriptions ---

  async subscribe(
    req: WireRequest,
    bufferSize = 64,
    forwarded = false,
  ): Promise<Subscription> {
    if (this._closed) {
      throw new NotSentError(this.closeReason ?? "Connection closed");
    }
    const flags = forwarded ? FrameFlags.Forwarded : FrameFlags.None;
    const payload = encodeRequest(req);
    const id = this.allocateId();
    const pathStr = typeof req.path === "string" ? req.path : ".";
    const sub = new Subscription(id, pathStr, bufferSize, (s) => this.unsubscribe(s));
    const frameBytes = encodeFrame(FrameType.Request, id, payload, flags);

    this.subscriptions.set(id, sub);
    const replyPromise = new Promise<Frame>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
    });

    try {
      const [reply] = await Promise.all([replyPromise, this.writeBuffer(frameBytes)]);
      sub._acknowledge(this.unwrapFrame(reply));
      return sub;
    } catch (err) {
      // Unless the server has refused it, it may send events with this id, which must not be used again.
      if (!(err instanceof ClientError)) this.shutDown((err as Error).message || "Protocol error");
      if (this.subscriptions.get(id) === sub) {
        this.subscriptions.delete(id);
      }
      sub._close();
      throw err;
    }
  }

  /**
   * Cancels a subscription on the server. Returns `false` if it had already ended.
   */
  async unsubscribe(sub: Subscription): Promise<boolean> {
    if (this.subscriptions.get(sub.id) !== sub) {
      return false;
    }
    let answer = this.unsubscribing.get(sub);
    if (!answer) {
      answer = this.sendUnsubscribe(sub);
      this.unsubscribing.set(sub, answer);
    }
    return answer;
  }

  /** The id isn't free until this is answered. Otherwise, it could end another subscription. */
  private async sendUnsubscribe(sub: Subscription): Promise<boolean> {
    try {
      const wasActive = (await this.call("unsubscribe", null, sub.id)) as boolean;
      sub._ended = true;
      sub._close();
      return wasActive;
    } finally {
      this.unsubscribing.delete(sub);
      if (sub._ended && this.subscriptions.get(sub.id) === sub) {
        this.subscriptions.delete(sub.id);
      }
    }
  }

  // --- Internal multiplexing ---

  private allocateId(): number {
    for (let tried = 0; tried < MAX_REQUEST_ID; tried++) {
      const id = this.nextId;
      this.nextId = id === MAX_REQUEST_ID ? 1 : id + 1;
      if (!this.pending.has(id) && !this.subscriptions.has(id)) {
        return id;
      }
    }
    throw new ConnectionError("No free request ids on this connection");
  }

  private writeBuffer(buf: Buffer): Promise<void> {
    if (this._closed) {
      return Promise.reject(new NotSentError(this.closeReason ?? "Connection closed"));
    }
    return new Promise<void>((resolve, reject) => {
      try {
        this.socket.write(buf, (err?: Error | null) => {
          if (err) {
            this.shutDown(err.message || "Write failed");
            reject(new ConnectionError(err.message || "Write failed", { cause: err }));
          } else {
            resolve();
          }
        });
      } catch (err) {
        const error = err as Error;
        this.shutDown(error.message || "Write failed");
        reject(new ConnectionError(error.message || "Write failed", { cause: error }));
      }
    });
  }

  private onData(chunk: Buffer): void {
    if (this._closed) return;
    let frames: Frame[];
    try {
      frames = this.decoder.push(chunk);
    } catch (err) {
      this.shutDown((err as Error).message || "Protocol error");
      return;
    }

    for (const frame of frames) {
      if (this._closed) return;
      switch (frame.type) {
        case FrameType.Response:
        case FrameType.Error:
          if (frame.id === CONNECTION_ID) {
            let reason = "Server closed the connection";
            try {
              const err = decodeError(frame.payload);
              reason = `Server closed the connection: ${err.message}`;
            } catch {
              // ignore decode failure on shutdown
            }
            this.shutDown(reason);
            return;
          }
          this.deliverReply(frame);
          break;
        case FrameType.Push:
          this.deliverPush(frame);
          break;
        case FrameType.Request:
          this.shutDown("Unexpected Request frame from server");
          return;
      }
    }
  }

  private deliverReply(frame: Frame): void {
    const waiter = this.pending.get(frame.id);
    if (!waiter) return;
    this.pending.delete(frame.id);
    if (waiter.timer) clearTimeout(waiter.timer);
    waiter.resolve(frame);
  }

  private deliverPush(frame: Frame): void {
    const isEnd = (frame.flags & FrameFlags.EndOfStream) !== 0;
    const sub = this.subscriptions.get(frame.id);
    if (!sub) return;
    if (isEnd) {
      sub._ended = true;
      if (!this.unsubscribing.has(sub)) this.subscriptions.delete(frame.id);
    }

    let event: TremulaEvent;
    try {
      const decoded = decodeCbor(frame.payload);
      event =
        decoded !== null && typeof decoded === "object" && !Array.isArray(decoded)
          ? (decoded as TremulaEvent)
          : { value: decoded };
    } catch (err) {
      this.shutDown((err as Error).message || "Invalid push payload");
      return;
    }

    const delivered = sub._deliver(event);
    if (isEnd) {
      sub._close();
    } else if (!delivered) {
      // Client lagged: unsubscribe asynchronously so we don't block the socket handler
      void this.unsubscribe(sub).catch(() => {});
    }
  }

  private unwrapFrame(frame: Frame): TremulaValue {
    if (frame.type === FrameType.Error) {
      throw decodeError(frame.payload);
    }
    return decodeCbor(frame.payload);
  }

  private shutDown(reason: string): void {
    if (this._closed) return;
    this._closed = true;
    this.closeReason = reason;

    const err = new ConnectionError(reason);
    for (const waiter of this.pending.values()) {
      if (waiter.timer) clearTimeout(waiter.timer);
      waiter.reject(err);
    }
    this.pending.clear();

    for (const sub of this.subscriptions.values()) {
      sub._close();
    }
    this.subscriptions.clear();

    this.socket.destroy();
  }
}

export { Client as TremulaClient };

function openSocket(options: ClientOptions): Promise<net.Socket | tls.TLSSocket> {
  return new Promise((resolve, reject) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const finish = (err: Error | null, sock?: net.Socket | tls.TLSSocket) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (err) {
        sock?.destroy();
        reject(new ConnectionError(err.message, { cause: err }));
      } else {
        resolve(sock!);
      }
    };

    let socket: net.Socket | tls.TLSSocket;
    if (options.path) {
      socket = net.createConnection({ path: options.path });
      socket.once("connect", () => finish(null, socket));
    } else {
      const host = options.host ?? DEFAULT_HOST;
      const port = options.port ?? DEFAULT_PORT;
      if (options.tls) {
        const tlsOpts: tls.ConnectionOptions =
          typeof options.tls === "object" ? { ...options.tls } : {};
        tlsOpts.host = host;
        tlsOpts.port = port;
        if (options.tlsName !== undefined) {
          tlsOpts.servername = options.tlsName;
        } else if (tlsOpts.servername === undefined && !net.isIP(host)) {
          tlsOpts.servername = host;
        }
        socket = tls.connect(tlsOpts);
        socket.once("secureConnect", () => finish(null, socket));
      } else {
        socket = net.createConnection({ host, port });
        socket.once("connect", () => finish(null, socket));
      }
    }

    socket.once("error", (err) => finish(err, socket));

    if (options.connectTimeoutMs !== undefined) {
      timer = setTimeout(() => {
        finish(new Error(`Connection timed out after ${options.connectTimeoutMs} ms`), socket);
      }, Math.max(0, options.connectTimeoutMs));
      timer.unref?.();
    }
  });
}
