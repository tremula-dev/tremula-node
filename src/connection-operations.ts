import { Buffer } from "node:buffer";
import type { TremulaMap, TremulaValue, WireRequest } from "./cbor.js";
import { ProtocolError } from "./errors.js";
import { TremulaOperations, type PathArg } from "./operations.js";
import type { Subscription } from "./subscription.js";

export interface CallOptions {
  forwarded?: boolean;
  timeoutMs?: number;
  params?: TremulaValue[];
}

/**
 * What a single connection can do besides `TremulaOperations`: prepared paths and live subscriptions.
 *
 * Everything here is sent with `request` or `subscribe`.
 */
export abstract class ConnectionOperations extends TremulaOperations {
  /**
   * Sends a structured `WireRequest` and awaits its decoded response.
   */
  abstract request(req: WireRequest, callOpts?: CallOptions): Promise<TremulaValue>;

  abstract subscribe(
    req: WireRequest,
    bufferSize?: number,
    forwarded?: boolean,
  ): Promise<Subscription>;

  override call(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
    callOpts?: CallOptions,
  ): Promise<TremulaValue> {
    let mergedOpts = opts ?? undefined;
    if (callOpts?.params !== undefined) {
      mergedOpts = { ...(mergedOpts ?? {}), params: callOpts.params };
    }
    return this.request(
      { op, path: path ?? undefined, value, opts: mergedOpts },
      callOpts,
    );
  }

  /**
   * Prepares a path template (string or compiled Binary Path IR bytes) on this connection
   * and returns a 6-byte `"PH"` prepared handle reusable across subsequent calls.
   */
  async preparePath(path: PathArg): Promise<Buffer> {
    const res = await this.call("path.prepare", path);
    if (Buffer.isBuffer(res)) return res;
    if (res instanceof Uint8Array) return Buffer.from(res);
    throw new ProtocolError("path.prepare did not return handle bytes");
  }

  // --- Live Push Subscriptions ---

  watch(path = ".", bufferSize = 64): Promise<Subscription> {
    return this.subscribe({ op: "watch", path }, bufferSize);
  }

  streamFollow(path: string, after = "$", bufferSize = 64): Promise<Subscription> {
    return this.subscribe({ op: "stream.follow", path, opts: { after } }, bufferSize);
  }

  liveQuery(queryPath: string, bufferSize = 64): Promise<Subscription> {
    return this.subscribe({ op: "live_query", path: queryPath }, bufferSize);
  }
}
