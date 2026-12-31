import {
  decodeCbor,
  encodeCbor,
  type TremulaMap,
  type TremulaValue,
  type WireRequest,
} from "./cbor.js";
import type { Client } from "./client.js";
import type { ClusterClient } from "./cluster-client.js";
import { ConnectionOperations, type CallOptions } from "./connection-operations.js";
import { TremulaOperations, type PathArg } from "./operations.js";
import type { Subscription } from "./subscription.js";

/**
 * On whose behalf an application does something: anything that CBOR has, except null.
 */
export type IdentityValue = Exclude<TremulaValue, null>;

class Identity {
  // A copy, so that changing what was passed in doesn't make this somebody else.
  readonly #value: TremulaValue;

  constructor(value: IdentityValue) {
    this.#value = decodeCbor(encodeCbor(value));
    if (this.#value === null) {
      throw new TypeError(
        "An identity can't be null or undefined. Without one, a request is from the application itself",
      );
    }
  }

  on(req: WireRequest): WireRequest {
    return { ...req, opts: { ...(req.opts ?? {}), identity: this.#value } };
  }
}

/**
 * What `Client.withIdentity` returns: the same connection, but all requests have the identity, whatever
 * their own options say. It isn't a `Client`, so that nothing can be used by mistake that wouldn't add that.
 */
export class IdentifiedClient extends ConnectionOperations {
  readonly #client: Client;
  readonly #identity: Identity;

  /** @internal */
  constructor(client: Client, identity: IdentityValue) {
    super();
    this.#client = client;
    this.#identity = new Identity(identity);
  }

  request(req: WireRequest, callOpts?: CallOptions): Promise<TremulaValue> {
    return this.#client.request(this.#identity.on(req), callOpts);
  }

  /** See `Client.sendNoReply`. */
  sendNoReply(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<void> {
    return this.#client.sendNoReply(op, path, value, this.#identity.on({ op, opts }).opts);
  }

  /** See `Client.pipeline`. */
  pipeline(requests: WireRequest[]): Promise<TremulaValue[]> {
    return this.#client.pipeline(requests.map((req) => this.#identity.on(req)));
  }

  subscribe(req: WireRequest, bufferSize?: number, forwarded?: boolean): Promise<Subscription> {
    return this.#client.subscribe(this.#identity.on(req), bufferSize, forwarded);
  }

  /** See `Client.unsubscribe`. */
  unsubscribe(sub: Subscription): Promise<boolean> {
    return this.#client.unsubscribe(sub);
  }
}

/**
 * What `ClusterClient.withIdentity` returns.
 */
export class IdentifiedClusterClient extends TremulaOperations {
  readonly #client: ClusterClient;
  readonly #identity: Identity;

  /** @internal */
  constructor(client: ClusterClient, identity: IdentityValue) {
    super();
    this.#client = client;
    this.#identity = new Identity(identity);
  }

  override call(
    op: string,
    path?: PathArg | null,
    value?: TremulaValue,
    opts?: TremulaMap | null,
  ): Promise<TremulaValue> {
    return this.request({ op, path, value, opts });
  }

  request(req: WireRequest): Promise<TremulaValue> {
    return this.#client.request(this.#identity.on(req));
  }

  /** See `ClusterClient.pipeline`. */
  pipeline(requests: WireRequest[]): Promise<TremulaValue[]> {
    return this.#client.pipeline(requests.map((req) => this.#identity.on(req)));
  }
}
