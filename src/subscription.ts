import type { TremulaValue } from "./cbor.js";

export interface TremulaEvent {
  kind?: string;
  event?: string;
  path?: string;
  op?: string;
  value?: TremulaValue;
  id?: string;
  payload?: TremulaValue;
  reason?: string;
  [key: string]: TremulaValue | undefined;
}

interface Waiter {
  resolve: (value: TremulaEvent | null) => void;
  timer?: ReturnType<typeof setTimeout>;
}

/**
 * A live push subscription returned by `watch`, `streamFollow`, or `liveQuery`.
 *
 * Implements `AsyncIterable<TremulaEvent>` and provides `next(timeoutMs?)` for
 * pull-based consumption.
 */
export class Subscription implements AsyncIterable<TremulaEvent> {
  readonly id: number;
  readonly path: string;
  private _ack: TremulaValue = null;
  private readonly bufferSize: number;
  private readonly queue: TremulaEvent[] = [];
  private readonly waiters: Waiter[] = [];
  private _closed = false;
  private _lagged = false;
  /** Whether the server sends nothing more. @internal */
  _ended = false;
  private readonly onUnsubscribe: (sub: Subscription) => Promise<boolean>;

  constructor(
    id: number,
    path: string,
    bufferSize: number,
    onUnsubscribe: (sub: Subscription) => Promise<boolean>,
  ) {
    this.id = id;
    this.path = path;
    this.bufferSize = Math.max(1, bufferSize);
    this.onUnsubscribe = onUnsubscribe;
  }

  get ack(): TremulaValue {
    return this._ack;
  }

  get closed(): boolean {
    return this._closed;
  }

  get lagged(): boolean {
    return this._lagged;
  }

  /** @internal */
  _acknowledge(ack: TremulaValue): void {
    this._ack = ack;
  }

  /**
   * Queues an incoming push event. Returns `false` if the client buffer overflowed,
   * which marks the subscription as lagged and closes it.
   *
   * @internal
   */
  _deliver(event: TremulaEvent): boolean {
    if (this._closed) return true;
    const waiter = this.waiters.shift();
    if (waiter) {
      if (waiter.timer) clearTimeout(waiter.timer);
      waiter.resolve(event);
      return true;
    }
    if (this.queue.length >= this.bufferSize) {
      this._lagged = true;
      this._close();
      return false;
    }
    this.queue.push(event);
    return true;
  }

  /** @internal */
  _close(): void {
    if (this._closed) return;
    this._closed = true;
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()!;
      if (waiter.timer) clearTimeout(waiter.timer);
      waiter.resolve(null);
    }
  }

  /**
   * Waits for the next event, or returns `null` if the subscription ends or `timeoutMs` elapses.
   */
  next(timeoutMs?: number): Promise<TremulaEvent | null> {
    if (this.queue.length > 0) {
      return Promise.resolve(this.queue.shift()!);
    }
    if (this._closed) {
      return Promise.resolve(null);
    }
    return new Promise<TremulaEvent | null>((resolve) => {
      const waiter: Waiter = { resolve };
      if (timeoutMs !== undefined) {
        waiter.timer = setTimeout(() => {
          const idx = this.waiters.indexOf(waiter);
          if (idx !== -1) {
            this.waiters.splice(idx, 1);
            resolve(null);
          }
        }, Math.max(0, timeoutMs));
        waiter.timer.unref?.();
      }
      this.waiters.push(waiter);
    });
  }

  /**
   * Ends this subscription on the server. Returns `false` if it had already ended.
   */
  unsubscribe(): Promise<boolean> {
    return this.onUnsubscribe(this);
  }

  [Symbol.asyncIterator](): AsyncIterator<TremulaEvent> {
    return {
      next: async (): Promise<IteratorResult<TremulaEvent>> => {
        const event = await this.next();
        if (event === null) {
          return { done: true, value: undefined };
        }
        return { done: false, value: event };
      },
    };
  }
}
