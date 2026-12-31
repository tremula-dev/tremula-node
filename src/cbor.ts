import { Buffer } from "node:buffer";
import { ClientError, ProtocolError, createClientError } from "./errors.js";

export type TremulaValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | Date
  | TremulaArray
  | TremulaMap
  | TremulaSet;

export type TremulaArray = TremulaValue[];
export type TremulaMap = { [key: string]: TremulaValue };
export type TremulaSet = Set<TremulaValue>;

export interface WireRequest {
  op: string;
  path?: string | Uint8Array | null;
  value?: TremulaValue;
  opts?: TremulaMap | null;
}

const MAJOR_UINT = 0;
const MAJOR_NEGINT = 1;
const MAJOR_BYTES = 2;
const MAJOR_TEXT = 3;
const MAJOR_ARRAY = 4;
const MAJOR_MAP = 5;
const MAJOR_TAG = 6;
const MAJOR_SIMPLE = 7;

const SIMPLE_FALSE = 0xf4;
const SIMPLE_TRUE = 0xf5;
const SIMPLE_NULL = 0xf6;
const SIMPLE_UNDEFINED = 0xf7;
const SIMPLE_F16 = 0xf9;
const SIMPLE_F32 = 0xfa;
const SIMPLE_F64 = 0xfb;

const TAG_DATETIME = 0n;
const TAG_EPOCH = 1n;
const TAG_SET = 258n;

const INT64_MAX = (1n << 63n) - 1n; // 9223372036854775807n
const INT64_MIN = -(1n << 63n); // -9223372036854775808n
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);

export const MAX_CBOR_DEPTH = 1024;

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });

const RFC3339_RE =
  /^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:[Zz]|([+-])(\d{2}):(\d{2}))$/;

/**
 * Formats a `Date` as RFC 3339 UTC with 9 fractional digits (matching Tremula's canonical wire format).
 */
function formatRfc3339Utc(date: Date): string {
  const time = date.getTime();
  if (Number.isNaN(time)) {
    throw new ProtocolError("Cannot encode invalid Date");
  }
  const iso = date.toISOString(); // YYYY-MM-DDTHH:mm:ss.sssZ
  return `${iso.slice(0, -1)}000000Z`;
}

function parseRfc3339(str: string): Date {
  const match = RFC3339_RE.exec(str);
  if (!match) {
    throw new ProtocolError(`Invalid RFC 3339 datetime: ${JSON.stringify(str)}`);
  }
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (
    month < 1 ||
    month > 12 ||
    day < 1 ||
    day > 31 ||
    hour > 23 ||
    minute > 59 ||
    second > 60
  ) {
    throw new ProtocolError(`Invalid RFC 3339 datetime components: ${JSON.stringify(str)}`);
  }
  if (match[8]) {
    const tzH = Number(match[9]);
    const tzM = Number(match[10]);
    if (tzH > 23 || tzM > 59) {
      throw new ProtocolError(`Invalid RFC 3339 timezone offset: ${JSON.stringify(str)}`);
    }
  }
  // Normalize space separator to T for consistent Date.parse behavior
  const normalized = str.charAt(10) === " " ? `${str.slice(0, 10)}T${str.slice(11)}` : str;
  const ms = Date.parse(normalized);
  if (Number.isNaN(ms)) {
    throw new ProtocolError(`Invalid RFC 3339 datetime: ${JSON.stringify(str)}`);
  }
  return new Date(ms);
}

/**
 * Dynamic byte buffer writer for restricted RFC 8949 CBOR.
 */
export class CborWriter {
  private buf: Buffer;
  private offset = 0;

  constructor(initialCapacity = 128) {
    this.buf = Buffer.allocUnsafe(Math.max(16, initialCapacity));
  }

  private ensure(extra: number): void {
    const needed = this.offset + extra;
    if (needed <= this.buf.length) return;
    let nextLen = this.buf.length * 2;
    while (nextLen < needed) nextLen *= 2;
    const next = Buffer.allocUnsafe(nextLen);
    this.buf.copy(next, 0, 0, this.offset);
    this.buf = next;
  }

  writeByte(b: number): void {
    this.ensure(1);
    this.buf[this.offset++] = b & 0xff;
  }

  writeBytesRaw(bytes: Uint8Array): void {
    if (bytes.byteLength === 0) return;
    this.ensure(bytes.byteLength);
    this.buf.set(bytes, this.offset);
    this.offset += bytes.byteLength;
  }

  writeHeadNumber(major: number, arg: number): void {
    const prefix = major << 5;
    if (arg < 24) {
      this.ensure(1);
      this.buf[this.offset++] = prefix | arg;
    } else if (arg <= 0xff) {
      this.ensure(2);
      this.buf[this.offset++] = prefix | 24;
      this.buf[this.offset++] = arg;
    } else if (arg <= 0xffff) {
      this.ensure(3);
      this.buf[this.offset++] = prefix | 25;
      this.buf.writeUInt16BE(arg, this.offset);
      this.offset += 2;
    } else if (arg <= 0xffffffff) {
      this.ensure(5);
      this.buf[this.offset++] = prefix | 26;
      this.buf.writeUInt32BE(arg, this.offset);
      this.offset += 4;
    } else {
      this.writeHeadBigInt(major, BigInt(arg));
    }
  }

  writeHeadBigInt(major: number, arg: bigint): void {
    const prefix = major << 5;
    if (arg < 24n) {
      this.ensure(1);
      this.buf[this.offset++] = prefix | Number(arg);
    } else if (arg <= 0xffn) {
      this.ensure(2);
      this.buf[this.offset++] = prefix | 24;
      this.buf[this.offset++] = Number(arg);
    } else if (arg <= 0xffffn) {
      this.ensure(3);
      this.buf[this.offset++] = prefix | 25;
      this.buf.writeUInt16BE(Number(arg), this.offset);
      this.offset += 2;
    } else if (arg <= 0xffffffffn) {
      this.ensure(5);
      this.buf[this.offset++] = prefix | 26;
      this.buf.writeUInt32BE(Number(arg), this.offset);
      this.offset += 4;
    } else {
      this.ensure(9);
      this.buf[this.offset++] = prefix | 27;
      this.buf.writeBigUInt64BE(arg, this.offset);
      this.offset += 8;
    }
  }

  writeText(str: string): void {
    const byteLen = Buffer.byteLength(str, "utf8");
    this.writeHeadNumber(MAJOR_TEXT, byteLen);
    if (byteLen > 0) {
      this.ensure(byteLen);
      this.buf.write(str, this.offset, byteLen, "utf8");
      this.offset += byteLen;
    }
  }

  writeBytes(bytes: Uint8Array): void {
    this.writeHeadNumber(MAJOR_BYTES, bytes.byteLength);
    this.writeBytesRaw(bytes);
  }

  writeFloat64(num: number): void {
    this.ensure(9);
    this.buf[this.offset++] = SIMPLE_F64;
    this.buf.writeDoubleBE(num, this.offset);
    this.offset += 8;
  }

  writeInt(num: number): void {
    if (num >= 0) {
      this.writeHeadNumber(MAJOR_UINT, num);
    } else {
      this.writeHeadNumber(MAJOR_NEGINT, -1 - num);
    }
  }

  writeBigInt(val: bigint): void {
    if (val < INT64_MIN || val > INT64_MAX) {
      throw new ProtocolError(`BigInt out of signed 64-bit CBOR range: ${val.toString()}`);
    }
    if (val >= 0n) {
      this.writeHeadBigInt(MAJOR_UINT, val);
    } else {
      this.writeHeadBigInt(MAJOR_NEGINT, -1n - val);
    }
  }

  writeValue(value: TremulaValue | undefined, depth = MAX_CBOR_DEPTH): void {
    if (depth <= 0) {
      throw new ProtocolError("CBOR value is nested too deeply");
    }
    if (value === null || value === undefined) {
      this.writeByte(SIMPLE_NULL);
      return;
    }
    switch (typeof value) {
      case "boolean":
        this.writeByte(value ? SIMPLE_TRUE : SIMPLE_FALSE);
        return;
      case "number":
        if (Number.isInteger(value) && Number.isSafeInteger(value) && !Object.is(value, -0)) {
          this.writeInt(value);
        } else {
          this.writeFloat64(value);
        }
        return;
      case "bigint":
        this.writeBigInt(value);
        return;
      case "string":
        this.writeText(value);
        return;
      case "object":
        break;
      default:
        throw new ProtocolError(`Unsupported CBOR value type: ${typeof value}`);
    }

    if (value instanceof Uint8Array) {
      this.writeBytes(value);
      return;
    }
    if (value instanceof Date) {
      this.writeHeadNumber(MAJOR_TAG, 0);
      this.writeText(formatRfc3339Utc(value));
      return;
    }
    if (Array.isArray(value)) {
      this.writeHeadNumber(MAJOR_ARRAY, value.length);
      for (let i = 0; i < value.length; i++) {
        this.writeValue(value[i], depth - 1);
      }
      return;
    }
    if (value instanceof Set) {
      this.writeHeadNumber(MAJOR_TAG, 258);
      this.writeHeadNumber(MAJOR_ARRAY, value.size);
      for (const item of value) {
        this.writeValue(item, depth - 1);
      }
      return;
    }

    // Plain object map
    const entries: Array<[string, TremulaValue]> = [];
    for (const key of Object.keys(value)) {
      const v = (value as Record<string, TremulaValue | undefined>)[key];
      if (v !== undefined) {
        entries.push([key, v]);
      }
    }
    this.writeHeadNumber(MAJOR_MAP, entries.length);
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i]!;
      this.writeText(entry[0]);
      this.writeValue(entry[1], depth - 1);
    }
  }

  toBuffer(): Buffer {
    return Buffer.from(this.buf.subarray(0, this.offset));
  }
}

function decodeHalfFloat(bits: number): number {
  const sign = (bits & 0x8000) !== 0 ? -1 : 1;
  const exp = (bits >> 10) & 0x1f;
  const mant = bits & 0x03ff;

  if (exp === 0) {
    if (mant === 0) return sign * 0;
    return sign * Math.pow(2, -14) * (mant / 1024);
  }
  if (exp === 31) {
    return mant === 0 ? sign * Infinity : NaN;
  }
  return sign * Math.pow(2, exp - 15) * (1 + mant / 1024);
}

class CborReader {
  private readonly bytes: Uint8Array;
  private readonly view: DataView;
  private offset = 0;

  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  get remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  private readByte(): number {
    if (this.offset >= this.bytes.byteLength) {
      throw new ProtocolError("Truncated CBOR payload");
    }
    return this.bytes[this.offset++]!;
  }

  private readArgBigInt(ai: number): bigint {
    if (ai < 24) {
      return BigInt(ai);
    }
    if (ai === 24) {
      if (this.remaining < 1) throw new ProtocolError("Truncated CBOR payload");
      return BigInt(this.bytes[this.offset++]!);
    }
    if (ai === 25) {
      if (this.remaining < 2) throw new ProtocolError("Truncated CBOR payload");
      const v = this.view.getUint16(this.offset, false);
      this.offset += 2;
      return BigInt(v);
    }
    if (ai === 26) {
      if (this.remaining < 4) throw new ProtocolError("Truncated CBOR payload");
      const v = this.view.getUint32(this.offset, false);
      this.offset += 4;
      return BigInt(v);
    }
    if (ai === 27) {
      if (this.remaining < 8) throw new ProtocolError("Truncated CBOR payload");
      const v = this.view.getBigUint64(this.offset, false);
      this.offset += 8;
      return v;
    }
    if (ai === 31) {
      throw new ProtocolError("Indefinite-length CBOR items are not supported");
    }
    throw new ProtocolError(`Invalid CBOR additional info: ${ai}`);
  }

  private readLength(ai: number, minItemBytes = 1): number {
    const big = this.readArgBigInt(ai);
    if (big > BigInt(this.remaining)) {
      throw new ProtocolError("CBOR length exceeds remaining payload bytes");
    }
    const len = Number(big);
    if (len * minItemBytes > this.remaining) {
      throw new ProtocolError("CBOR length exceeds remaining payload bytes");
    }
    return len;
  }

  private readTextValue(): string {
    const initial = this.readByte();
    if (initial >> 5 !== MAJOR_TEXT) {
      throw new ProtocolError("Expected CBOR text string");
    }
    return this.readTextBody(initial & 0x1f);
  }

  private readTextBody(ai: number): string {
    const len = this.readLength(ai, 1);
    const slice = this.bytes.subarray(this.offset, this.offset + len);
    this.offset += len;
    try {
      return utf8Decoder.decode(slice);
    } catch {
      throw new ProtocolError("Invalid UTF-8 in CBOR text string");
    }
  }

  readValue(depth: number): TremulaValue {
    const initial = this.readByte();
    const major = initial >> 5;
    const ai = initial & 0x1f;

    switch (major) {
      case MAJOR_UINT: {
        const u = this.readArgBigInt(ai);
        if (u > INT64_MAX) {
          throw new ProtocolError(`CBOR unsigned integer exceeds int64 range: ${u.toString()}`);
        }
        return u <= MAX_SAFE_BIGINT ? Number(u) : u;
      }
      case MAJOR_NEGINT: {
        const u = this.readArgBigInt(ai);
        if (u > INT64_MAX) {
          throw new ProtocolError("CBOR negative integer underflows int64 range");
        }
        const val = -1n - u;
        return val >= MIN_SAFE_BIGINT ? Number(val) : val;
      }
      case MAJOR_BYTES: {
        const len = this.readLength(ai, 1);
        const copy = Buffer.from(this.bytes.subarray(this.offset, this.offset + len));
        this.offset += len;
        return copy;
      }
      case MAJOR_TEXT:
        return this.readTextBody(ai);
      case MAJOR_ARRAY: {
        if (depth <= 0) {
          throw new ProtocolError("CBOR payload is nested too deeply");
        }
        const len = this.readLength(ai, 1);
        const arr: TremulaArray = new Array(len);
        for (let i = 0; i < len; i++) {
          arr[i] = this.readValue(depth - 1);
        }
        return arr;
      }
      case MAJOR_MAP: {
        if (depth <= 0) {
          throw new ProtocolError("CBOR payload is nested too deeply");
        }
        const len = this.readLength(ai, 2);
        const map: TremulaMap = {};
        const seen = new Set<string>();
        for (let i = 0; i < len; i++) {
          const key = this.readTextValue();
          if (seen.has(key)) {
            throw new ProtocolError(`CBOR map has duplicate key: ${JSON.stringify(key)}`);
          }
          seen.add(key);
          const val = this.readValue(depth - 1);
          if (key === "__proto__") {
            Object.defineProperty(map, key, {
              value: val,
              enumerable: true,
              writable: true,
              configurable: true,
            });
          } else {
            map[key] = val;
          }
        }
        return map;
      }
      case MAJOR_TAG: {
        const tag = this.readArgBigInt(ai);
        return this.readTagged(tag, depth);
      }
      case MAJOR_SIMPLE:
        return this.readSimple(initial);
      default:
        throw new ProtocolError(`Unknown CBOR major type: ${major}`);
    }
  }

  private readTagged(tag: bigint, depth: number): TremulaValue {
    if (tag === TAG_DATETIME) {
      const text = this.readTextValue();
      return parseRfc3339(text);
    }
    if (tag === TAG_EPOCH) {
      if (depth <= 0) throw new ProtocolError("CBOR payload is nested too deeply");
      const num = this.readValue(depth - 1);
      let ms: number;
      if (typeof num === "number") {
        if (!Number.isFinite(num)) {
          throw new ProtocolError("CBOR epoch time is out of range");
        }
        ms = Math.round(num * 1000);
      } else if (typeof num === "bigint") {
        ms = Number(num) * 1000;
      } else {
        throw new ProtocolError("CBOR epoch tag requires a number");
      }
      const date = new Date(ms);
      if (Number.isNaN(date.getTime())) {
        throw new ProtocolError("CBOR epoch time is out of range");
      }
      return date;
    }
    if (tag === TAG_SET) {
      if (depth <= 0) throw new ProtocolError("CBOR payload is nested too deeply");
      const initial = this.readByte();
      if (initial >> 5 !== MAJOR_ARRAY) {
        throw new ProtocolError("CBOR set tag requires an array");
      }
      const len = this.readLength(initial & 0x1f, 1);
      const set: TremulaSet = new Set();
      for (let i = 0; i < len; i++) {
        set.add(this.readValue(depth - 1));
      }
      return set;
    }
    throw new ProtocolError(`Unsupported CBOR tag: ${tag.toString()}`);
  }

  private readSimple(initial: number): TremulaValue {
    switch (initial) {
      case SIMPLE_FALSE:
        return false;
      case SIMPLE_TRUE:
        return true;
      case SIMPLE_NULL:
      case SIMPLE_UNDEFINED:
        return null;
      case SIMPLE_F16: {
        if (this.remaining < 2) throw new ProtocolError("Truncated CBOR half-float");
        const bits = this.view.getUint16(this.offset, false);
        this.offset += 2;
        return decodeHalfFloat(bits);
      }
      case SIMPLE_F32: {
        if (this.remaining < 4) throw new ProtocolError("Truncated CBOR float32");
        const v = this.view.getFloat32(this.offset, false);
        this.offset += 4;
        return v;
      }
      case SIMPLE_F64: {
        if (this.remaining < 8) throw new ProtocolError("Truncated CBOR float64");
        const v = this.view.getFloat64(this.offset, false);
        this.offset += 8;
        return v;
      }
      default:
        throw new ProtocolError(`Unsupported CBOR simple value: 0x${initial.toString(16)}`);
    }
  }
}

export function encodeCbor(value: TremulaValue): Buffer {
  const writer = new CborWriter();
  writer.writeValue(value);
  return writer.toBuffer();
}

export function decodeCbor(bytes: Uint8Array, maxDepth = MAX_CBOR_DEPTH): TremulaValue {
  if (bytes.byteLength === 0) {
    throw new ProtocolError("Empty CBOR payload");
  }
  const reader = new CborReader(bytes);
  const value = reader.readValue(maxDepth);
  if (reader.remaining > 0) {
    throw new ProtocolError(`Trailing ${reader.remaining} byte(s) after CBOR payload`);
  }
  return value;
}

/**
 * Converts a `WireRequest` into its positional array `[op, path?, value?, opts?]` with trailing nulls omitted.
 */
export function requestToArray(req: WireRequest): TremulaArray {
  const hasOpts = req.opts !== undefined && req.opts !== null;
  const hasValue = req.value !== undefined && req.value !== null;
  const hasPath = req.path !== undefined && req.path !== null;

  if (hasOpts) {
    return [req.op, req.path ?? null, req.value ?? null, req.opts ?? null];
  }
  if (hasValue) {
    return [req.op, req.path ?? null, req.value ?? null];
  }
  if (hasPath) {
    return [req.op, req.path ?? null];
  }
  return [req.op];
}

export function encodeRequest(req: WireRequest): Buffer {
  const writer = new CborWriter(64);
  const hasOpts = req.opts !== undefined && req.opts !== null;
  const hasValue = req.value !== undefined && req.value !== null;
  const hasPath = req.path !== undefined && req.path !== null;
  const arity = hasOpts ? 4 : hasValue ? 3 : hasPath ? 2 : 1;

  writer.writeHeadNumber(MAJOR_ARRAY, arity);
  writer.writeText(req.op);
  if (arity > 1) {
    writer.writeValue(req.path ?? null);
  }
  if (arity > 2) {
    writer.writeValue(req.value ?? null);
  }
  if (arity > 3) {
    writer.writeValue(req.opts ?? null);
  }
  return writer.toBuffer();
}

export function encodeError(code: string, message: string): Buffer {
  const writer = new CborWriter(64);
  writer.writeHeadNumber(MAJOR_MAP, 2);
  writer.writeText("code");
  writer.writeText(code);
  writer.writeText("message");
  writer.writeText(message);
  return writer.toBuffer();
}

export function decodeError(payload: Uint8Array): ClientError {
  const val = decodeCbor(payload);
  if (val !== null && typeof val === "object" && !Array.isArray(val) && !(val instanceof Uint8Array) && !(val instanceof Date) && !(val instanceof Set)) {
    const map = val as TremulaMap;
    const code = typeof map["code"] === "string" ? map["code"] : "ERR";
    const message = typeof map["message"] === "string" ? map["message"] : "Unknown error";
    return createClientError(code, message);
  }
  return createClientError("ERR", String(val));
}
