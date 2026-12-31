import { Buffer } from "node:buffer";
import { ProtocolError } from "./errors.js";

export const PROTOCOL_VERSION = 1;
export const HEADER_SIZE = 8;
export const MAX_FRAME_BYTES = 64 * 1024 * 1024; // 67,108,864 bytes (64 MiB)
export const CONNECTION_ID = 0;

export const FrameType = {
  Request: 1,
  Response: 2,
  Error: 3,
  Push: 4,
} as const;

export type FrameType = (typeof FrameType)[keyof typeof FrameType];

export const FrameFlags = {
  None: 0x00,
  NoReply: 0x01,
  Forwarded: 0x04,
  EndOfStream: 0x08,
} as const;

export interface FrameHeader {
  type: FrameType;
  flags: number;
  id: number;
  payloadLength: number;
}

export interface Frame {
  type: FrameType;
  flags: number;
  id: number;
  payload: Buffer;
}

function allowedFlagsFor(type: FrameType): number {
  switch (type) {
    case FrameType.Request:
      return FrameFlags.NoReply | FrameFlags.Forwarded;
    case FrameType.Push:
      return FrameFlags.EndOfStream;
    case FrameType.Response:
    case FrameType.Error:
      return FrameFlags.None;
  }
}

export function encodeHeader(
  buf: Buffer,
  offset: number,
  type: FrameType,
  id: number,
  payloadLength: number,
  flags: number = FrameFlags.None,
): void {
  if (id < 0 || id > 0xffff || !Number.isInteger(id)) {
    throw new ProtocolError(`Invalid frame id: ${id}`);
  }
  if (payloadLength < 0 || payloadLength > MAX_FRAME_BYTES) {
    throw new ProtocolError(
      `Frame payload of ${payloadLength} bytes exceeds limit of ${MAX_FRAME_BYTES}`,
    );
  }
  if ((flags & ~allowedFlagsFor(type)) !== 0) {
    throw new ProtocolError(`Invalid flags 0x${flags.toString(16)} for frame type ${type}`);
  }
  if (type === FrameType.Request) {
    const isNoReply = (flags & FrameFlags.NoReply) !== 0;
    if (isNoReply && id !== CONNECTION_ID) {
      throw new ProtocolError("NO_REPLY request must use id 0");
    }
    if (!isNoReply && id === CONNECTION_ID) {
      throw new ProtocolError("Non-NO_REPLY request must not use id 0");
    }
  }
  buf[offset] = (PROTOCOL_VERSION << 4) | type;
  buf[offset + 1] = flags & 0xff;
  buf.writeUInt16BE(id, offset + 2);
  buf.writeUInt32BE(payloadLength, offset + 4);
}

export function encodeFrame(
  type: FrameType,
  id: number,
  payload: Uint8Array,
  flags: number = FrameFlags.None,
): Buffer {
  const out = Buffer.allocUnsafe(HEADER_SIZE + payload.byteLength);
  encodeHeader(out, 0, type, id, payload.byteLength, flags);
  if (payload.byteLength > 0) {
    out.set(payload, HEADER_SIZE);
  }
  return out;
}

export function decodeHeader(
  buf: Uint8Array,
  offset = 0,
  maxPayload = MAX_FRAME_BYTES,
): FrameHeader {
  if (buf.byteLength - offset < HEADER_SIZE) {
    throw new ProtocolError("Truncated frame header");
  }
  const b0 = buf[offset]!;
  const version = b0 >> 4;
  if (version !== PROTOCOL_VERSION) {
    throw new ProtocolError(`Unsupported wire protocol version: ${version}`);
  }
  const rawType = b0 & 0x0f;
  if (
    rawType !== FrameType.Request &&
    rawType !== FrameType.Response &&
    rawType !== FrameType.Error &&
    rawType !== FrameType.Push
  ) {
    throw new ProtocolError(`Unknown frame type: ${rawType}`);
  }
  const type = rawType as FrameType;
  const flags = buf[offset + 1]!;
  if ((flags & ~allowedFlagsFor(type)) !== 0) {
    throw new ProtocolError(`Invalid flags 0x${flags.toString(16)} on frame type ${type}`);
  }

  const view = new DataView(buf.buffer, buf.byteOffset + offset, HEADER_SIZE);
  const id = view.getUint16(2, false);
  const payloadLength = view.getUint32(4, false);
  if (payloadLength > maxPayload) {
    throw new ProtocolError(
      `Frame payload of ${payloadLength} bytes exceeds limit of ${maxPayload}`,
    );
  }

  return { type, flags, id, payloadLength };
}

export function decodeFrame(buf: Uint8Array, maxPayload = MAX_FRAME_BYTES): Frame {
  const header = decodeHeader(buf, 0, maxPayload);
  const expectedTotal = HEADER_SIZE + header.payloadLength;
  if (buf.byteLength < expectedTotal) {
    throw new ProtocolError("Truncated frame payload");
  }
  if (buf.byteLength > expectedTotal) {
    throw new ProtocolError(`Trailing ${buf.byteLength - expectedTotal} byte(s) after frame`);
  }
  const payload = Buffer.from(buf.subarray(HEADER_SIZE, expectedTotal));
  return {
    type: header.type,
    flags: header.flags,
    id: header.id,
    payload,
  };
}

/**
 * Streaming incremental frame decoder for socket `data` chunks.
 */
export class FrameDecoder {
  private readonly maxPayload: number;
  private chunks: Buffer[] = [];
  private totalBytes = 0;
  private pendingHeader: FrameHeader | null = null;

  constructor(maxPayload = MAX_FRAME_BYTES) {
    this.maxPayload = maxPayload;
  }

  push(chunk: Uint8Array): Frame[] {
    if (chunk.byteLength === 0) return [];
    const buf = Buffer.isBuffer(chunk)
      ? chunk
      : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    this.chunks.push(buf);
    this.totalBytes += buf.byteLength;

    const frames: Frame[] = [];
    for (;;) {
      if (this.pendingHeader === null) {
        if (this.totalBytes < HEADER_SIZE) break;
        const headerBuf = this.consume(HEADER_SIZE);
        this.pendingHeader = decodeHeader(headerBuf, 0, this.maxPayload);
      }

      const header = this.pendingHeader;
      if (this.totalBytes < header.payloadLength) break;

      const payload = header.payloadLength === 0 ? Buffer.alloc(0) : this.consume(header.payloadLength);
      this.pendingHeader = null;
      frames.push({
        type: header.type,
        flags: header.flags,
        id: header.id,
        payload,
      });
    }
    return frames;
  }

  private consume(length: number): Buffer {
    const first = this.chunks[0]!;
    if (first.byteLength === length) {
      this.chunks.shift();
      this.totalBytes -= length;
      return first;
    }
    if (first.byteLength > length) {
      const slice = first.subarray(0, length);
      this.chunks[0] = first.subarray(length);
      this.totalBytes -= length;
      return Buffer.from(slice);
    }

    const out = Buffer.allocUnsafe(length);
    let offset = 0;
    while (offset < length) {
      const head = this.chunks[0]!;
      const needed = length - offset;
      if (head.byteLength <= needed) {
        head.copy(out, offset);
        offset += head.byteLength;
        this.chunks.shift();
      } else {
        head.copy(out, offset, 0, needed);
        this.chunks[0] = head.subarray(needed);
        offset += needed;
      }
    }
    this.totalBytes -= length;
    return out;
  }
}
