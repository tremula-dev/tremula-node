import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { describe, it } from "node:test";
import {
  FrameDecoder,
  FrameFlags,
  FrameType,
  ProtocolError,
  ShardRouter,
  WriteIds,
  WrongTypeError,
  attachWriteId,
  decodeCbor,
  decodeError,
  decodeFrame,
  encodeCbor,
  encodeError,
  encodeFrame,
  encodeRequest,
  extractLeadingKeys,
} from "../src/index.js";

function hex(s: string): Buffer {
  return Buffer.from(s.replace(/\s+/g, ""), "hex");
}

function toHex(buf: Uint8Array): string {
  return Buffer.from(buf).toString("hex");
}

describe("Official Wire Protocol Hex Test Vectors (14 vectors)", () => {
  it("Vector 1: Request 1 ['ping']", () => {
    const expected = hex("11 00 0001 00000006 816470696e67");
    const encoded = encodeFrame(FrameType.Request, 1, encodeRequest({ op: "ping" }));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.type, FrameType.Request);
    assert.equal(frame.flags, FrameFlags.None);
    assert.equal(frame.id, 1);
    assert.deepEqual(decodeCbor(frame.payload), ["ping"]);
  });

  it("Vector 2: Response 1 'pong'", () => {
    const expected = hex("12 00 0001 00000005 64706f6e67");
    const encoded = encodeFrame(FrameType.Response, 1, encodeCbor("pong"));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.type, FrameType.Response);
    assert.equal(frame.id, 1);
    assert.equal(decodeCbor(frame.payload), "pong");
  });

  it("Vector 3: Request 2 ['get', 'sessions.s1.user']", () => {
    const expected = hex("11 00 0002 00000016 82636765747073657373696f6e732e73312e75736572");
    const encoded = encodeFrame(
      FrameType.Request,
      2,
      encodeRequest({ op: "get", path: "sessions.s1.user" }),
    );
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.deepEqual(decodeCbor(frame.payload), ["get", "sessions.s1.user"]);
  });

  it("Vector 4: Request 3 ['set', 'sessions.s1.n', 5, {ttl_ms: 60000}]", () => {
    const expected = hex(
      "11 00 0003 0000001f 84637365746d73657373696f6e732e73312e6e05a16674746c5f6d7319ea60",
    );
    const encoded = encodeFrame(
      FrameType.Request,
      3,
      encodeRequest({ op: "set", path: "sessions.s1.n", value: 5, opts: { ttl_ms: 60000 } }),
    );
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.deepEqual(decodeCbor(frame.payload), ["set", "sessions.s1.n", 5, { ttl_ms: 60000 }]);
  });

  it("Vector 5: Response 3 true", () => {
    const expected = hex("12 00 0003 00000001 f5");
    const encoded = encodeFrame(FrameType.Response, 3, encodeCbor(true));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(decodeCbor(frame.payload), true);
  });

  it("Vector 6: Request 4 ['expire', 'a', null, {ttl_ms: 1000}]", () => {
    const expected = hex("11 00 0004 00000016 84666578706972656161f6a16674746c5f6d731903e8");
    const encoded = encodeFrame(
      FrameType.Request,
      4,
      encodeRequest({ op: "expire", path: "a", value: null, opts: { ttl_ms: 1000 } }),
    );
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.deepEqual(decodeCbor(frame.payload), ["expire", "a", null, { ttl_ms: 1000 }]);
  });

  it("Vector 7: Request 0 NO_REPLY ['incr', 'hits']", () => {
    const expected = hex("11 01 0000 0000000b 8264696e63726468697473");
    const encoded = encodeFrame(
      FrameType.Request,
      0,
      encodeRequest({ op: "incr", path: "hits" }),
      FrameFlags.NoReply,
    );
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.id, 0);
    assert.equal(frame.flags, FrameFlags.NoReply);
    assert.deepEqual(decodeCbor(frame.payload), ["incr", "hits"]);
  });

  it("Vector 8: Error 5 {code: 'WRONGTYPE', message: 'not a list'}", () => {
    const expected = hex(
      "13 00 0005 00000023 a264636f64656957524f4e4754595045676d6573736167656a6e6f742061206c697374",
    );
    const encoded = encodeFrame(FrameType.Error, 5, encodeError("WRONGTYPE", "not a list"));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.type, FrameType.Error);
    assert.equal(frame.id, 5);
    const err = decodeError(frame.payload);
    assert.ok(err instanceof WrongTypeError);
    assert.equal(err.code, "WRONGTYPE");
    assert.equal(err.detail, "not a list");
  });

  it("Vector 9: Request 6 ['watch', 'a']", () => {
    const expected = hex("11 00 0006 00000009 826577617463686161");
    const encoded = encodeFrame(FrameType.Request, 6, encodeRequest({ op: "watch", path: "a" }));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.deepEqual(decodeCbor(frame.payload), ["watch", "a"]);
  });

  it("Vector 10: Response 6 {path: 'a'}", () => {
    const expected = hex("12 00 0006 00000008 a164706174686161");
    const encoded = encodeFrame(FrameType.Response, 6, encodeCbor({ path: "a" }));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.deepEqual(decodeCbor(frame.payload), { path: "a" });
  });

  it("Vector 11: Push 6 watch change", () => {
    const expected = hex(
      "14 00 0006 00000030 a5646b696e64657761746368656576656e74666368616e6765626f7063736574647061746863612e626576616c756501",
    );
    const payloadObj = {
      kind: "watch",
      event: "change",
      op: "set",
      path: "a.b",
      value: 1,
    };
    const encoded = encodeFrame(FrameType.Push, 6, encodeCbor(payloadObj));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.type, FrameType.Push);
    assert.equal(frame.flags, FrameFlags.None);
    assert.equal(frame.id, 6);
    assert.deepEqual(decodeCbor(frame.payload), payloadObj);
  });

  it("Vector 12: Push 6 END_OF_STREAM watch closed lagged", () => {
    const expected = hex(
      "14 08 0006 0000002e a4646b696e64657761746368656576656e7466636c6f7365646470617468616166726561736f6e666c6167676564",
    );
    const payloadObj = {
      kind: "watch",
      event: "closed",
      path: "a",
      reason: "lagged",
    };
    const encoded = encodeFrame(
      FrameType.Push,
      6,
      encodeCbor(payloadObj),
      FrameFlags.EndOfStream,
    );
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    assert.equal(frame.type, FrameType.Push);
    assert.equal(frame.flags, FrameFlags.EndOfStream);
    assert.deepEqual(decodeCbor(frame.payload), payloadObj);
  });

  it("Vector 13: Response 7 Set{'a', 1.5}", () => {
    const expected = hex("12 00 0007 0000000f d90102826161fb3ff8000000000000");
    const encoded = encodeFrame(FrameType.Response, 7, encodeCbor(new Set(["a", 1.5])));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    const decoded = decodeCbor(frame.payload);
    assert.ok(decoded instanceof Set);
    assert.deepEqual(Array.from(decoded), ["a", 1.5]);
  });

  it("Vector 14: Response 8 Time 2026-01-02T03:04:05Z", () => {
    const expected = hex(
      "12 00 0008 00000021 c0781e323032362d30312d30325430333a30343a30352e3030303030303030305a",
    );
    const date = new Date("2026-01-02T03:04:05Z");
    const encoded = encodeFrame(FrameType.Response, 8, encodeCbor(date));
    assert.equal(toHex(encoded), toHex(expected));

    const frame = decodeFrame(expected);
    const decoded = decodeCbor(frame.payload);
    assert.ok(decoded instanceof Date);
    assert.equal(decoded.toISOString(), "2026-01-02T03:04:05.000Z");
  });
});

describe("CBOR edge cases and strict profile validation", () => {
  it("supports int64 extremes, float16/float32/float64, tag 1 epoch, undefined as null, bytes", () => {
    // Int64 min/max round-trip via bigint
    const maxI64 = 9223372036854775807n;
    const minI64 = -9223372036854775808n;
    assert.equal(decodeCbor(encodeCbor(maxI64)), maxI64);
    assert.equal(decodeCbor(encodeCbor(minI64)), minI64);
    assert.equal(decodeCbor(encodeCbor(-1)), -1);
    assert.equal(decodeCbor(encodeCbor(0)), 0);

    // Undefined simple value (0xf7) decodes as null
    assert.equal(decodeCbor(Buffer.from([0xf7])), null);

    // IEEE 754 half-float (0xf9 0x3e 0x00 => 1.5) & single-float (0xfa 0x3f 0xc0 0x00 0x00 => 1.5)
    assert.equal(decodeCbor(hex("f93e00")), 1.5);
    assert.equal(decodeCbor(hex("fa3fc00000")), 1.5);

    // Tag 1 epoch seconds (int and float)
    const epochInt = decodeCbor(hex("c1 1a 69573575")); // 1767323000-ish
    assert.ok(epochInt instanceof Date);
    const epochFloat = decodeCbor(hex("c1 fb 41d955cd5d400000"));
    assert.ok(epochFloat instanceof Date);

    // Binary bytes round-trip
    const raw = Buffer.from([0x50, 0x48, 0x00, 0x00, 0x00, 0x01]);
    const decodedBytes = decodeCbor(encodeCbor(raw));
    assert.ok(decodedBytes instanceof Uint8Array);
    assert.equal(toHex(decodedBytes), toHex(raw));
  });

  it("rejects indefinite lengths, unsupported tags, duplicate map keys, and trailing bytes", () => {
    assert.throws(() => decodeCbor(hex("9fff")), ProtocolError); // indefinite array
    assert.throws(() => decodeCbor(hex("bfff")), ProtocolError); // indefinite map
    assert.throws(() => decodeCbor(hex("d8206161")), ProtocolError); // unsupported tag 32
    assert.throws(() => decodeCbor(hex("0102")), ProtocolError); // trailing byte
    assert.throws(() => decodeCbor(hex("a2616101616102")), ProtocolError); // duplicate key "a"
  });

  it("FrameDecoder handles chunked / coalesced streams cleanly", () => {
    const f1 = encodeFrame(FrameType.Response, 1, encodeCbor("pong"));
    const f2 = encodeFrame(FrameType.Response, 2, encodeCbor(true));
    const combined = Buffer.concat([f1, f2]);

    const decoder = new FrameDecoder();
    const out = [];
    // Feed 1 byte at a time
    for (let i = 0; i < combined.length; i++) {
      out.push(...decoder.push(combined.subarray(i, i + 1)));
    }
    assert.equal(out.length, 2);
    assert.equal(out[0]!.id, 1);
    assert.equal(decodeCbor(out[0]!.payload), "pong");
    assert.equal(out[1]!.id, 2);
    assert.equal(decodeCbor(out[1]!.payload), true);
  });
});

describe("Official Slot Routing (FNV-1a 64-bit) Test Vectors", () => {
  const router = new ShardRouter(256, 1, { sessions: 2 });

  it("matches all 4 official test vectors", () => {
    assert.equal(router.slotFor("counter"), 99);
    assert.equal(router.slotFor("users.42.name"), 51);
    assert.equal(router.slotFor("sessions.s1.user"), 140);
    assert.equal(router.slotFor("sessions.s2"), 165);
  });

  it("returns null (scatter) for root or shallow paths above target depth", () => {
    assert.equal(router.slotFor("."), null);
    assert.equal(router.slotFor(""), null);
    assert.equal(router.slotFor("sessions"), null);
    assert.equal(router.slotFor("*.foo"), null);
  });

  it("extracts leading simple keys before filters, wildcards, and recursive descent", () => {
    assert.deepEqual(extractLeadingKeys("sessions.s1.cart[?(@.qty > 1)].sku"), [
      "sessions",
      "s1",
      "cart",
    ]);
    assert.deepEqual(extractLeadingKeys("a..name"), ["a"]);
    assert.deepEqual(extractLeadingKeys("a.*.b"), ["a"]);
    assert.equal(router.slotFor("sessions.s1.cart[0].sku"), 140);
  });
});

describe("Cluster WriteIds monotonicity & oldest tracking", () => {
  it("increments monotonically and tracks oldest unanswered number", () => {
    const ids = new WriteIds("sess1");
    const w1 = ids.take();
    const w2 = ids.take();
    const w3 = ids.take();

    assert.deepEqual(w1, { session: "sess1", number: 1, oldest: 1 });
    assert.deepEqual(w2, { session: "sess1", number: 2, oldest: 1 });
    assert.deepEqual(w3, { session: "sess1", number: 3, oldest: 1 });
    assert.equal(ids.pendingCount, 3);

    // Answering w2 out-of-order keeps oldest at 1
    ids.answered(w2);
    const w4 = ids.take();
    assert.deepEqual(w4, { session: "sess1", number: 4, oldest: 1 });

    // Answering w1 advances oldest to 3 (since w2 is already answered)
    ids.answered(w1);
    const w5 = ids.take();
    assert.deepEqual(w5, { session: "sess1", number: 5, oldest: 3 });

    // Answering w3, w4, w5 clears pending; next write starts with oldest === number
    ids.answered(w3);
    ids.answered(w4);
    ids.answered(w5);
    assert.equal(ids.pendingCount, 0);

    const w6 = ids.take();
    assert.deepEqual(w6, { session: "sess1", number: 6, oldest: 6 });

    const req = attachWriteId({ op: "set", path: "a", value: 1 }, w6);
    assert.deepEqual(req.opts?.["write_id"], ["sess1", 6, 6]);
  });
});
