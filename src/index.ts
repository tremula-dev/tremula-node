export {
  TremulaError,
  ClientError,
  ServerError,
  WrongTypeError,
  InvalidPathError,
  OutOfMemoryError,
  ProtocolError,
  NotSentError,
  ConnectionError,
  createClientError,
} from "./errors.js";

export {
  CborWriter,
  MAX_CBOR_DEPTH,
  encodeCbor,
  decodeCbor,
  encodeRequest,
  requestToArray,
  encodeError,
  decodeError,
  type TremulaValue,
  type TremulaArray,
  type TremulaMap,
  type TremulaSet,
  type WireRequest,
} from "./cbor.js";

export {
  PROTOCOL_VERSION,
  HEADER_SIZE,
  MAX_FRAME_BYTES,
  CONNECTION_ID,
  FrameType,
  FrameFlags,
  encodeHeader,
  encodeFrame,
  decodeHeader,
  decodeFrame,
  FrameDecoder,
  type FrameHeader,
  type Frame,
} from "./frame.js";

export {
  DEFAULT_SLOT_COUNT,
  extractLeadingKeys,
  fnv1aSlot,
  ShardRouter,
  type RouteResult,
} from "./router.js";

export { Subscription, type TremulaEvent } from "./subscription.js";

export {
  TremulaOperations,
  type PathArg,
  type ReadConsistency,
  type WriteConsistency,
  type ReadOptions,
  type WriteOptions,
  type SetOptions,
  type MergeOptions,
  type ExpireOptions,
  type BatchGuard,
  type BatchOptions,
  type ListMutationOptions,
  type ZSetRankOptions,
  type ZSetRangeOptions,
  type ZSetRangeByScoreOptions,
  type StreamAddOptions,
  type StreamRangeOptions,
  type StreamTrimOptions,
  type StreamGroupCreateOptions,
  type StreamGroupReadOptions,
  type StreamGroupPendingOptions,
  type BloomAddOptions,
  type TsAddOptions,
  type TsRangeOptions,
  type TsAggregateOptions,
  type BitCountOptions,
  type IndexQueryOptions,
} from "./operations.js";

export {
  DEFAULT_HOST,
  DEFAULT_PORT,
  Client,
  TremulaClient,
  type ClientOptions,
  type CallOptions,
} from "./client.js";

export {
  WRITE_OPS,
  isWriteOp,
  WriteIds,
  attachWriteId,
  ClusterClient,
  type WriteId,
  type SeedAddress,
  type ClusterClientOptions,
  type NodeInfo,
} from "./cluster-client.js";
