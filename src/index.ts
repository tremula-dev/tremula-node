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
  ValidationError,
  createClientError,
  type ValidationIssue,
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
  t,
  defineModel,
  isModelCodec,
  toTremulaValue,
  decodeWithSchema,
  decodeWithSchemaAsync,
  encodeWithSchemaAsync,
  type Codec,
  type DecoderCodec,
  type DecodeSchema,
  type SchemaLike,
  type FieldOptions,
  type FieldCodec,
  type AnyFieldCodec,
  type ModelFields,
  type ModelCodec,
  type InferModel,
  type InferModelInput,
  type InferFieldsOutput,
  type InferFieldsInput,
  type Prettify,
  type ParseSchema,
  type StandardSchemaV1,
  type StandardSchemaV1Props,
  type StandardSchemaV1Types,
  type StandardSchemaV1Result,
  type StandardSchemaV1SuccessResult,
  type StandardSchemaV1FailureResult,
  type StandardSchemaV1Issue,
  type StandardSchemaV1PathSegment,
} from "./mapper.js";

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
  type CallMethodOptions,
  type PluginAttachOptions,
  type PluginRollBackOptions,
} from "./operations.js";

export { ConnectionOperations } from "./connection-operations.js";

export {
  IdentifiedClient,
  IdentifiedClusterClient,
  type IdentityValue,
} from "./identified-client.js";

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
