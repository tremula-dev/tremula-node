import { Buffer } from "node:buffer";
import type { TremulaArray, TremulaMap, TremulaSet, TremulaValue } from "./cbor.js";
import { ValidationError, type ValidationIssue } from "./errors.js";

export { ValidationError, type ValidationIssue };

// ---------------------------------------------------------------------------
// Standard Schema v1 & Duck-Typed Schema Interfaces (zero dependencies)
// ---------------------------------------------------------------------------

export interface StandardSchemaV1PathSegment {
  readonly key: PropertyKey;
}

export interface StandardSchemaV1Issue {
  readonly message: string;
  readonly path?: ReadonlyArray<PropertyKey | StandardSchemaV1PathSegment> | undefined;
}

export interface StandardSchemaV1SuccessResult<Output> {
  readonly value: Output;
  readonly issues?: undefined;
}

export interface StandardSchemaV1FailureResult {
  readonly issues: ReadonlyArray<StandardSchemaV1Issue>;
}

export type StandardSchemaV1Result<Output> =
  | StandardSchemaV1SuccessResult<Output>
  | StandardSchemaV1FailureResult;

export interface StandardSchemaV1Types<Input = unknown, Output = Input> {
  readonly input: Input;
  readonly output: Output;
}

export interface StandardSchemaV1Props<Input = unknown, Output = Input> {
  readonly version: 1;
  readonly vendor: string;
  readonly validate: (
    value: unknown,
  ) => StandardSchemaV1Result<Output> | Promise<StandardSchemaV1Result<Output>>;
  readonly types?: StandardSchemaV1Types<Input, Output> | undefined;
}

/**
 * Standard Schema v1 interface (supported natively by Zod 3.24+, Valibot 1.0+, ArkType 2.0+, etc.).
 */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly "~standard": StandardSchemaV1Props<Input, Output>;
}

/**
 * Duck-typed schema interface compatible with Zod (`schema.parse(input)`).
 */
export interface ParseSchema<T> {
  parse(input: unknown): T;
}

// ---------------------------------------------------------------------------
// Codec & Model Interfaces
// ---------------------------------------------------------------------------

/**
 * Bidirectional codec between a TypeScript domain type and a Tremula wire value.
 */
export interface Codec<TOutput, TInput = TOutput> {
  readonly _output?: TOutput;
  readonly _input?: (value: TInput) => void;
  fromValue(raw: unknown, path?: string): TOutput;
  toValue(value: TInput, path?: string): TremulaValue;
}

/**
 * Read-only decoder codec accepted by `getAs`.
 */
export interface DecoderCodec<T> {
  fromValue(raw: unknown, path?: string): T;
}

/**
 * Any schema or codec accepted by `getAs`.
 */
export type DecodeSchema<T> =
  | DecoderCodec<T>
  | StandardSchemaV1<unknown, T>
  | ParseSchema<T>;

/**
 * Any schema or codec accepted by `setAs` / `mergeAs`.
 */
export type SchemaLike<T, TInput = T> =
  | Codec<T, TInput>
  | StandardSchemaV1<unknown, T>
  | ParseSchema<T>;

export interface FieldOptions<T> {
  default?: T | (() => T);
}

export interface FieldCodec<
  TOutput,
  TInput = TOutput,
  TOptional extends boolean = false,
  THasDefault extends boolean = false,
> extends Codec<TOutput, TInput> {
  readonly wireName?: string;
  readonly isOptional: TOptional;
  readonly hasDefault: THasDefault;
  readonly getDefault?: () => TOutput;
  readonly innerModel?: ModelCodec<any, any>;

  fromValue(raw: unknown, path?: string): TOutput;
  toValue(value: TInput, path?: string): TremulaValue;

  optional(): FieldCodec<TOutput | undefined, TInput | undefined, true, false>;
  optional(
    defaultValue: TOutput | (() => TOutput),
  ): FieldCodec<TOutput, TInput | undefined, false, true>;
  default(
    defaultValue: TOutput | (() => TOutput),
  ): FieldCodec<TOutput, TInput | undefined, false, true>;
  nullable(): FieldCodec<TOutput | null, TInput | null, false, false>;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyFieldCodec = FieldCodec<any, any, boolean, boolean>;
export type ModelFields = Record<string, AnyFieldCodec>;

export type Prettify<T> = { [K in keyof T]: T[K] } & {};

type OptionalOutputKeys<F extends ModelFields> = {
  [K in keyof F]: F[K] extends FieldCodec<any, any, true, any> ? K : never;
}[keyof F];

type RequiredOutputKeys<F extends ModelFields> = Exclude<keyof F, OptionalOutputKeys<F>>;

type OptionalInputKeys<F extends ModelFields> = {
  [K in keyof F]: F[K] extends FieldCodec<any, any, true, any>
    ? K
    : F[K] extends FieldCodec<any, any, any, true>
      ? K
      : never;
}[keyof F];

type RequiredInputKeys<F extends ModelFields> = Exclude<keyof F, OptionalInputKeys<F>>;

type ExtractFieldOutput<C> = C extends FieldCodec<infer O, any, any, any> ? O : never;
type ExtractFieldInput<C> = C extends FieldCodec<any, infer I, any, any> ? I : never;

export type InferFieldsOutput<F extends ModelFields> = Prettify<
  { [K in RequiredOutputKeys<F>]: ExtractFieldOutput<F[K]> } & {
    [K in OptionalOutputKeys<F>]?: Exclude<ExtractFieldOutput<F[K]>, undefined>;
  }
>;

export type InferFieldsInput<F extends ModelFields> = Prettify<
  { [K in RequiredInputKeys<F>]: ExtractFieldInput<F[K]> } & {
    [K in OptionalInputKeys<F>]?: Exclude<ExtractFieldInput<F[K]>, undefined>;
  }
>;

/**
 * Infers the hydrated TypeScript output type from a `defineModel(...)`, `FieldCodec`,
 * `StandardSchemaV1`, or Zod-like `ParseSchema`.
 */
export type InferModel<T> =
  T extends Codec<infer O, any>
    ? O
    : T extends StandardSchemaV1<any, infer O>
      ? O
      : T extends ParseSchema<infer O>
        ? O
        : never;

/**
 * Infers the accepted input type (with defaulted fields optional) from a model or codec.
 */
export type InferModelInput<T> =
  T extends Codec<any, infer I>
    ? I
    : T extends StandardSchemaV1<infer I, any>
      ? I
      : T extends ParseSchema<infer O>
        ? O
        : never;

const MODEL_CODEC_BRAND = Symbol.for("@tremula/client.ModelCodec");

/**
 * A declarative object model codec produced by `defineModel(...)`.
 */
export interface ModelCodec<
  TOutput,
  TInput = TOutput,
  TFields extends ModelFields = ModelFields,
> extends FieldCodec<TOutput, TInput, false, false> {
  readonly [MODEL_CODEC_BRAND]: true;
  readonly fields: TFields;
  fromValue(raw: unknown, path?: string): TOutput;
  toValue(value: TInput, path?: string): TremulaMap;
  toPartialValue(value: Partial<TInput>, path?: string): TremulaMap;
}

export function isModelCodec(value: unknown): value is ModelCodec<any, any> {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[MODEL_CODEC_BRAND] === true
  );
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);

function describeType(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "undefined";
  if (Array.isArray(value)) return "array";
  if (value instanceof Date) return "Date";
  if (value instanceof Set) return "Set";
  if (value instanceof Uint8Array) return "Uint8Array";
  return typeof value;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  if (
    Array.isArray(value) ||
    value instanceof Date ||
    value instanceof Set ||
    value instanceof Map ||
    value instanceof Uint8Array ||
    value instanceof RegExp
  ) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function joinPath(base: string | undefined, segment: string): string {
  if (!base) return segment;
  if (segment.startsWith("[")) return `${base}${segment}`;
  return `${base}.${segment}`;
}

function fail(path: string | undefined, message: string): never {
  const fullMessage = path ? `Validation failed at "${path}": ${message}` : `Validation failed: ${message}`;
  throw new ValidationError(fullMessage, { path, issues: [{ path, message }] });
}

function cloneDefaultValue<T>(def: T | (() => T)): T {
  if (typeof def === "function") {
    return (def as () => T)();
  }
  if (def instanceof Set) {
    return new Set(def) as unknown as T;
  }
  if (Array.isArray(def)) {
    return def.slice() as unknown as T;
  }
  if (def instanceof Date) {
    return new Date(def.getTime()) as unknown as T;
  }
  if (def instanceof Uint8Array) {
    return new Uint8Array(def) as unknown as T;
  }
  if (isPlainObject(def)) {
    return { ...def } as unknown as T;
  }
  return def;
}

function makeFieldCodec<
  TOutput,
  TInput = TOutput,
  TOptional extends boolean = false,
  THasDefault extends boolean = false,
>(config: {
  fromValue: (raw: unknown, path?: string) => TOutput;
  toValue: (value: TInput, path?: string) => TremulaValue;
  wireName?: string;
  isOptional: TOptional;
  hasDefault: THasDefault;
  getDefault?: () => TOutput;
  innerModel?: ModelCodec<any, any>;
}): FieldCodec<TOutput, TInput, TOptional, THasDefault> {
  const codec: FieldCodec<TOutput, TInput, TOptional, THasDefault> = {
    wireName: config.wireName,
    isOptional: config.isOptional,
    hasDefault: config.hasDefault,
    getDefault: config.getDefault,
    innerModel: config.innerModel,
    fromValue: config.fromValue,
    toValue: config.toValue,

    optional(
      defaultValue?: TOutput | (() => TOutput),
    ): any {
      if (arguments.length >= 1) {
        return wrapDefault(codec, defaultValue as TOutput | (() => TOutput));
      }
      return wrapOptional(codec);
    },

    default(defaultValue: TOutput | (() => TOutput)) {
      return wrapDefault(codec, defaultValue);
    },

    nullable() {
      return wrapNullable(codec);
    },
  };
  return codec;
}

function wrapOptional<TOutput, TInput>(
  inner: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<TOutput | undefined, TInput | undefined, true, false> {
  return makeFieldCodec<TOutput | undefined, TInput | undefined, true, false>({
    wireName: inner.wireName,
    isOptional: true,
    hasDefault: false,
    innerModel: isModelCodec(inner) ? inner : inner.innerModel,
    fromValue(raw, path) {
      if (raw === undefined || raw === null) return undefined;
      return inner.fromValue(raw, path);
    },
    toValue(value, path) {
      if (value === undefined) return null;
      return inner.toValue(value, path);
    },
  });
}

function wrapDefault<TOutput, TInput>(
  inner: FieldCodec<TOutput, TInput, any, any>,
  defaultValue: TOutput | (() => TOutput),
): FieldCodec<TOutput, TInput | undefined, false, true> {
  const getDefault = () => cloneDefaultValue(defaultValue);
  return makeFieldCodec<TOutput, TInput | undefined, false, true>({
    wireName: inner.wireName,
    isOptional: false,
    hasDefault: true,
    getDefault,
    innerModel: isModelCodec(inner) ? inner : inner.innerModel,
    fromValue(raw, path) {
      if (raw === undefined || raw === null) return getDefault();
      return inner.fromValue(raw, path);
    },
    toValue(value, path) {
      if (value === undefined) {
        return inner.toValue(getDefault() as unknown as TInput, path);
      }
      return inner.toValue(value, path);
    },
  });
}

function wrapNullable<TOutput, TInput>(
  inner: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<TOutput | null, TInput | null, false, false> {
  return makeFieldCodec<TOutput | null, TInput | null, false, false>({
    wireName: inner.wireName,
    isOptional: false,
    hasDefault: false,
    innerModel: isModelCodec(inner) ? inner : inner.innerModel,
    fromValue(raw, path) {
      if (raw === null) return null;
      return inner.fromValue(raw, path);
    },
    toValue(value, path) {
      if (value === null) return null;
      return inner.toValue(value, path);
    },
  });
}

function applyFieldOptions<TOutput, TInput>(
  base: FieldCodec<TOutput, TInput, false, false>,
  opts?: FieldOptions<TOutput>,
): FieldCodec<TOutput, TInput, false, false> | FieldCodec<TOutput, TInput | undefined, false, true> {
  if (opts && "default" in opts && opts.default !== undefined) {
    return wrapDefault(base, opts.default);
  }
  return base;
}

// ---------------------------------------------------------------------------
// Field Helpers (`t.*`)
// ---------------------------------------------------------------------------

function createStringCodec(): FieldCodec<string, string, false, false>;
function createStringCodec(
  opts: FieldOptions<string> & { default: string | (() => string) },
): FieldCodec<string, string | undefined, false, true>;
function createStringCodec(opts?: FieldOptions<string>): AnyFieldCodec {
  const base = makeFieldCodec<string>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw !== "string") {
        fail(path, `expected string, got ${describeType(raw)}`);
      }
      return raw;
    },
    toValue(value, path) {
      if (typeof value !== "string") {
        fail(path, `expected string, got ${describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createIntCodec(): FieldCodec<number, number, false, false>;
function createIntCodec(
  opts: FieldOptions<number> & { default: number | (() => number) },
): FieldCodec<number, number | undefined, false, true>;
function createIntCodec(opts?: FieldOptions<number>): AnyFieldCodec {
  const base = makeFieldCodec<number>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw === "number") {
        if (!Number.isInteger(raw)) {
          fail(path, `expected integer, got float ${raw}`);
        }
        return raw;
      }
      if (typeof raw === "bigint") {
        if (raw < MIN_SAFE_BIGINT || raw > MAX_SAFE_BIGINT) {
          fail(path, `integer ${raw.toString()} exceeds safe JS number range (use t.bigint())`);
        }
        return Number(raw);
      }
      fail(path, `expected integer, got ${describeType(raw)}`);
    },
    toValue(value, path) {
      if (typeof value !== "number" || !Number.isInteger(value)) {
        fail(path, `expected integer, got ${typeof value === "number" ? value : describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createBigIntCodec(): FieldCodec<bigint, bigint, false, false>;
function createBigIntCodec(
  opts: FieldOptions<bigint> & { default: bigint | (() => bigint) },
): FieldCodec<bigint, bigint | undefined, false, true>;
function createBigIntCodec(opts?: FieldOptions<bigint>): AnyFieldCodec {
  const base = makeFieldCodec<bigint>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw === "bigint") return raw;
      if (typeof raw === "number" && Number.isInteger(raw)) return BigInt(raw);
      fail(path, `expected bigint/integer, got ${describeType(raw)}`);
    },
    toValue(value, path) {
      if (typeof value !== "bigint") {
        fail(path, `expected bigint, got ${describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createFloatCodec(): FieldCodec<number, number, false, false>;
function createFloatCodec(
  opts: FieldOptions<number> & { default: number | (() => number) },
): FieldCodec<number, number | undefined, false, true>;
function createFloatCodec(opts?: FieldOptions<number>): AnyFieldCodec {
  const base = makeFieldCodec<number>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw !== "number" || !Number.isFinite(raw)) {
        fail(path, `expected finite number, got ${typeof raw === "number" ? raw : describeType(raw)}`);
      }
      return raw;
    },
    toValue(value, path) {
      if (typeof value !== "number" || !Number.isFinite(value)) {
        fail(path, `expected finite number, got ${typeof value === "number" ? value : describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createBoolCodec(): FieldCodec<boolean, boolean, false, false>;
function createBoolCodec(
  opts: FieldOptions<boolean> & { default: boolean | (() => boolean) },
): FieldCodec<boolean, boolean | undefined, false, true>;
function createBoolCodec(opts?: FieldOptions<boolean>): AnyFieldCodec {
  const base = makeFieldCodec<boolean>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw !== "boolean") {
        fail(path, `expected boolean, got ${describeType(raw)}`);
      }
      return raw;
    },
    toValue(value, path) {
      if (typeof value !== "boolean") {
        fail(path, `expected boolean, got ${describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createBytesCodec(): FieldCodec<Uint8Array, Uint8Array, false, false>;
function createBytesCodec(
  opts: FieldOptions<Uint8Array> & { default: Uint8Array | (() => Uint8Array) },
): FieldCodec<Uint8Array, Uint8Array | undefined, false, true>;
function createBytesCodec(opts?: FieldOptions<Uint8Array>): AnyFieldCodec {
  const base = makeFieldCodec<Uint8Array>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (!(raw instanceof Uint8Array)) {
        fail(path, `expected Uint8Array/bytes, got ${describeType(raw)}`);
      }
      // Normalize Node Buffer to exact Uint8Array prototype (zero-copy view) for strict equality
      return Buffer.isBuffer(raw)
        ? new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
        : raw;
    },
    toValue(value, path) {
      if (!(value instanceof Uint8Array)) {
        fail(path, `expected Uint8Array/bytes, got ${describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createDateCodec(): FieldCodec<Date, Date, false, false>;
function createDateCodec(
  opts: FieldOptions<Date> & { default: Date | (() => Date) },
): FieldCodec<Date, Date | undefined, false, true>;
function createDateCodec(opts?: FieldOptions<Date>): AnyFieldCodec {
  const base = makeFieldCodec<Date>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (raw instanceof Date) {
        if (Number.isNaN(raw.getTime())) {
          fail(path, "expected valid Date, got Invalid Date");
        }
        return raw;
      }
      if (typeof raw === "string") {
        const ms = Date.parse(raw);
        if (Number.isNaN(ms)) {
          fail(path, `expected valid ISO/RFC3339 date string, got ${JSON.stringify(raw)}`);
        }
        return new Date(ms);
      }
      fail(path, `expected Date or date string, got ${describeType(raw)}`);
    },
    toValue(value, path) {
      if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
        fail(path, `expected valid Date, got ${describeType(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createSetCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<Set<TOutput>, Set<TInput>, false, false>;
function createSetCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts: FieldOptions<Set<TOutput>> & { default: Set<TOutput> | (() => Set<TOutput>) },
): FieldCodec<Set<TOutput>, Set<TInput> | undefined, false, true>;
function createSetCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts?: FieldOptions<Set<TOutput>>,
): AnyFieldCodec {
  const base = makeFieldCodec<Set<TOutput>, Set<TInput>>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (!(raw instanceof Set) && !Array.isArray(raw)) {
        fail(path, `expected Set or Array, got ${describeType(raw)}`);
      }
      const out = new Set<TOutput>();
      let idx = 0;
      for (const el of raw) {
        out.add(item.fromValue(el, joinPath(path, `[${idx}]`)));
        idx++;
      }
      return out;
    },
    toValue(value, path) {
      if (!(value instanceof Set)) {
        fail(path, `expected Set, got ${describeType(value)}`);
      }
      const out: TremulaSet = new Set<TremulaValue>();
      let idx = 0;
      for (const el of value) {
        out.add(item.toValue(el, joinPath(path, `[${idx}]`)));
        idx++;
      }
      return out;
    },
  });
  return applyFieldOptions(base, opts);
}

function createArrayCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<TOutput[], TInput[], false, false>;
function createArrayCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts: FieldOptions<TOutput[]> & { default: TOutput[] | (() => TOutput[]) },
): FieldCodec<TOutput[], TInput[] | undefined, false, true>;
function createArrayCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts?: FieldOptions<TOutput[]>,
): AnyFieldCodec {
  const base = makeFieldCodec<TOutput[], TInput[]>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (!Array.isArray(raw)) {
        fail(path, `expected Array, got ${describeType(raw)}`);
      }
      const out: TOutput[] = new Array(raw.length);
      for (let i = 0; i < raw.length; i++) {
        out[i] = item.fromValue(raw[i], joinPath(path, `[${i}]`));
      }
      return out;
    },
    toValue(value, path) {
      if (!Array.isArray(value)) {
        fail(path, `expected Array, got ${describeType(value)}`);
      }
      const out: TremulaArray = new Array(value.length);
      for (let i = 0; i < value.length; i++) {
        out[i] = item.toValue(value[i]!, joinPath(path, `[${i}]`));
      }
      return out;
    },
  });
  return applyFieldOptions(base, opts);
}

function createRecordCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<Record<string, TOutput>, Record<string, TInput>, false, false>;
function createRecordCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts: FieldOptions<Record<string, TOutput>> & {
    default: Record<string, TOutput> | (() => Record<string, TOutput>);
  },
): FieldCodec<Record<string, TOutput>, Record<string, TInput> | undefined, false, true>;
function createRecordCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  opts?: FieldOptions<Record<string, TOutput>>,
): AnyFieldCodec {
  const base = makeFieldCodec<Record<string, TOutput>, Record<string, TInput>>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (!isPlainObject(raw)) {
        fail(path, `expected object/map, got ${describeType(raw)}`);
      }
      const out: Record<string, TOutput> = {};
      for (const [k, v] of Object.entries(raw)) {
        out[k] = item.fromValue(v, joinPath(path, k));
      }
      return out;
    },
    toValue(value, path) {
      if (!isPlainObject(value)) {
        fail(path, `expected object/map, got ${describeType(value)}`);
      }
      const out: TremulaMap = {};
      for (const [k, v] of Object.entries(value)) {
        if (v !== undefined) {
          out[k] = item.toValue(v as TInput, joinPath(path, k));
        }
      }
      return out;
    },
  });
  return applyFieldOptions(base, opts);
}

function createOptionalCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<TOutput | undefined, TInput | undefined, true, false>;
function createOptionalCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  defaultValue: TOutput | (() => TOutput),
): FieldCodec<TOutput, TInput | undefined, false, true>;
function createOptionalCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  defaultValue?: TOutput | (() => TOutput),
): AnyFieldCodec {
  if (arguments.length >= 2) {
    return wrapDefault(item, defaultValue as TOutput | (() => TOutput));
  }
  return wrapOptional(item);
}

function createDefaultCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
  defaultValue: TOutput | (() => TOutput),
): FieldCodec<TOutput, TInput | undefined, false, true> {
  return wrapDefault(item, defaultValue);
}

function createNullableCodec<TOutput, TInput>(
  item: FieldCodec<TOutput, TInput, any, any>,
): FieldCodec<TOutput | null, TInput | null, false, false> {
  return wrapNullable(item);
}

function createFieldRenamedCodec<
  TOutput,
  TInput,
  TOptional extends boolean,
  THasDefault extends boolean,
>(
  wireName: string,
  codec: FieldCodec<TOutput, TInput, TOptional, THasDefault>,
): FieldCodec<TOutput, TInput, TOptional, THasDefault>;
function createFieldRenamedCodec<TOutput, TInput>(
  wireName: string,
  codec: FieldCodec<TOutput, TInput, any, any>,
  opts: FieldOptions<TOutput> & { default: TOutput | (() => TOutput) },
): FieldCodec<TOutput, TInput | undefined, false, true>;
function createFieldRenamedCodec<
  TOutput,
  TInput,
  TOptional extends boolean,
  THasDefault extends boolean,
>(
  wireName: string,
  codec: FieldCodec<TOutput, TInput, TOptional, THasDefault>,
  opts?: FieldOptions<TOutput>,
): AnyFieldCodec {
  const renamed = makeFieldCodec<TOutput, TInput, TOptional, THasDefault>({
    wireName,
    isOptional: codec.isOptional,
    hasDefault: codec.hasDefault,
    getDefault: codec.getDefault,
    innerModel: isModelCodec(codec) ? codec : codec.innerModel,
    fromValue: (raw, path) => codec.fromValue(raw, path),
    toValue: (value, path) => codec.toValue(value, path),
  });
  if (opts && "default" in opts && opts.default !== undefined) {
    return wrapDefault(renamed, opts.default);
  }
  return renamed;
}

function createEnumCodec<const TValues extends readonly [string, ...string[]]>(
  values: TValues,
): FieldCodec<TValues[number], TValues[number], false, false>;
function createEnumCodec<const TValues extends readonly [string, ...string[]]>(
  values: TValues,
  opts: FieldOptions<TValues[number]> & {
    default: TValues[number] | (() => TValues[number]);
  },
): FieldCodec<TValues[number], TValues[number] | undefined, false, true>;
function createEnumCodec<const TValues extends readonly [string, ...string[]]>(
  values: TValues,
  opts?: FieldOptions<TValues[number]>,
): AnyFieldCodec {
  const allowed = new Set<string>(values);
  const label = values.map((v) => JSON.stringify(v)).join(" | ");
  const base = makeFieldCodec<TValues[number]>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      if (typeof raw !== "string" || !allowed.has(raw)) {
        fail(path, `expected one of ${label}, got ${JSON.stringify(raw)}`);
      }
      return raw as TValues[number];
    },
    toValue(value, path) {
      if (typeof value !== "string" || !allowed.has(value)) {
        fail(path, `expected one of ${label}, got ${JSON.stringify(value)}`);
      }
      return value;
    },
  });
  return applyFieldOptions(base, opts);
}

function createAnyCodec(): FieldCodec<TremulaValue, TremulaValue, false, false> {
  return makeFieldCodec<TremulaValue>({
    isOptional: false,
    hasDefault: false,
    fromValue(raw, path) {
      return toTremulaValue(raw, path);
    },
    toValue(value, path) {
      return toTremulaValue(value, path);
    },
  });
}

// ---------------------------------------------------------------------------
// Declarative Model Builder (`defineModel`)
// ---------------------------------------------------------------------------

/**
 * Defines a declarative, bidirectionally typed Tremula object model with
 * runtime validation, field renaming, defaults, nested models, and native
 * `Date` / `Set` / `Uint8Array` hydration.
 */
export function defineModel<const F extends ModelFields>(
  fields: F,
): ModelCodec<InferFieldsOutput<F>, InferFieldsInput<F>, F> {
  const entries = Object.entries(fields);

  const fromValue = (raw: unknown, path?: string): InferFieldsOutput<F> => {
    if (!isPlainObject(raw)) {
      fail(path, `expected object/map, got ${describeType(raw)}`);
    }
    const out: Record<string, unknown> = {};
    for (const [propName, fieldCodec] of entries) {
      const wireKey = fieldCodec.wireName ?? propName;
      const fieldPath = joinPath(path, propName);
      const hasWire = Object.prototype.hasOwnProperty.call(raw, wireKey);
      const rawVal = hasWire ? raw[wireKey] : undefined;

      if (
        !hasWire ||
        rawVal === undefined ||
        (rawVal === null && (fieldCodec.hasDefault || fieldCodec.isOptional))
      ) {
        if (fieldCodec.hasDefault && fieldCodec.getDefault) {
          out[propName] = fieldCodec.getDefault();
        } else if (fieldCodec.isOptional) {
          // Omit optional property when absent or null on the wire
        } else {
          const wireHint = wireKey !== propName ? ` (wire key "${wireKey}")` : "";
          fail(fieldPath, `missing required field "${propName}"${wireHint}`);
        }
      } else {
        out[propName] = fieldCodec.fromValue(rawVal, fieldPath);
      }
    }
    return out as InferFieldsOutput<F>;
  };

  const toValue = (value: InferFieldsInput<F>, path?: string): TremulaMap => {
    if (!isPlainObject(value)) {
      fail(path, `expected object, got ${describeType(value)}`);
    }
    const out: TremulaMap = {};
    for (const [propName, fieldCodec] of entries) {
      const wireKey = fieldCodec.wireName ?? propName;
      const fieldPath = joinPath(path, propName);
      const propVal = (value as Record<string, unknown>)[propName];

      if (propVal === undefined) {
        if (fieldCodec.hasDefault && fieldCodec.getDefault) {
          const defVal = fieldCodec.getDefault();
          out[wireKey] = fieldCodec.toValue(defVal, fieldPath);
        } else if (fieldCodec.isOptional) {
          // Omit optional field on the wire
        } else {
          fail(fieldPath, `missing required field "${propName}"`);
        }
      } else {
        out[wireKey] = fieldCodec.toValue(propVal, fieldPath);
      }
    }
    return out;
  };

  const toPartialValue = (value: Partial<InferFieldsInput<F>>, path?: string): TremulaMap => {
    if (!isPlainObject(value)) {
      fail(path, `expected object, got ${describeType(value)}`);
    }
    const out: TremulaMap = {};
    for (const [propName, fieldCodec] of entries) {
      if (!Object.prototype.hasOwnProperty.call(value, propName)) continue;
      const propVal = (value as Record<string, unknown>)[propName];
      if (propVal === undefined) continue;

      const wireKey = fieldCodec.wireName ?? propName;
      const fieldPath = joinPath(path, propName);
      const nestedModel = isModelCodec(fieldCodec) ? fieldCodec : fieldCodec.innerModel;

      if (nestedModel && isPlainObject(propVal)) {
        out[wireKey] = nestedModel.toPartialValue(propVal, fieldPath);
      } else {
        out[wireKey] = fieldCodec.toValue(propVal, fieldPath);
      }
    }
    return out;
  };

  const base = makeFieldCodec<InferFieldsOutput<F>, InferFieldsInput<F>, false, false>({
    isOptional: false,
    hasDefault: false,
    fromValue,
    toValue,
  });

  const model: ModelCodec<InferFieldsOutput<F>, InferFieldsInput<F>, F> = {
    ...base,
    [MODEL_CODEC_BRAND]: true,
    fields,
    fromValue,
    toValue,
    toPartialValue,
    optional(defaultValue?: InferFieldsOutput<F> | (() => InferFieldsOutput<F>)): any {
      if (arguments.length >= 1) {
        return wrapDefault(model, defaultValue as InferFieldsOutput<F> | (() => InferFieldsOutput<F>));
      }
      return wrapOptional(model);
    },
    default(defaultValue: InferFieldsOutput<F> | (() => InferFieldsOutput<F>)) {
      return wrapDefault(model, defaultValue);
    },
    nullable() {
      return wrapNullable(model);
    },
  };

  return model;
}

/**
 * Field helper namespace for `defineModel(...)`.
 */
export const t = {
  string: createStringCodec,
  int: createIntCodec,
  bigint: createBigIntCodec,
  float: createFloatCodec,
  bool: createBoolCodec,
  bytes: createBytesCodec,
  date: createDateCodec,
  set: createSetCodec,
  array: createArrayCodec,
  record: createRecordCodec,
  optional: createOptionalCodec,
  default: createDefaultCodec,
  nullable: createNullableCodec,
  field: createFieldRenamedCodec,
  enum: createEnumCodec,
  any: createAnyCodec,
  model: defineModel,
} as const;

// ---------------------------------------------------------------------------
// Standard Schema & Zod / ParseSchema Adapters
// ---------------------------------------------------------------------------

function isDecoderCodec<T>(schema: unknown): schema is DecoderCodec<T> {
  return (
    typeof schema === "object" &&
    schema !== null &&
    "fromValue" in schema &&
    typeof (schema as DecoderCodec<T>).fromValue === "function"
  );
}

function isEncoderCodec<T, TInput>(schema: unknown): schema is Codec<T, TInput> {
  return (
    typeof schema === "object" &&
    schema !== null &&
    "toValue" in schema &&
    typeof (schema as Codec<T, TInput>).toValue === "function"
  );
}

function isStandardSchema<T>(schema: unknown): schema is StandardSchemaV1<unknown, T> {
  return (
    typeof schema === "object" &&
    schema !== null &&
    "~standard" in schema &&
    typeof (schema as StandardSchemaV1<unknown, T>)["~standard"] === "object" &&
    (schema as StandardSchemaV1<unknown, T>)["~standard"] !== null &&
    typeof (schema as StandardSchemaV1<unknown, T>)["~standard"].validate === "function"
  );
}

function isParseSchema<T>(schema: unknown): schema is ParseSchema<T> {
  return (
    typeof schema === "object" &&
    schema !== null &&
    "parse" in schema &&
    typeof (schema as ParseSchema<T>).parse === "function"
  );
}

function formatStandardPath(
  path: ReadonlyArray<PropertyKey | StandardSchemaV1PathSegment> | undefined,
): string | undefined {
  if (!path || path.length === 0) return undefined;
  return path
    .map((seg) =>
      typeof seg === "object" && seg !== null && "key" in seg
        ? String(seg.key)
        : String(seg),
    )
    .join(".");
}

function standardFailureToError(issues: ReadonlyArray<StandardSchemaV1Issue>): ValidationError {
  const mapped: ValidationIssue[] = issues.map((issue) => {
    const p = formatStandardPath(issue.path);
    return p !== undefined ? { path: p, message: issue.message } : { message: issue.message };
  });
  const first = mapped[0];
  const summary =
    mapped.length === 0
      ? "Validation failed"
      : mapped
          .map((i) => (i.path ? `"${i.path}": ${i.message}` : i.message))
          .join("; ");
  return new ValidationError(`Validation failed: ${summary}`, {
    path: first?.path,
    issues: mapped,
  });
}

function wrapExternalParseError(err: unknown): ValidationError {
  if (err instanceof ValidationError) return err;
  const message = err instanceof Error ? err.message : String(err);
  return new ValidationError(`Validation failed: ${message}`, { cause: err });
}

/**
 * Converts a validated JavaScript value into a CBOR-encodable `TremulaValue`.
 */
export function toTremulaValue(value: unknown, path?: string): TremulaValue {
  if (value === null) return null;
  switch (typeof value) {
    case "boolean":
    case "number":
    case "bigint":
    case "string":
      return value;
    case "object":
      break;
    default:
      fail(path, `unsupported Tremula wire value type: ${describeType(value)}`);
  }

  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      fail(path, "cannot encode Invalid Date");
    }
    return value;
  }
  if (Array.isArray(value)) {
    const out: TremulaArray = new Array(value.length);
    for (let i = 0; i < value.length; i++) {
      out[i] = toTremulaValue(value[i], joinPath(path, `[${i}]`));
    }
    return out;
  }
  if (value instanceof Set) {
    const out: TremulaSet = new Set<TremulaValue>();
    let idx = 0;
    for (const item of value) {
      out.add(toTremulaValue(item, joinPath(path, `[${idx}]`)));
      idx++;
    }
    return out;
  }
  if (isPlainObject(value)) {
    const out: TremulaMap = {};
    for (const [k, v] of Object.entries(value)) {
      if (v !== undefined) {
        out[k] = toTremulaValue(v, joinPath(path, k));
      }
    }
    return out;
  }
  fail(path, `unsupported Tremula wire value type: ${describeType(value)}`);
}

/**
 * Synchronously validates/hydrates `raw` using a Tremula `Codec`/`ModelCodec`,
 * a synchronous Standard Schema v1, or a Zod-like `{ parse }` schema.
 */
export function decodeWithSchema<T>(schema: DecodeSchema<T>, raw: unknown): T {
  if (isDecoderCodec<T>(schema)) {
    return schema.fromValue(raw);
  }
  if (isStandardSchema<T>(schema)) {
    const res = schema["~standard"].validate(raw);
    if (res instanceof Promise) {
      throw new ValidationError(
        "Asynchronous Standard Schema validation is not supported synchronously; use decodeWithSchemaAsync() or client.getAs()",
      );
    }
    if (res.issues) {
      throw standardFailureToError(res.issues);
    }
    return res.value;
  }
  if (isParseSchema<T>(schema)) {
    try {
      return schema.parse(raw);
    } catch (err) {
      throw wrapExternalParseError(err);
    }
  }
  throw new ValidationError(
    "Invalid schema: expected a defineModel/Codec, Standard Schema (~standard), or { parse() } schema",
  );
}

/**
 * Asynchronously validates/hydrates `raw` using a Tremula `Codec`/`ModelCodec`,
 * a sync or async Standard Schema v1, or a Zod-like `{ parse }` schema.
 */
export async function decodeWithSchemaAsync<T>(
  schema: DecodeSchema<T>,
  raw: unknown,
): Promise<T> {
  if (isDecoderCodec<T>(schema)) {
    return schema.fromValue(raw);
  }
  if (isStandardSchema<T>(schema)) {
    const res = await schema["~standard"].validate(raw);
    if (res.issues) {
      throw standardFailureToError(res.issues);
    }
    return res.value;
  }
  if (isParseSchema<T>(schema)) {
    try {
      return schema.parse(raw);
    } catch (err) {
      throw wrapExternalParseError(err);
    }
  }
  throw new ValidationError(
    "Invalid schema: expected a defineModel/Codec, Standard Schema (~standard), or { parse() } schema",
  );
}

/**
 * Validates and encodes `value` to a `TremulaValue` using a `Codec`/`ModelCodec`,
 * Standard Schema v1, or Zod-like `{ parse }` schema.
 */
export async function encodeWithSchemaAsync<T, TInput = T>(
  schema: SchemaLike<T, TInput>,
  value: TInput,
): Promise<TremulaValue> {
  if (isEncoderCodec<T, TInput>(schema)) {
    return schema.toValue(value);
  }
  if (isStandardSchema<T>(schema)) {
    const res = await schema["~standard"].validate(value);
    if (res.issues) {
      throw standardFailureToError(res.issues);
    }
    return toTremulaValue(res.value);
  }
  if (isParseSchema<T>(schema)) {
    let parsed: T;
    try {
      parsed = schema.parse(value);
    } catch (err) {
      throw wrapExternalParseError(err);
    }
    return toTremulaValue(parsed);
  }
  throw new ValidationError(
    "Invalid schema: expected a defineModel/Codec, Standard Schema (~standard), or { parse() } schema",
  );
}
