/**
 * Base error class for all errors raised by the Tremula client.
 */
export class TremulaError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

/**
 * Error returned by a Tremula server in an Error frame.
 */
export class ClientError extends TremulaError {
  readonly code: string;
  readonly detail: string;

  constructor(code: string, detail: string) {
    super(`${code} ${detail}`);
    this.code = code;
    this.detail = detail;
  }
}

/**
 * Alias for `ClientError`.
 */
export { ClientError as ServerError };

/**
 * Raised when the value at a path has the wrong type for the requested operation (`WRONGTYPE`).
 */
export class WrongTypeError extends ClientError {
  constructor(detail: string) {
    super("WRONGTYPE", detail);
  }
}

/**
 * Raised when a path expression is malformed or disallowed for the operation (`INVALIDPATH`).
 */
export class InvalidPathError extends ClientError {
  constructor(detail: string) {
    super("INVALIDPATH", detail);
  }
}

/**
 * Raised when the server has reached its configured memory limit (`OOM`).
 */
export class OutOfMemoryError extends ClientError {
  constructor(detail = "OOM command not allowed when used memory > 'maxmemory'") {
    super("OOM", detail);
  }
}

/**
 * Raised when wire framing or CBOR payload decoding fails.
 */
export class ProtocolError extends TremulaError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

/**
 * Raised when a request could not be written because the connection was already closed,
 * guaranteeing that the request could not have had any effect.
 */
export class NotSentError extends TremulaError {
  constructor(message = "Connection closed") {
    super(message);
  }
}

/**
 * Raised when an underlying connection or socket I/O error occurs.
 */
export class ConnectionError extends TremulaError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

export interface ValidationIssue {
  readonly path?: string;
  readonly message: string;
}

/**
 * Raised when object mapping, hydration, or schema validation fails.
 */
export class ValidationError extends TremulaError {
  readonly path: string | undefined;
  readonly issues: ReadonlyArray<ValidationIssue>;

  constructor(
    message: string,
    options?: ErrorOptions & { path?: string; issues?: ReadonlyArray<ValidationIssue> },
  ) {
    super(message, options);
    this.path = options?.path;
    this.issues = options?.issues ?? [
      options?.path !== undefined ? { path: options.path, message } : { message },
    ];
  }
}

/**
 * Constructs the most specific `ClientError` subclass for a server error code.
 */
export function createClientError(code: string, detail: string): ClientError {
  switch (code) {
    case "WRONGTYPE":
      return new WrongTypeError(detail);
    case "INVALIDPATH":
      return new InvalidPathError(detail);
    case "OOM":
      return new OutOfMemoryError(detail);
    default:
      return new ClientError(code, detail);
  }
}
