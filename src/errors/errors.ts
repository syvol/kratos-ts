import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { anyPack, anyUnpack } from "@bufbuild/protobuf/wkt";
import {
  StatusSchema as ErrorsStatusSchema,
  type Status as ErrorsStatus,
} from "../gen/errors/errors_pb.js";
import {
  ErrorInfoSchema,
  type ErrorInfo,
} from "../gen/google/rpc/error_details_pb.js";
import {
  StatusSchema as RpcStatusSchema,
  type Status as RpcStatus,
} from "../gen/google/rpc/status_pb.js";
import { CLIENT_CLOSED, fromGrpcCode, toGrpcCode } from "./status.js";

export { ErrorsStatusSchema, type ErrorsStatus, RpcStatusSchema, type RpcStatus, ErrorInfoSchema, type ErrorInfo };

export const UNKNOWN_CODE = 500;
export const UNKNOWN_REASON = "";
export const SUPPORT_PACKAGE_IS_VERSION_1 = true;

function formatPrintf(fmt: string, args: readonly unknown[]): string {
  if (args.length === 0) {
    return fmt;
  }
  let idx = 0;
  const formatted = fmt.replace(/%([sdj%])/g, (match, spec: string) => {
    if (spec === "%") {
      return "%";
    }
    if (idx >= args.length) {
      return match;
    }
    const arg = args[idx++];
    if (spec === "d") {
      return String(Number(arg));
    }
    if (spec === "j") {
      try {
        return JSON.stringify(arg);
      } catch {
        return String(arg);
      }
    }
    return String(arg);
  });
  if (idx < args.length) {
    return `${formatted} ${args.slice(idx).map(String).join(" ")}`;
  }
  return formatted;
}

function findKratosError(err: unknown): KratosError | null {
  const visited = new Set<unknown>();
  let cur: unknown = err;
  while (cur != null && !visited.has(cur)) {
    visited.add(cur);
    if (cur instanceof KratosError) {
      return cur;
    }
    if (typeof cur === "object" && "cause" in cur) {
      cur = (cur as { cause?: unknown }).cause;
    } else {
      break;
    }
  }
  return null;
}

/**
 * Core Kratos Error shared across HTTP and gRPC transports, wire-compatible with go-kratos v3.
 */
export class KratosError extends globalThis.Error {
  readonly code: number;
  readonly reason: string;
  readonly metadata: Record<string, string>;
  override readonly cause?: unknown;

  constructor(
    code: number,
    reason: string,
    message: string,
    metadata?: Record<string, string>,
    cause?: unknown,
  ) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = "KratosError";
    this.code = Math.trunc(code);
    this.reason = reason;
    this.metadata = metadata ? { ...metadata } : {};
    if (cause !== undefined) {
      this.cause = cause;
    }
    Object.setPrototypeOf(this, new.target.prototype);
  }

  override toString(): string {
    return `error: code = ${this.code} reason = ${this.reason} message = ${this.message} metadata = ${JSON.stringify(this.metadata)} cause = ${String(this.cause ?? null)}`;
  }

  /**
   * Return a cloned KratosError with the given underlying cause.
   */
  withCause(cause: unknown): KratosError {
    return new KratosError(this.code, this.reason, this.message, this.metadata, cause);
  }

  /**
   * Return a cloned KratosError with the given metadata dictionary.
   */
  withMetadata(md: Record<string, string>): KratosError {
    return new KratosError(this.code, this.reason, this.message, { ...md }, this.cause);
  }

  /**
   * Check whether `err` (or anything in its causal chain) matches this error's code and reason.
   */
  is(err: unknown): boolean {
    const se = findKratosError(err);
    if (se === null) {
      return false;
    }
    return se.code === this.code && se.reason === this.reason;
  }

  /**
   * Alias for `is()` matching kratos-py.
   */
  isError(err: unknown): boolean {
    return this.is(err);
  }

  /**
   * Convert this error into an `errors.Status` protobuf message.
   */
  toProto(): ErrorsStatus {
    return create(ErrorsStatusSchema, {
      code: this.code,
      reason: this.reason,
      message: this.message,
      metadata: { ...this.metadata },
    });
  }

  /**
   * Construct a KratosError from an `errors.Status` protobuf message.
   */
  static fromProto(st: ErrorsStatus, httpCode?: number): KratosError {
    const resolvedCode = httpCode !== undefined ? httpCode : (st.code || UNKNOWN_CODE);
    return new KratosError(resolvedCode, st.reason, st.message, { ...st.metadata });
  }

  /**
   * Convert this error into a `google.rpc.Status` carrying a packed `google.rpc.ErrorInfo`.
   */
  toGrpcStatus(): RpcStatus {
    const info = create(ErrorInfoSchema, {
      reason: this.reason,
      metadata: { ...this.metadata },
    });
    return create(RpcStatusSchema, {
      code: toGrpcCode(this.code),
      message: this.message,
      details: [anyPack(ErrorInfoSchema, info)],
    });
  }

  /**
   * Serialize `toGrpcStatus()` as wire bytes suitable for `grpc-status-details-bin`.
   */
  toGrpcStatusBytes(): Uint8Array {
    return toBinary(RpcStatusSchema, this.toGrpcStatus());
  }
}

/**
 * Create a new KratosError.
 */
export function newError(code: number, reason: string, message: string): KratosError {
  return new KratosError(code, reason, message);
}

/**
 * Create a new KratosError with printf-style formatted message (`%s`, `%d`, `%j`, `%%`).
 */
export function newf(code: number, reason: string, fmt: string, ...args: unknown[]): KratosError {
  return new KratosError(code, reason, formatPrintf(fmt, args));
}

/**
 * Deep clone a KratosError.
 */
export function clone(err: KratosError | null | undefined): KratosError | null {
  if (err == null) {
    return null;
  }
  return new KratosError(err.code, err.reason, err.message, { ...err.metadata }, err.cause);
}

interface GrpcServiceErrorLike {
  code: number;
  details?: string;
  message?: string;
  metadata?: {
    get?(key: string): unknown[];
  };
}

function isGrpcServiceErrorLike(err: unknown): err is GrpcServiceErrorLike {
  if (typeof err !== "object" || err === null) {
    return false;
  }
  const obj = err as Record<string, unknown>;
  if (typeof obj.code !== "number" || !Number.isInteger(obj.code) || obj.code < 0 || obj.code > 16) {
    return false;
  }
  return typeof obj.details === "string" || typeof (obj.metadata as { get?: unknown } | undefined)?.get === "function";
}

function extractRpcStatusFromGrpcError(err: GrpcServiceErrorLike): RpcStatus | null {
  const getter = err.metadata?.get;
  if (typeof getter !== "function") {
    return null;
  }
  try {
    const vals = getter.call(err.metadata, "grpc-status-details-bin");
    if (!Array.isArray(vals) || vals.length === 0) {
      return null;
    }
    const raw = vals[0];
    if (raw instanceof Uint8Array) {
      return fromBinary(RpcStatusSchema, raw);
    }
  } catch {
    // Ignore malformed status details and fall back to status code/message
  }
  return null;
}

/**
 * Convert any thrown value (KratosError chains, `@grpc/grpc-js` ServiceError, Abort/TimeoutError, or plain Error)
 * into a KratosError.
 */
export function fromError(err: unknown): KratosError | null {
  if (err == null) {
    return null;
  }

  const found = findKratosError(err);
  if (found !== null) {
    return found;
  }

  if (isGrpcServiceErrorLike(err)) {
    const httpCode = fromGrpcCode(err.code);
    let message = err.details ?? err.message ?? "";
    const rpcStatus = extractRpcStatusFromGrpcError(err);
    if (rpcStatus !== null) {
      for (const detail of rpcStatus.details) {
        const info = anyUnpack(detail, ErrorInfoSchema);
        if (info !== undefined) {
          return new KratosError(
            httpCode,
            info.reason,
            rpcStatus.message || message,
            { ...info.metadata },
            err,
          );
        }
      }
      if (rpcStatus.message) {
        message = rpcStatus.message;
      }
    }
    return new KratosError(httpCode, UNKNOWN_REASON, message, {}, err);
  }

  if (err instanceof globalThis.Error) {
    if (err.name === "TimeoutError") {
      return new KratosError(504, "GATEWAY_TIMEOUT", err.message, {}, err);
    }
    if (err.name === "AbortError") {
      return new KratosError(CLIENT_CLOSED, "CLIENT_CLOSED", err.message, {}, err);
    }
    return new KratosError(UNKNOWN_CODE, UNKNOWN_REASON, err.message, {}, err);
  }

  return new KratosError(UNKNOWN_CODE, UNKNOWN_REASON, String(err), {}, err);
}

/**
 * Return the HTTP status code for `err` (200 if null/undefined).
 */
export function code(err: unknown): number {
  if (err == null) {
    return 200;
  }
  const se = fromError(err);
  return se ? se.code : UNKNOWN_CODE;
}

/**
 * Return the Kratos error reason string for `err` ("" if null/undefined).
 */
export function reason(err: unknown): string {
  if (err == null) {
    return UNKNOWN_REASON;
  }
  const se = fromError(err);
  return se ? se.reason : UNKNOWN_REASON;
}
