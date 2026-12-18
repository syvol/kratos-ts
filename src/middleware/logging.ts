import * as errors from "../errors/index.js";
import * as transport from "../transport/index.js";
import type { Handler, Middleware } from "./base.js";

export interface Redacter {
  redact(): string;
}

export interface LogRecord {
  kind: "client" | "server";
  component: string;
  operation: string;
  args: string;
  code: number;
  reason: string;
  latencyMs: number;
  error?: unknown;
}

export interface Logger {
  info(message: string, fields: LogRecord): void;
  error(message: string, fields: LogRecord): void;
}

const defaultLogger: Logger = {
  info(message: string, fields: LogRecord): void {
    console.info(message, fields);
  },
  error(message: string, fields: LogRecord): void {
    console.error(message, fields);
  },
};

function isRedacter(v: unknown): v is Redacter {
  return typeof v === "object" && v !== null && typeof (v as Redacter).redact === "function";
}

function extractArgs(req: unknown): string {
  if (isRedacter(req)) {
    return req.redact();
  }
  if (req === null || req === undefined) {
    return "";
  }
  if (typeof req === "string") {
    return req;
  }
  try {
    return JSON.stringify(req, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
  } catch {
    return String(req);
  }
}

export interface LoggingOptions {
  logger?: Logger;
}

function makeLogging(isClient: boolean, options?: LoggingOptions): Middleware {
  const log = options?.logger ?? defaultLogger;
  const role: "client" | "server" = isClient ? "client" : "server";

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const startNs = process.hrtime.bigint();
      const tr = isClient ? transport.fromClientContext() : transport.fromServerContext();
      const component = tr ? tr.kind : "";
      const operation = tr ? tr.operation : "";

      let caught: unknown = undefined;
      let hasError = false;
      try {
        return await handler(req);
      } catch (err) {
        caught = err;
        hasError = true;
        throw err;
      } finally {
        const latencyMs = Number(process.hrtime.bigint() - startNs) / 1_000_000;
        const se = hasError ? errors.fromError(caught) : null;
        const statusCode = se ? se.code : 200;
        const errReason = se ? se.reason : "";
        const argsStr = extractArgs(req);
        const record: LogRecord = {
          kind: role,
          component,
          operation,
          args: argsStr,
          code: statusCode,
          reason: errReason,
          latencyMs,
          ...(hasError ? { error: caught } : {}),
        };
        if (hasError) {
          log.error(
            `${role} request component=${component} operation=${operation} code=${statusCode} reason=${errReason} latency=${latencyMs.toFixed(3)}ms`,
            record,
          );
        } else {
          log.info(
            `${role} request component=${component} operation=${operation} code=${statusCode} latency=${latencyMs.toFixed(3)}ms`,
            record,
          );
        }
      }
    };
  };
}

export function client(options?: LoggingOptions): Middleware {
  return makeLogging(true, options);
}

export function server(options?: LoggingOptions): Middleware {
  return makeLogging(false, options);
}
