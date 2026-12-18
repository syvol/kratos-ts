import * as errors from "../errors/index.js";
import type { Handler, Middleware } from "./base.js";

export type RecoveryHandler = (req: unknown, err: unknown) => unknown | Promise<unknown>;

export interface RecoveryOptions {
  handler?: RecoveryHandler;
}

export const ERR_UNKNOWN_REQUEST = errors.internalServer("UNKNOWN", "unknown request error");

function makeRecovery(options?: RecoveryOptions): Middleware {
  const customHandler = options?.handler;
  return (next: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      try {
        return await next(req);
      } catch (err) {
        if (err instanceof errors.KratosError) {
          throw err;
        }
        if (customHandler) {
          const recovered = await customHandler(req, err);
          if (recovered instanceof globalThis.Error) {
            throw recovered;
          }
          return recovered;
        }
        const msg = err instanceof globalThis.Error ? err.message : String(err);
        throw errors.internalServer("RECOVERY", msg).withCause(err);
      }
    };
  };
}

export function client(options?: RecoveryOptions): Middleware {
  return makeRecovery(options);
}

export function server(options?: RecoveryOptions): Middleware {
  return makeRecovery(options);
}
