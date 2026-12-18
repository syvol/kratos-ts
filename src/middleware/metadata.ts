import * as mdPkg from "../metadata/index.js";
import * as transport from "../transport/index.js";
import type { Handler, Middleware } from "./base.js";

/**
 * Matches Go `net/url.PathEscape` safe character set for path segments:
 * unreserved (`A-Za-z0-9-_.~`) + sub-delims (`$&+,:;=@`).
 */
const utf8Encoder = new TextEncoder();

function isGoPathEscapeSafeByte(b: number): boolean {
  // A-Z (65-90), a-z (97-122), 0-9 (48-57)
  if (
    (b >= 0x41 && b <= 0x5a) ||
    (b >= 0x61 && b <= 0x7a) ||
    (b >= 0x30 && b <= 0x39)
  ) {
    return true;
  }
  // - _ . ~ $ & + , : ; = @
  switch (b) {
    case 0x2d: // -
    case 0x5f: // _
    case 0x2e: // .
    case 0x7e: // ~
    case 0x24: // $
    case 0x26: // &
    case 0x2b: // +
    case 0x2c: // ,
    case 0x3a: // :
    case 0x3b: // ;
    case 0x3d: // =
    case 0x40: // @
      return true;
    default:
      return false;
  }
}

/**
 * Return `true` if `value` contains `%`, control chars (`< 0x20`), or non-ASCII bytes (`> 0x7e`).
 */
export function needsEscape(value: string): boolean {
  const bytes = utf8Encoder.encode(value);
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (b === 0x25 || b < 0x20 || b > 0x7e) {
      return true;
    }
  }
  return false;
}

/**
 * Percent-encode non-header-safe metadata values matching Go `net/url.PathEscape`.
 */
export function encodeValue(value: string): string {
  if (!needsEscape(value)) {
    return value;
  }
  const bytes = utf8Encoder.encode(value);
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    if (isGoPathEscapeSafeByte(b)) {
      out += String.fromCharCode(b);
    } else {
      out += "%" + b.toString(16).toUpperCase().padStart(2, "0");
    }
  }
  return out;
}

/**
 * Reverse `encodeValue`; values without `%` are returned untouched.
 */
export function decodeValue(value: string): string {
  if (!value.includes("%")) {
    return value;
  }
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function hasPrefix(key: string, prefixes: readonly string[]): boolean {
  const lk = key.toLowerCase();
  return prefixes.some((p) => lk.startsWith(p));
}

export interface MetadataMiddlewareOptions {
  constants?: mdPkg.MetadataInit;
  prefixes?: readonly string[];
}

/**
 * Client-side metadata propagation middleware.
 * Propagates constants, explicit client context metadata, and `x-md-global-*` server context metadata.
 */
export function client(options?: MetadataMiddlewareOptions): Middleware {
  const constMd = options?.constants ? new mdPkg.Metadata(options.constants) : new mdPkg.Metadata();
  const normPrefixes = (options?.prefixes ?? ["x-md-global-"]).map((p) => p.toLowerCase());

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const tr = transport.fromClientContext();
      if (!tr) {
        return handler(req);
      }

      const header = tr.requestHeader;
      // 1. Constant metadata (e.g. x-md-local-*)
      for (const [k, vals] of constMd.entries()) {
        for (const v of vals) {
          header.add(k, encodeValue(v));
        }
      }

      // 2. Explicit client context metadata
      const clientMd = mdPkg.fromClientContext();
      if (clientMd) {
        for (const [k, vals] of clientMd.entries()) {
          for (const v of vals) {
            header.add(k, encodeValue(v));
          }
        }
      }

      // 3. Propagated server context metadata (x-md-global-*)
      const serverMd = mdPkg.fromServerContext();
      if (serverMd) {
        for (const [k, vals] of serverMd.entries()) {
          if (hasPrefix(k, normPrefixes)) {
            for (const v of vals) {
              header.add(k, encodeValue(v));
            }
          }
        }
      }

      return handler(req);
    };
  };
}

/**
 * Server-side metadata extraction middleware.
 */
export function server(options?: MetadataMiddlewareOptions): Middleware {
  const constMd = options?.constants ? new mdPkg.Metadata(options.constants) : new mdPkg.Metadata();
  const normPrefixes = (options?.prefixes ?? ["x-md-"]).map((p) => p.toLowerCase());

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const tr = transport.fromServerContext();
      if (!tr) {
        return handler(req);
      }

      const md = constMd.clone();
      const header = tr.requestHeader;
      for (const k of header.keys()) {
        if (hasPrefix(k, normPrefixes)) {
          for (const v of header.values(k)) {
            md.add(k, decodeValue(v));
          }
        }
      }

      return mdPkg.withServerContext(md, () => handler(req));
    };
  };
}
