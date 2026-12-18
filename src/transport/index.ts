import os from "node:os";
import { createContextKey, type Context } from "../context/index.js";

export const Kind = {
  GRPC: "grpc",
  HTTP: "http",
} as const;

export type Kind = (typeof Kind)[keyof typeof Kind];

export interface Server {
  start(): Promise<void>;
  stop(): Promise<void>;
  waitStarted?(): Promise<void>;
}

export interface Endpointer {
  endpoint(): string | Promise<string>;
}

export type HeaderInitInput =
  | Header
  | Headers
  | Record<string, string | readonly string[]>
  | Iterable<readonly [string, string]>;

/**
 * Case-insensitive multi-value transport header carrier preserving original key casing.
 */
export class Header {
  private readonly store = new Map<string, [string, string[]]>();

  constructor(initial?: HeaderInitInput) {
    if (initial == null) {
      return;
    }
    if (initial instanceof Header) {
      for (const [k, vals] of initial.entries()) {
        for (const v of vals) {
          this.add(k, v);
        }
      }
    } else if (typeof Headers !== "undefined" && initial instanceof Headers) {
      initial.forEach((v, k) => {
        this.add(k, v);
      });
    } else if (Symbol.iterator in Object(initial)) {
      for (const [k, v] of initial as Iterable<readonly [string, string]>) {
        this.add(k, v);
      }
    } else {
      for (const [k, valOrList] of Object.entries(initial)) {
        if (typeof valOrList === "string") {
          this.add(k, valOrList);
        } else if (Array.isArray(valOrList)) {
          for (const v of valOrList) {
            this.add(k, v);
          }
        }
      }
    }
  }

  static fromHeaders(headers: Headers): Header {
    return new Header(headers);
  }

  get(key: string): string {
    const entry = this.store.get(key.toLowerCase());
    return entry && entry[1].length > 0 ? entry[1][0] : "";
  }

  set(key: string, value: string): void {
    if (!key) {
      return;
    }
    this.store.set(key.toLowerCase(), [key, [value]]);
  }

  add(key: string, value: string): void {
    if (!key) {
      return;
    }
    const lk = key.toLowerCase();
    const existing = this.store.get(lk);
    if (existing) {
      existing[1].push(value);
    } else {
      this.store.set(lk, [key, [value]]);
    }
  }

  delete(key: string): void {
    this.store.delete(key.toLowerCase());
  }

  has(key: string): boolean {
    return this.store.has(key.toLowerCase());
  }

  clear(): void {
    this.store.clear();
  }

  keys(): string[] {
    return [...this.store.values()].map(([origK]) => origK);
  }

  values(key: string): string[] {
    const entry = this.store.get(key.toLowerCase());
    return entry ? [...entry[1]] : [];
  }

  *entries(): IterableIterator<[string, string[]]> {
    for (const [origK, vals] of this.store.values()) {
      yield [origK, [...vals]];
    }
  }

  [Symbol.iterator](): IterableIterator<[string, string[]]> {
    return this.entries();
  }

  get size(): number {
    return this.store.size;
  }

  clone(): Header {
    return new Header(this);
  }

  toHeaders(): Headers {
    const out = new Headers();
    for (const [origK, vals] of this.store.values()) {
      for (const v of vals) {
        out.append(origK, v);
      }
    }
    return out;
  }

  toTupleList(): Array<[string, string]> {
    const out: Array<[string, string]> = [];
    for (const [origK, vals] of this.store.values()) {
      for (const v of vals) {
        out.push([origK, v]);
      }
    }
    return out;
  }

  toNodeHeadersRecord(): Record<string, string | string[]> {
    const out: Record<string, string | string[]> = {};
    for (const [origK, vals] of this.store.values()) {
      out[origK] = vals.length === 1 ? vals[0] : [...vals];
    }
    return out;
  }

  toGrpcMetadataEntries(): Array<[string, string]> {
    const out: Array<[string, string]> = [];
    for (const [lk, [, vals]] of this.store.entries()) {
      for (const v of vals) {
        out.push([lk, v]);
      }
    }
    return out;
  }
}

/**
 * Transport context value interface shared by HTTP and gRPC.
 */
export interface Transporter {
  readonly kind: Kind;
  readonly endpoint: string;
  readonly operation: string;
  readonly requestHeader: Header;
  readonly replyHeader: Header;
}

export const SERVER_TRANSPORT_KEY = createContextKey<Transporter>("kratos_server_transport");
export const CLIENT_TRANSPORT_KEY = createContextKey<Transporter>("kratos_client_transport");

export function fromServerContext(ctx?: Context): Transporter | undefined {
  return SERVER_TRANSPORT_KEY.get(ctx);
}

export function fromClientContext(ctx?: Context): Transporter | undefined {
  return CLIENT_TRANSPORT_KEY.get(ctx);
}

export function withServerTransport<R>(tr: Transporter, fn: () => R): R {
  return SERVER_TRANSPORT_KEY.run(tr, fn);
}

export function withClientTransport<R>(tr: Transporter, fn: () => R): R {
  return CLIENT_TRANSPORT_KEY.run(tr, fn);
}

/**
 * Parse `[host]:port`, `host:port`, or `:port` into `[bindHost, port]`.
 */
export function parseHostPort(address: string): [string, number] {
  const raw = address.trim();
  if (!raw) {
    return ["0.0.0.0", 0];
  }
  if (raw.startsWith("[")) {
    const endBracket = raw.indexOf("]");
    if (endBracket === -1) {
      throw new Error(`invalid IPv6 address: ${JSON.stringify(address)}`);
    }
    const host = raw.slice(1, endBracket);
    const rest = raw.slice(endBracket + 1);
    if (!rest.startsWith(":")) {
      throw new Error(`missing port in address: ${JSON.stringify(address)}`);
    }
    return [host || "::", Number.parseInt(rest.slice(1), 10)];
  }
  const idx = raw.lastIndexOf(":");
  if (idx === -1) {
    throw new Error(`missing port in address: ${JSON.stringify(address)}`);
  }
  const host = raw.slice(0, idx);
  const port = Number.parseInt(raw.slice(idx + 1), 10);
  return [host || "0.0.0.0", port];
}

function detectLocalIp(): string {
  const ifaces = os.networkInterfaces();
  for (const entries of Object.values(ifaces)) {
    if (!entries) {
      continue;
    }
    for (const iface of entries) {
      if (iface.family === "IPv4" && !iface.internal) {
        return iface.address;
      }
    }
  }
  return "127.0.0.1";
}

/**
 * Resolve an advertizable `host:port` from bind address and actual bound port.
 */
export function extractHostPort(address: string, actualPort: number): string {
  let [host] = parseHostPort(address);
  if (host === "" || host === "0.0.0.0" || host === "::") {
    host = detectLocalIp();
  }
  if (host.includes(":") && !host.startsWith("[")) {
    return `[${host}]:${actualPort}`;
  }
  return `${host}:${actualPort}`;
}
