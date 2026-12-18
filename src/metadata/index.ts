import { createContextKey, type Context } from "../context/index.js";

export type MetadataInit =
  | Metadata
  | Record<string, string | readonly string[]>
  | Iterable<readonly [string, string]>;

/**
 * Case-insensitive multi-value metadata container matching go-kratos/metadata.
 */
export class Metadata {
  private readonly store = new Map<string, string[]>();

  constructor(initial?: MetadataInit) {
    if (initial == null) {
      return;
    }
    if (initial instanceof Metadata) {
      for (const [k, vals] of initial.entries()) {
        for (const v of vals) {
          this.add(k, v);
        }
      }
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

  get(key: string): string {
    const vals = this.store.get(key.toLowerCase());
    return vals && vals.length > 0 ? vals[0] : "";
  }

  set(key: string, ...values: string[]): void {
    if (!key) {
      return;
    }
    this.store.set(key.toLowerCase(), [...values]);
  }

  add(key: string, value: string): void {
    if (!key) {
      return;
    }
    const lk = key.toLowerCase();
    const existing = this.store.get(lk);
    if (existing) {
      existing.push(value);
    } else {
      this.store.set(lk, [value]);
    }
  }

  values(key: string): string[] {
    const vals = this.store.get(key.toLowerCase());
    return vals ? [...vals] : [];
  }

  delete(key: string): void {
    this.store.delete(key.toLowerCase());
  }

  has(key: string): boolean {
    return this.store.has(key.toLowerCase());
  }

  keys(): string[] {
    return [...this.store.keys()];
  }

  *entries(): IterableIterator<[string, string[]]> {
    for (const [k, vals] of this.store.entries()) {
      yield [k, [...vals]];
    }
  }

  [Symbol.iterator](): IterableIterator<[string, string[]]> {
    return this.entries();
  }

  get size(): number {
    return this.store.size;
  }

  clone(): Metadata {
    return new Metadata(this);
  }

  range(fn: (key: string, values: string[]) => boolean | void): void {
    for (const [k, vals] of this.store.entries()) {
      if (fn(k, [...vals]) === false) {
        break;
      }
    }
  }

  toRecord(): Record<string, string[]> {
    const out: Record<string, string[]> = {};
    for (const [k, vals] of this.store.entries()) {
      out[k] = [...vals];
    }
    return out;
  }
}

export const SERVER_METADATA_KEY = createContextKey<Metadata>("kratos_server_metadata");
export const CLIENT_METADATA_KEY = createContextKey<Metadata>("kratos_client_metadata");

export function fromServerContext(ctx?: Context): Metadata | undefined {
  return SERVER_METADATA_KEY.get(ctx);
}

export function fromClientContext(ctx?: Context): Metadata | undefined {
  return CLIENT_METADATA_KEY.get(ctx);
}

export function withServerContext<R>(md: MetadataInit, fn: () => R): R {
  const normalized = md instanceof Metadata ? md : new Metadata(md);
  return SERVER_METADATA_KEY.run(normalized, fn);
}

export function withClientContext<R>(md: MetadataInit, fn: () => R): R {
  const normalized = md instanceof Metadata ? md : new Metadata(md);
  return CLIENT_METADATA_KEY.run(normalized, fn);
}

/**
 * Merge additional metadata onto any existing client context metadata and execute `fn`.
 */
export function mergeToClientContext<R>(md: MetadataInit, fn: () => R): R {
  const existing = fromClientContext();
  const merged = existing ? existing.clone() : new Metadata();
  const extra = md instanceof Metadata ? md : new Metadata(md);
  for (const [k, vals] of extra.entries()) {
    for (const v of vals) {
      merged.add(k, v);
    }
  }
  return CLIENT_METADATA_KEY.run(merged, fn);
}

/**
 * Append key-value pair(s) onto client context metadata and execute `fn`.
 */
export function appendToClientContext<R>(kvOrKey: MetadataInit | string, valueOrFn: string | (() => R), maybeFn?: () => R): R {
  if (typeof kvOrKey === "string") {
    if (typeof valueOrFn !== "string" || typeof maybeFn !== "function") {
      throw new TypeError("appendToClientContext(key, value, fn) requires a string value and callback fn");
    }
    return mergeToClientContext([[kvOrKey, valueOrFn]], maybeFn);
  }
  if (typeof valueOrFn !== "function") {
    throw new TypeError("appendToClientContext(metadata, fn) requires a callback fn");
  }
  return mergeToClientContext(kvOrKey, valueOrFn);
}
