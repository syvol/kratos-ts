import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Immutable key-value context bag propagated across async boundaries via AsyncLocalStorage.
 */
export class Context {
  private readonly store: ReadonlyMap<symbol, unknown>;

  constructor(initial?: ReadonlyMap<symbol, unknown>) {
    this.store = initial ? new Map(initial) : new Map();
  }

  get<T>(key: ContextKey<T>): T | undefined {
    return this.store.get(key.id) as T | undefined;
  }

  with<T>(key: ContextKey<T>, value: T): Context {
    const next = new Map(this.store);
    next.set(key.id, value);
    return new Context(next);
  }

  withEntries(entries: Iterable<[symbol, unknown]>): Context {
    const next = new Map(this.store);
    for (const [k, v] of entries) {
      next.set(k, v);
    }
    return new Context(next);
  }
}

export interface ContextKey<T> {
  readonly id: symbol;
  readonly description: string;
  get(ctx?: Context): T | undefined;
  run<R>(value: T, fn: () => R): R;
}

const EMPTY_CONTEXT = new Context();
const storage = new AsyncLocalStorage<Context>();

/**
 * Return the active Context for the current async execution chain.
 */
export function currentContext(): Context {
  return storage.getStore() ?? EMPTY_CONTEXT;
}

/**
 * Run `fn` with the given Context bound in AsyncLocalStorage.
 */
export function runWithContext<R>(ctx: Context, fn: () => R): R {
  return storage.run(ctx, fn);
}

/**
 * Derive a child Context with a single key-value entry and run `fn` inside it.
 */
export function withContextValue<V, R>(key: ContextKey<V>, value: V, fn: () => R): R {
  const next = currentContext().with(key, value);
  return storage.run(next, fn);
}

/**
 * Derive a child Context with multiple entries and run `fn` inside it.
 */
export function withContextValues<R>(entries: Iterable<[symbol, unknown]>, fn: () => R): R {
  const next = currentContext().withEntries(entries);
  return storage.run(next, fn);
}

/**
 * Create a typed ContextKey slot.
 */
export function createContextKey<T>(description: string): ContextKey<T> {
  const id = Symbol(description);
  const key: ContextKey<T> = {
    id,
    description,
    get(ctx?: Context): T | undefined {
      return (ctx ?? currentContext()).get(key);
    },
    run<R>(value: T, fn: () => R): R {
      return withContextValue(key, value, fn);
    },
  };
  return key;
}
