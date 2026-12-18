import * as transport from "../transport/index.js";
import { chain, type Handler, type Middleware } from "./base.js";

export type MatchFunc = (operation: string) => boolean;

/**
 * Builder that conditionally applies middlewares based on transport operation.
 */
export class SelectorBuilder {
  private readonly middlewares: Middleware[];
  private prefixes: string[] = [];
  private regexes: Array<string | RegExp> = [];
  private paths: string[] = [];
  private matchFn?: MatchFunc;
  private compiled: RegExp[] = [];

  constructor(
    private readonly isClient: boolean,
    ...middlewares: Middleware[]
  ) {
    this.middlewares = middlewares;
  }

  prefix(...prefixes: string[]): this {
    this.prefixes = [...prefixes];
    return this;
  }

  regex(...patterns: Array<string | RegExp>): this {
    this.regexes = [...patterns];
    return this;
  }

  path(...paths: string[]): this {
    this.paths = [...paths];
    return this;
  }

  match(fn: MatchFunc): this {
    this.matchFn = fn;
    return this;
  }

  private matches(): boolean {
    const tr = this.isClient ? transport.fromClientContext() : transport.fromServerContext();
    if (!tr) {
      return false;
    }
    const op = tr.operation;
    for (const p of this.prefixes) {
      if (op.startsWith(p)) {
        return true;
      }
    }
    for (const r of this.compiled) {
      if (r.test(op)) {
        return true;
      }
    }
    for (const p of this.paths) {
      if (op === p) {
        return true;
      }
    }
    if (this.matchFn && this.matchFn(op)) {
      return true;
    }
    return false;
  }

  build(): Middleware {
    this.compiled = this.regexes.map((pat) => {
      if (pat instanceof RegExp) {
        return pat;
      }
      // Match full operation string (matching Go/Python fullmatch behavior)
      const anchored = `^(?:${pat})$`;
      return new RegExp(anchored);
    });
    const ms = this.middlewares;
    return (handler: Handler): Handler => {
      const wrapped = chain(...ms)(handler);
      return async (req: unknown): Promise<unknown> => {
        if (!this.matches()) {
          return handler(req);
        }
        return wrapped(req);
      };
    };
  }
}

export function client(...middlewares: Middleware[]): SelectorBuilder {
  return new SelectorBuilder(true, ...middlewares);
}

export function server(...middlewares: Middleware[]): SelectorBuilder {
  return new SelectorBuilder(false, ...middlewares);
}

export const Client = client;
export const Server = server;
