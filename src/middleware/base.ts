/**
 * Core Kratos middleware chain abstractions matching go-kratos/middleware.
 */

export type Handler<Req = unknown, Reply = unknown> = (req: Req) => Promise<Reply>;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type Middleware = (next: Handler<any, any>) => Handler<any, any>;

/**
 * Compose middlewares into a single Middleware executing left-to-right on request entry
 * and right-to-left on response return.
 */
export function chain(...middlewares: Middleware[]): Middleware {
  return (next: Handler): Handler => {
    let h = next;
    for (let i = middlewares.length - 1; i >= 0; i--) {
      h = middlewares[i](h);
    }
    return h;
  };
}
