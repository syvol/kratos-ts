import type { Middleware } from "./base.js";

/**
 * Operation-based middleware Matcher supporting default, exact, and longest-prefix `*` matching,
 * matching go-kratos/internal/matcher/middleware.go.
 */
export class Matcher {
  private readonly defaults: Middleware[] = [];
  private readonly prefixes: string[] = [];
  private readonly matches = new Map<string, Middleware[]>();

  use(...ms: Middleware[]): void {
    this.defaults.push(...ms);
  }

  add(selector: string, ...ms: Middleware[]): void {
    if (selector.endsWith("*")) {
      const prefix = selector.slice(0, -1);
      if (!this.prefixes.includes(prefix)) {
        this.prefixes.push(prefix);
        this.prefixes.sort((a, b) => b.length - a.length);
      }
      const list = this.matches.get(prefix) ?? [];
      list.push(...ms);
      this.matches.set(prefix, list);
    } else {
      const list = this.matches.get(selector) ?? [];
      list.push(...ms);
      this.matches.set(selector, list);
    }
  }

  match(operation: string): Middleware[] {
    const out: Middleware[] = [...this.defaults];
    const exact = this.matches.get(operation);
    if (exact !== undefined) {
      out.push(...exact);
      return out;
    }
    for (const prefix of this.prefixes) {
      if (operation.startsWith(prefix)) {
        out.push(...(this.matches.get(prefix) ?? []));
        return out;
      }
    }
    return out;
  }
}
