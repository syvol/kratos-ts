import type { Context } from "./context.js";
import type { FilterFunc, Server } from "./server.js";

export type RouteHandler = (ctx: Context) => Promise<void>;

export interface RouteInfo {
  readonly method: string;
  readonly path: string;
}

const TEMPLATE_TOKEN_RE = /\{([^{}]+)\}/g;

function escapeRegex(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function joinRoutePath(prefix: string, relativePath: string): string {
  const p1 = prefix.trim();
  const p2 = relativePath.trim();
  let joined: string;
  if (!p1 || p1 === "/") {
    joined = p2;
  } else if (!p2 || p2 === "/") {
    joined = p1;
  } else {
    joined = `${p1.replace(/\/+$/, "")}/${p2.replace(/^\/+/, "")}`;
  }
  if (!joined.startsWith("/")) {
    joined = `/${joined}`;
  }
  while (joined.includes("//")) {
    joined = joined.replaceAll("//", "/");
  }
  return joined;
}

function patternToRegex(pattern: string): string {
  return pattern
    .split("/")
    .map((seg) => {
      if (seg === "*") {
        return "[^/]+";
      }
      if (seg === "**") {
        return ".*";
      }
      return escapeRegex(seg);
    })
    .join("/");
}

function safeDecodeURIComponent(s: string): string {
  if (!s.includes("%")) {
    return s;
  }
  try {
    return decodeURIComponent(s);
  } catch {
    return s;
  }
}

export interface CompiledPathTemplate {
  regex: RegExp;
  varNames: string[];
  literalScore: number;
}

/**
 * Compile a Kratos / Google HTTP path template into a RegExp and ordered variable names.
 *
 * Supports:
 *   - `/v1/items/{id}`
 *   - `/v1/users/{user.id}`
 *   - `/v1/books/{name=shelves/*\/books/*}`
 *   - `/v1/files/{filepath=**}`
 *   - `/v1/orders/{id:[0-9]+}`
 */
export function compilePathTemplate(
  template: string,
  options?: { strictSlash?: boolean },
): CompiledPathTemplate {
  const strictSlash = options?.strictSlash ?? true;
  let norm = template.startsWith("/") ? template : `/${template}`;
  if (norm.length > 1 && norm.endsWith("/")) {
    norm = norm.slice(0, -1);
  }

  const varNames: string[] = [];
  const regexParts: string[] = ["^"];
  let pos = 0;
  let literalScore = 0;

  TEMPLATE_TOKEN_RE.lastIndex = 0;
  for (const match of norm.matchAll(TEMPLATE_TOKEN_RE)) {
    const start = match.index!;
    const lit = norm.slice(pos, start);
    if (lit) {
      regexParts.push(escapeRegex(lit));
      literalScore += lit.length;
    }

    const expr = match[1].trim();
    let varName: string;
    let segRe: string;
    const eqIdx = expr.indexOf("=");
    const colonIdx = expr.indexOf(":");
    if (eqIdx !== -1) {
      varName = expr.slice(0, eqIdx).trim();
      segRe = patternToRegex(expr.slice(eqIdx + 1).trim());
    } else if (colonIdx !== -1) {
      varName = expr.slice(0, colonIdx).trim();
      segRe = expr.slice(colonIdx + 1).trim();
    } else {
      varName = expr;
      segRe = "[^/]+";
    }

    varNames.push(varName);
    // Use indexed capture group so dotted names like `user.id` work cleanly in JS RegExp
    regexParts.push(`(${segRe})`);
    pos = start + match[0].length;
  }

  const tail = norm.slice(pos);
  if (tail) {
    regexParts.push(escapeRegex(tail));
    literalScore += tail.length;
  }

  if (strictSlash && norm !== "/") {
    regexParts.push("/?$");
  } else {
    regexParts.push("$");
  }

  return {
    regex: new RegExp(regexParts.join("")),
    varNames,
    literalScore,
  };
}

export interface RouteEntry {
  method: string;
  pathTemplate: string;
  regex: RegExp;
  varNames: string[];
  literalScore: number;
  order: number;
  handler: RouteHandler;
  filters: readonly FilterFunc[];
  isStreaming: boolean;
}

/**
 * Internal HTTP route table with literal-specificity ordering and 405 detection.
 */
export class RouteTable {
  private readonly strictSlash: boolean;
  private readonly entries: RouteEntry[] = [];
  private counter = 0;

  constructor(options?: { strictSlash?: boolean }) {
    this.strictSlash = options?.strictSlash ?? true;
  }

  add(
    method: string,
    pathTemplate: string,
    handler: RouteHandler,
    options?: {
      filters?: readonly FilterFunc[];
      isStreaming?: boolean;
    },
  ): void {
    const compiled = compilePathTemplate(pathTemplate, { strictSlash: this.strictSlash });
    const entry: RouteEntry = {
      method: method.toUpperCase(),
      pathTemplate,
      regex: compiled.regex,
      varNames: compiled.varNames,
      literalScore: compiled.literalScore,
      order: this.counter++,
      handler,
      filters: options?.filters ? [...options.filters] : [],
      isStreaming: options?.isStreaming ?? false,
    };
    this.entries.push(entry);
    // Prefer routes with fewer variables and longer literal segments, preserving order on ties
    this.entries.sort((a, b) => {
      if (a.varNames.length !== b.varNames.length) {
        return a.varNames.length - b.varNames.length;
      }
      if (a.literalScore !== b.literalScore) {
        return b.literalScore - a.literalScore;
      }
      return a.order - b.order;
    });
  }

  match(
    method: string,
    path: string,
  ): { entry: RouteEntry | null; vars: Record<string, string>; matchedOtherMethod: boolean } {
    const wantMethod = method.toUpperCase();
    let matchedOtherMethod = false;

    for (const entry of this.entries) {
      const m = entry.regex.exec(path);
      if (!m) {
        continue;
      }
      if (entry.method === "*" || entry.method === wantMethod) {
        const vars: Record<string, string> = {};
        for (let idx = 0; idx < entry.varNames.length; idx++) {
          vars[entry.varNames[idx]] = safeDecodeURIComponent(m[idx + 1] ?? "");
        }
        return { entry, vars, matchedOtherMethod: false };
      }
      matchedOtherMethod = true;
    }

    return { entry: null, vars: {}, matchedOtherMethod };
  }

  routeInfos(): RouteInfo[] {
    return this.entries.map((e) => ({ method: e.method, path: e.pathTemplate }));
  }
}

export interface RouteHandleOptions {
  filters?: readonly FilterFunc[];
  isStreaming?: boolean;
}

/**
 * HTTP route group builder attached to an `http.Server`.
 */
export class Router {
  private readonly filters: readonly FilterFunc[];

  constructor(
    private readonly prefix: string,
    private readonly srv: Server,
    filters: readonly FilterFunc[] = [],
  ) {
    this.filters = [...filters];
  }

  group(prefix: string, ...filters: FilterFunc[]): Router {
    const newPrefix = joinRoutePath(this.prefix, prefix);
    return new Router(newPrefix, this.srv, [...this.filters, ...filters]);
  }

  handle(
    method: string,
    relativePath: string,
    handler: RouteHandler,
    options?: RouteHandleOptions,
  ): void {
    const fullPath = joinRoutePath(this.prefix, relativePath);
    const mergedFilters = options?.filters ? [...this.filters, ...options.filters] : [...this.filters];
    this.srv._addRoute(method, fullPath, handler, {
      filters: mergedFilters,
      isStreaming: options?.isStreaming ?? false,
    });
  }

  get(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("GET", path, handler, options);
  }

  head(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("HEAD", path, handler, options);
  }

  post(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("POST", path, handler, options);
  }

  put(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("PUT", path, handler, options);
  }

  patch(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("PATCH", path, handler, options);
  }

  delete(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("DELETE", path, handler, options);
  }

  options(path: string, handler: RouteHandler, options?: RouteHandleOptions): void {
    this.handle("OPTIONS", path, handler, options);
  }
}
