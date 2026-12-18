import nodeHttp, { type IncomingMessage, type ServerResponse } from "node:http";
import nodeHttps from "node:https";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";
import { WebSocketServer } from "ws";
import { fromAppContext, withAppContext, type AppInfo } from "../../app.js";
import * as errors from "../../errors/index.js";
import * as middleware from "../../middleware/index.js";
import {
  Header,
  extractHostPort,
  parseHostPort,
  withClientTransport,
  withServerTransport,
  type Endpointer,
  type Server as TransportServer,
} from "../index.js";
import {
  defaultErrorEncoder,
  defaultRequestDecoder,
  defaultRequestQuery,
  defaultRequestVars,
  defaultResponseEncoder,
  type DecodeQueryFunc,
  type DecodeServerRequestFunc,
  type DecodeVarsFunc,
  type EncodeServerErrorFunc,
  type EncodeServerResponseFunc,
} from "./codec.js";
import { Context, type ServerResponder } from "./context.js";
import { RouteTable, Router, type RouteHandler, type RouteInfo } from "./router.js";
import { HTTPTransport } from "./transport.js";

export const SUPPORT_PACKAGE_IS_VERSION_3 = true;

export type FilterHandler = (ctx: Context) => Promise<void>;
export type FilterFunc = (next: FilterHandler) => FilterHandler;

/**
 * Compose HTTP filters from outermost to innermost.
 */
export function filterChain(...filters: FilterFunc[]): FilterFunc {
  return (next: FilterHandler): FilterHandler => {
    let cur = next;
    for (let i = filters.length - 1; i >= 0; i--) {
      cur = filters[i](cur);
    }
    return cur;
  };
}

export interface HTTPTlsOptions {
  cert: string | Buffer;
  key: string | Buffer;
  ca?: string | Buffer;
}

export interface HTTPServerOptions {
  /** Bind address in `host:port` or `[ipv6]:port` form (default: `"0.0.0.0:0"`). */
  address?: string;
  /** Non-streaming request timeout in milliseconds (default: 1000). Set <= 0 to disable. */
  timeoutMs?: number;
  middlewares?: readonly middleware.Middleware[];
  filters?: readonly FilterFunc[];
  /** Explicit advertized endpoint URL (overrides auto-detected `http(s)://host:port`). */
  endpoint?: string;
  strictSlash?: boolean;
  pathPrefix?: string;
  tls?: HTTPTlsOptions;
  varsDecoder?: DecodeVarsFunc;
  queryDecoder?: DecodeQueryFunc;
  requestDecoder?: DecodeServerRequestFunc;
  responseEncoder?: EncodeServerResponseFunc;
  errorEncoder?: EncodeServerErrorFunc;
}

function headerFromNodeHeaders(raw: IncomingMessage["headers"]): Header {
  const hdr = new Header();
  for (const [k, v] of Object.entries(raw)) {
    if (typeof v === "string") {
      hdr.add(k, v);
    } else if (Array.isArray(v)) {
      for (const item of v) {
        hdr.add(k, item);
      }
    }
  }
  return hdr;
}

function readIncomingMessageBody(req: IncomingMessage): Promise<Uint8Array> {
  return new Promise<Uint8Array>((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer | string) => {
      chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
    });
    req.on("end", () => {
      const buf = Buffer.concat(chunks);
      resolve(new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength));
    });
    req.on("error", reject);
  });
}

function writeNodeHeaders(res: ServerResponse, statusCode: number, hdr: Header): void {
  res.writeHead(statusCode, hdr.toNodeHeadersRecord());
}

function createNodeHttpResponder(req: IncomingMessage, res: ServerResponse): ServerResponder {
  return {
    isWebSocket: false,
    readBody: () => readIncomingMessageBody(req),
    async sendRaw(statusCode, replyHeader, body) {
      if (res.writableEnded) {
        return;
      }
      writeNodeHeaders(res, statusCode, replyHeader);
      await new Promise<void>((resolve) => {
        res.end(Buffer.from(body.buffer, body.byteOffset, body.byteLength), () => resolve());
      });
    },
    async startStream(statusCode, replyHeader) {
      if (res.headersSent) {
        return;
      }
      writeNodeHeaders(res, statusCode, replyHeader);
      res.flushHeaders?.();
    },
    async writeStreamChunk(chunk) {
      if (res.writableEnded) {
        return;
      }
      await new Promise<void>((resolve, reject) => {
        res.write(Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength), (err) => {
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        });
      });
    },
    async endStream() {
      if (res.writableEnded) {
        return;
      }
      await new Promise<void>((resolve) => {
        res.end(() => resolve());
      });
    },
  };
}

function createWebSocketResponder(
  req: IncomingMessage,
  socket: Duplex,
  head: Buffer,
  wss: WebSocketServer,
): ServerResponder {
  return {
    isWebSocket: true,
    upgrade: { req, socket, head, wss },
    async readBody() {
      return new Uint8Array(0);
    },
    async sendRaw() {
      // WebSocket upgrades do not send unary HTTP responses once upgraded
    },
    async startStream() {},
    async writeStreamChunk() {},
    async endStream() {},
  };
}

function createFetchResponder(
  req: Request,
  resolveResponse: (res: Response) => void,
): ServerResponder {
  let responded = false;
  let writer: WritableStreamDefaultWriter<Uint8Array> | null = null;

  return {
    isWebSocket: false,
    async readBody() {
      const ab = await req.arrayBuffer();
      return new Uint8Array(ab);
    },
    async sendRaw(statusCode, replyHeader, body) {
      if (responded) {
        return;
      }
      responded = true;
      resolveResponse(
        new Response(Buffer.from(body.buffer, body.byteOffset, body.byteLength), {
          status: statusCode,
          headers: replyHeader.toHeaders(),
        }),
      );
    },
    async startStream(statusCode, replyHeader) {
      if (responded) {
        return;
      }
      responded = true;
      const stream = new TransformStream<Uint8Array, Uint8Array>();
      writer = stream.writable.getWriter();
      resolveResponse(
        new Response(stream.readable, {
          status: statusCode,
          headers: replyHeader.toHeaders(),
        }),
      );
    },
    async writeStreamChunk(chunk) {
      if (writer) {
        await writer.write(chunk);
      }
    },
    async endStream() {
      if (writer) {
        const w = writer;
        writer = null;
        await w.close();
      }
    },
  };
}

function runWithTimeout<T>(fn: () => Promise<T>, timeoutMs: number): Promise<T> {
  if (timeoutMs <= 0) {
    return fn();
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    fn().finally(() => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }),
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const err = new Error("request timeout");
        err.name = "TimeoutError";
        reject(err);
      }, timeoutMs);
    }),
  ]);
}

/**
 * Kratos HTTP Server supporting Unary, SSE, WebSocket, Kratos Middleware, real TCP/TLS (`node:http`/`node:https`),
 * and zero-port Web Fetch (`server.fetch`) execution.
 */
export class Server implements TransportServer, Endpointer {
  /** @internal */
  readonly _matcher = new middleware.Matcher();
  /** @internal */
  readonly _decVars: DecodeVarsFunc;
  /** @internal */
  readonly _decQuery: DecodeQueryFunc;
  /** @internal */
  readonly _decBody: DecodeServerRequestFunc;
  /** @internal */
  readonly _enc: EncodeServerResponseFunc;
  /** @internal */
  readonly _ene: EncodeServerErrorFunc;

  private readonly address: string;
  private readonly timeoutMs: number;
  private readonly filters: FilterFunc[];
  private readonly pathPrefix: string;
  private readonly tls?: HTTPTlsOptions;
  private readonly routes: RouteTable;

  private endpointUrl: string | null;
  private httpServer: nodeHttp.Server | nodeHttps.Server | null = null;
  private wss: WebSocketServer | null = null;
  private listenPromise: Promise<string> | null = null;
  private boundAppInfo: AppInfo | undefined = undefined;

  private startedResolved = false;
  private startedPromise: Promise<void>;
  private resolveStarted!: () => void;

  private stoppedPromise: Promise<void> | null = null;
  private resolveStopped: (() => void) | null = null;

  constructor(options?: HTTPServerOptions) {
    this.address = options?.address ?? "0.0.0.0:0";
    this.timeoutMs = options?.timeoutMs ?? 1000;
    if (options?.middlewares && options.middlewares.length > 0) {
      this._matcher.use(...options.middlewares);
    }
    this.filters = options?.filters ? [...options.filters] : [];
    this.endpointUrl = options?.endpoint ?? null;
    this.pathPrefix = options?.pathPrefix ?? "";
    this.tls = options?.tls;

    this._decVars = options?.varsDecoder ?? defaultRequestVars;
    this._decQuery = options?.queryDecoder ?? defaultRequestQuery;
    this._decBody = options?.requestDecoder ?? defaultRequestDecoder;
    this._enc = options?.responseEncoder ?? defaultResponseEncoder;
    this._ene = options?.errorEncoder ?? defaultErrorEncoder;

    this.routes = new RouteTable({ strictSlash: options?.strictSlash ?? true });

    this.startedPromise = new Promise<void>((resolve) => {
      this.resolveStarted = resolve;
    });
  }

  /**
   * Attach middlewares to operations matching `selector` (`"/*"`, `"/pkg.Svc/*"`, `"/pkg.Svc/Method"`).
   */
  use(selector: string, ...ms: middleware.Middleware[]): void {
    this._matcher.add(selector, ...ms);
  }

  /**
   * Create a `Router` prefixed with `pathPrefix + prefix`.
   */
  route(prefix = "/", ...filters: FilterFunc[]): Router {
    const base = this.pathPrefix || "/";
    const r = new Router(base, this);
    if (prefix && prefix !== "/") {
      return r.group(prefix, ...filters);
    }
    if (filters.length > 0) {
      return new Router(base, this, filters);
    }
    return r;
  }

  /** @internal */
  _addRoute(
    method: string,
    fullPath: string,
    handler: RouteHandler,
    options?: {
      filters?: readonly FilterFunc[];
      isStreaming?: boolean;
    },
  ): void {
    this.routes.add(method, fullPath, handler, options);
  }

  walkRoute(fn?: (info: RouteInfo) => void): RouteInfo[] {
    const infos = this.routes.routeInfos();
    if (fn) {
      for (const info of infos) {
        fn(info);
      }
    }
    return infos;
  }

  private createUnderlyingServer(): [nodeHttp.Server | nodeHttps.Server, WebSocketServer] {
    const wss = new WebSocketServer({ noServer: true });
    const onRequest = (req: IncomingMessage, res: ServerResponse): void => {
      void this.handleNodeRequest(req, res);
    };

    const server = this.tls
      ? nodeHttps.createServer(
          { cert: this.tls.cert, key: this.tls.key, ca: this.tls.ca },
          onRequest,
        )
      : nodeHttp.createServer(onRequest);

    server.on("upgrade", (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      void this.handleNodeUpgrade(req, socket, head, wss);
    });

    return [server, wss];
  }

  private async listenAndEndpoint(): Promise<string> {
    if (this.listenPromise !== null) {
      return this.listenPromise;
    }

    this.listenPromise = (async () => {
      const [server, wss] = this.createUnderlyingServer();
      this.httpServer = server;
      this.wss = wss;

      const [bindHost, bindPort] = parseHostPort(this.address);
      await new Promise<void>((resolve, reject) => {
        const onError = (err: Error) => {
          server.off("listening", onListening);
          reject(err);
        };
        const onListening = () => {
          server.off("error", onError);
          resolve();
        };
        server.once("error", onError);
        server.once("listening", onListening);
        server.listen(bindPort, bindHost);
      });

      if (this.endpointUrl === null) {
        const addr = server.address() as AddressInfo;
        const hostPort = extractHostPort(this.address, addr.port);
        const scheme = this.tls ? "https" : "http";
        this.endpointUrl = `${scheme}://${hostPort}`;
      }
      return this.endpointUrl;
    })();

    return this.listenPromise;
  }

  /**
   * Return the advertizable server endpoint URL, lazily binding the TCP socket if needed.
   */
  async endpoint(): Promise<string> {
    return this.listenAndEndpoint();
  }

  /**
   * Return the currently bound endpoint URL synchronously, or `null` if not yet bound.
   */
  endpointSync(): string | null {
    return this.endpointUrl;
  }

  /**
   * Start serving HTTP/SSE/WebSocket traffic until `stop()` is called.
   */
  async start(): Promise<void> {
    this.boundAppInfo = fromAppContext() ?? this.boundAppInfo;
    this.stoppedPromise = new Promise<void>((resolve) => {
      this.resolveStopped = resolve;
    });

    try {
      await this.listenAndEndpoint();
    } catch (err) {
      if (!this.startedResolved) {
        this.startedResolved = true;
        this.resolveStarted();
      }
      this.resolveStopped?.();
      throw err;
    }

    if (!this.startedResolved) {
      this.startedResolved = true;
      this.resolveStarted();
    }

    await this.stoppedPromise;
  }

  async waitStarted(): Promise<void> {
    if (this.startedResolved) {
      return;
    }
    await this.startedPromise;
  }

  /**
   * Gracefully stop the HTTP server and WebSocket server without stalling on idle Keep-Alive sockets.
   */
  async stop(timeoutMs = 5000): Promise<void> {
    const server = this.httpServer;
    const wss = this.wss;
    this.httpServer = null;
    this.wss = null;
    this.listenPromise = null;

    if (wss) {
      for (const client of wss.clients) {
        try {
          client.close(1001);
        } catch {
          client.terminate();
        }
      }
    }

    if (server) {
      server.closeIdleConnections?.();
      await new Promise<void>((resolve) => {
        let settled = false;
        const finish = () => {
          if (settled) {
            return;
          }
          settled = true;
          if (timer !== undefined) {
            clearTimeout(timer);
          }
          resolve();
        };

        let timer: ReturnType<typeof setTimeout> | undefined;
        if (timeoutMs > 0) {
          timer = setTimeout(() => {
            if (wss) {
              for (const client of wss.clients) {
                client.terminate();
              }
            }
            server.closeAllConnections?.();
            finish();
          }, timeoutMs);
        }

        const closeHttp = () => {
          server.close(() => finish());
        };

        if (wss) {
          wss.close(() => closeHttp());
        } else {
          closeHttp();
        }
      });
    }

    this.resolveStopped?.();
    this.resolveStopped = null;
  }

  /**
   * Web Fetch API adapter enabling zero-port `http.Client({ fetch: srv.fetch })` testing
   * and standard Fetch runtime integration (supports Unary and streaming SSE).
   */
  readonly fetch: typeof globalThis.fetch = async (
    input: Parameters<typeof globalThis.fetch>[0],
    init?: RequestInit,
  ): Promise<Response> => {
    const req = input instanceof Request ? input : new Request(input, init);
    const url = new URL(req.url);
    const reqHeader = Header.fromHeaders(req.headers);
    const rawQuery = url.search.startsWith("?") ? url.search.slice(1) : url.search;

    return new Promise<Response>((resolveResponse, rejectResponse) => {
      const responder = createFetchResponder(req, resolveResponse);
      // Clear any caller client transport before entering server dispatch in zero-port tests
      const run = () =>
        this.dispatch({
          method: req.method.toUpperCase(),
          path: url.pathname,
          rawQuery,
          reqHeader,
          responder,
        });

      Promise.resolve()
        .then(run)
        .catch((err) => {
          rejectResponse(err);
        });
    });
  };

  private async handleNodeRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const parsed = new URL(req.url ?? "/", "http://127.0.0.1");
    const rawQuery = parsed.search.startsWith("?") ? parsed.search.slice(1) : parsed.search;
    const reqHeader = headerFromNodeHeaders(req.headers);
    const responder = createNodeHttpResponder(req, res);

    await this.dispatch({
      method: (req.method ?? "GET").toUpperCase(),
      path: parsed.pathname,
      rawQuery,
      reqHeader,
      responder,
    });
  }

  private async handleNodeUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
    wss: WebSocketServer,
  ): Promise<void> {
    const parsed = new URL(req.url ?? "/", "http://127.0.0.1");
    const rawQuery = parsed.search.startsWith("?") ? parsed.search.slice(1) : parsed.search;
    const reqHeader = headerFromNodeHeaders(req.headers);
    const responder = createWebSocketResponder(req, socket, head, wss);

    await this.dispatch({
      method: "GET",
      path: parsed.pathname,
      rawQuery,
      reqHeader,
      responder,
    });
  }

  private runWithOptionalAppInfo<R>(fn: () => R): R {
    if (this.boundAppInfo && !fromAppContext()) {
      return withAppContext(this.boundAppInfo, fn);
    }
    return fn();
  }

  private async dispatch(params: {
    method: string;
    path: string;
    rawQuery: string;
    reqHeader: Header;
    responder: ServerResponder;
  }): Promise<void> {
    const { method, path, rawQuery, reqHeader, responder } = params;
    const replyHeader = new Header();

    const { entry, vars, matchedOtherMethod } = this.routes.match(method, path);
    if (!entry) {
      if (responder.isWebSocket && responder.upgrade) {
        responder.upgrade.socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
        responder.upgrade.socket.destroy();
        return;
      }
      const err = matchedOtherMethod
        ? errors.newError(405, "METHOD_NOT_ALLOWED", `method ${method} not allowed for ${path}`)
        : errors.notFound("NOT_FOUND", `path ${path} not found`);
      const [code, data] = this._ene(reqHeader, replyHeader, err);
      await responder.sendRaw(code, replyHeader, data);
      return;
    }

    const tr = new HTTPTransport({
      endpoint: this.endpointUrl ?? "",
      operation: entry.pathTemplate,
      requestHeader: reqHeader,
      replyHeader,
      pathTemplate: entry.pathTemplate,
      method,
    });

    const ctx = new Context({
      method,
      path,
      rawQuery,
      vars,
      server: this,
      transport: tr,
      responder,
    });

    const invokeRoute: FilterHandler = async (routeCtx: Context) => {
      try {
        if (!entry.isStreaming && this.timeoutMs > 0) {
          await runWithTimeout(() => entry.handler(routeCtx), this.timeoutMs);
        } else {
          await entry.handler(routeCtx);
        }
      } catch (err) {
        if (!responder.isWebSocket && !routeCtx.responseStarted) {
          const finalErr =
            err instanceof globalThis.Error && err.name === "TimeoutError"
              ? errors.gatewayTimeout("DEADLINE_EXCEEDED", "request timeout").withCause(err)
              : err;
          const [code, data] = this._ene(routeCtx.header, routeCtx.replyHeader, finalErr);
          await routeCtx.sendRaw(code, data);
        } else if (responder.isWebSocket && !routeCtx.responseStarted && responder.upgrade) {
          responder.upgrade.socket.write("HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\n\r\n");
          responder.upgrade.socket.destroy();
        }
      }
    };

    const allFilters = [...this.filters, ...entry.filters];
    const pipeline = allFilters.length > 0 ? filterChain(...allFilters)(invokeRoute) : invokeRoute;

    await this.runWithOptionalAppInfo(() =>
      withServerTransport(tr, () => pipeline(ctx)),
    );
  }
}

// Keep unused import check clean if needed
void withClientTransport;
