import type { DescMessage } from "@bufbuild/protobuf";
import { KubeDiscovery } from "../../contrib/registry/kubernetes/index.js";
import { registerSchema } from "../../encoding/base.js";
import * as errors from "../../errors/index.js";
import { mergeToClientContext } from "../../metadata/index.js";
import * as middleware from "../../middleware/index.js";
import type { Discovery } from "../../registry/base.js";
import * as selector from "../../selector/index.js";
import { Header, withClientTransport } from "../index.js";
import {
  SCHEME_DISCOVERY,
  SCHEME_HTTP,
  SCHEME_HTTPS,
  SCHEME_KUBERNETES,
  defaultCallInfo,
  isDiscoveryScheme,
  normalizeCallOptions,
  parseDiscoveryEndpoint,
  type CallInfo,
  type CallOption,
  type HTTPCallOptionInput,
} from "./calloption.js";
import {
  defaultErrorDecoder,
  defaultRequestEncoder,
  defaultResponseDecoder,
  streamCodecFromHeaders,
  type DecodeErrorFunc,
  type DecodeResponseFunc,
  type EncodeRequestFunc,
} from "./codec.js";
import {
  SSEClientStream,
  WebSocketClientStream,
  defaultWebSocketFactory,
  type WebSocketFactory,
} from "./stream.js";
import { HTTPTransport } from "./transport.js";

export interface Target {
  scheme: string;
  authority: string;
  endpoint: string;
}

export function parseTarget(endpoint: string, options: { insecure: boolean }): Target {
  const disc = parseDiscoveryEndpoint(endpoint);
  if (disc !== null) {
    return {
      scheme: disc.scheme,
      authority: "",
      endpoint: disc.target,
    };
  }
  let raw = endpoint.trim();
  if (!raw.includes("://")) {
    const prefix = options.insecure ? SCHEME_HTTP : SCHEME_HTTPS;
    raw = `${prefix}://${raw}`;
  }
  const parsed = new URL(raw);
  const scheme = parsed.protocol.endsWith(":") ? parsed.protocol.slice(0, -1) : parsed.protocol;
  const ep = parsed.pathname.length > 1 ? parsed.pathname.slice(1) : "";
  return {
    scheme,
    authority: parsed.host,
    endpoint: ep,
  };
}

export interface HTTPClientOptions {
  /** Default request timeout in milliseconds (default: 2000). Set <= 0 to disable. */
  timeoutMs?: number;
  /** Override whether plaintext HTTP is used when endpoint has no scheme or uses discovery:///. */
  insecure?: boolean;
  userAgent?: string;
  middlewares?: readonly middleware.Middleware[];
  discovery?: Discovery;
  selectorBuilder?: selector.SelectorBuilder;
  nodeFilters?: readonly selector.NodeFilter[];
  subsetSize?: number;
  block?: boolean;
  encoder?: EncodeRequestFunc;
  decoder?: DecodeResponseFunc;
  errorDecoder?: DecodeErrorFunc;
  /** Custom Fetch API implementation (useful for mocking, testing, or custom undici dispatchers). */
  fetch?: typeof globalThis.fetch;
  /** Custom WebSocket dialer factory (defaults to `ws`). */
  wsFactory?: WebSocketFactory;
}

function createCombinedSignal(
  timeoutMs: number | undefined,
  userSignal: AbortSignal | undefined,
): { signal?: AbortSignal; cleanup: () => void } {
  const hasTimeout = timeoutMs !== undefined && timeoutMs > 0;
  if (!hasTimeout && !userSignal) {
    return { signal: undefined, cleanup: () => {} };
  }

  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;

  const onUserAbort = (): void => {
    controller.abort(userSignal?.reason ?? new DOMException("The operation was aborted", "AbortError"));
  };

  if (userSignal) {
    if (userSignal.aborted) {
      onUserAbort();
      return { signal: controller.signal, cleanup: () => {} };
    }
    userSignal.addEventListener("abort", onUserAbort, { once: true });
  }

  if (hasTimeout) {
    timer = setTimeout(() => {
      const err = new Error(`request timed out after ${timeoutMs}ms`);
      err.name = "TimeoutError";
      controller.abort(err);
    }, timeoutMs);
  }

  const cleanup = (): void => {
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (userSignal) {
      userSignal.removeEventListener("abort", onUserAbort);
    }
  };

  return { signal: controller.signal, cleanup };
}

/**
 * Async Kratos HTTP transport client supporting Unary, SSE, WebSocket, Middleware, and Discovery.
 */
export class Client implements AsyncDisposable {
  private readonly endpoint: string;
  private readonly timeoutMs: number;
  private readonly userAgent: string;
  private readonly middlewares: middleware.Middleware[];
  private readonly nodeFilters: selector.NodeFilter[];
  private readonly subsetSize: number;
  private readonly block: boolean;
  private readonly encoder: EncodeRequestFunc;
  private readonly decoder: DecodeResponseFunc;
  private readonly errorDecoder: DecodeErrorFunc;
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly wsFactory: WebSocketFactory;
  private readonly insecure: boolean;
  private readonly target: Target;
  private readonly selectorInst: selector.Selector;
  private readonly resolver: selector.Resolver | null;
  private readonly ownedDiscovery: KubeDiscovery | null;
  private started = false;
  private closed = false;

  constructor(endpoint: string, options?: HTTPClientOptions) {
    this.endpoint = endpoint;
    this.timeoutMs = options?.timeoutMs ?? 2000;
    this.userAgent = options?.userAgent ?? "";
    this.middlewares = options?.middlewares ? [...options.middlewares] : [];
    this.nodeFilters = options?.nodeFilters ? [...options.nodeFilters] : [];
    this.subsetSize = options?.subsetSize ?? 25;
    this.block = options?.block ?? false;
    this.encoder = options?.encoder ?? defaultRequestEncoder;
    this.decoder = options?.decoder ?? defaultResponseDecoder;
    this.errorDecoder = options?.errorDecoder ?? defaultErrorDecoder;
    this.fetchImpl = options?.fetch ?? globalThis.fetch.bind(globalThis);
    this.wsFactory = options?.wsFactory ?? defaultWebSocketFactory;

    let insecure =
      options?.insecure !== undefined
        ? options.insecure
        : !endpoint.trim().toLowerCase().startsWith("https://");

    this.target = parseTarget(endpoint, { insecure });
    if (this.target.scheme === SCHEME_HTTPS) {
      insecure = false;
    }
    this.insecure = insecure;

    const builder = options?.selectorBuilder ?? selector.globalSelector();
    this.selectorInst = builder.build();

    if (isDiscoveryScheme(this.target.scheme)) {
      let disc: Discovery | undefined = options?.discovery;
      if (this.target.scheme === SCHEME_DISCOVERY && disc instanceof KubeDiscovery) {
        throw new Error(
          "KubeDiscovery uses the 'kubernetes://' scheme (e.g. 'kubernetes://service.namespace:port'), not 'discovery:///'",
        );
      }
      if (!disc && this.target.scheme === SCHEME_KUBERNETES) {
        const autoKube = new KubeDiscovery();
        this.ownedDiscovery = autoKube;
        disc = autoKube;
      } else if (!disc) {
        throw new Error(
          `${this.target.scheme}:/// endpoint ${JSON.stringify(endpoint)} requires a discovery instance`,
        );
      } else {
        this.ownedDiscovery = null;
      }
      this.resolver = new selector.Resolver(
        disc,
        this.target.endpoint,
        SCHEME_HTTP,
        this.selectorInst,
        {
          insecure: this.insecure,
          subsetSize: this.subsetSize,
        },
      );
    } else {
      this.ownedDiscovery = null;
      this.resolver = null;
    }
  }

  /**
   * Start discovery resolver if configured with a `discovery:///` endpoint.
   */
  async start(): Promise<void> {
    if (this.started) {
      return;
    }
    this.started = true;
    if (this.resolver !== null) {
      await this.resolver.start({ block: this.block, timeoutMs: this.timeoutMs });
    }
  }

  /**
   * Close discovery watcher and release resources.
   */
  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    if (this.resolver !== null) {
      await this.resolver.close();
    }
    if (this.ownedDiscovery !== null) {
      await this.ownedDiscovery.close();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private prepareCallInfo(path: string, inputs: readonly HTTPCallOptionInput[]): [CallInfo, CallOption[]] {
    const info = defaultCallInfo(path);
    const opts = normalizeCallOptions(inputs);
    for (const opt of opts) {
      opt.before?.(info);
    }
    return [info, opts];
  }

  private selectNode(callFilters: readonly selector.NodeFilter[]): [string, string, selector.DoneFunc | null] {
    if (this.resolver === null) {
      return [this.target.scheme, this.target.authority, null];
    }
    const filters = [...this.nodeFilters, ...callFilters];
    try {
      const [node, done] = this.selectorInst.select({ nodeFilters: filters });
      const scheme = this.insecure ? SCHEME_HTTP : SCHEME_HTTPS;
      return [scheme, node.address, done];
    } catch (err) {
      const msg = err instanceof globalThis.Error ? err.message : String(err);
      throw errors.serviceUnavailable("NODE_NOT_FOUND", msg).withCause(err);
    }
  }

  private buildInitialHeaders(info: CallInfo, contentTypeStr: string): Header {
    const hdr = info.requestHeaders.clone();
    if (contentTypeStr) {
      hdr.set("Content-Type", contentTypeStr);
    }
    if (info.accept) {
      hdr.set("Accept", info.accept);
    }
    if (this.userAgent) {
      hdr.set("User-Agent", this.userAgent);
    }
    return hdr;
  }

  private runWithClientContexts<R>(tr: HTTPTransport, info: CallInfo, fn: () => R): R {
    const withPeer = () => selector.withPeerContext(() => fn());
    const withMd = () =>
      info.metadata ? mergeToClientContext(info.metadata, withPeer) : withPeer();
    return withClientTransport(tr, withMd);
  }

  /**
   * Perform a unary RPC over HTTP.
   */
  async invoke<TReply = unknown>(
    method: string,
    path: string,
    args: unknown,
    replySchema?: DescMessage,
    ...optInputs: HTTPCallOptionInput[]
  ): Promise<TReply> {
    await this.start();
    if (replySchema) {
      registerSchema(replySchema);
    }
    const [info, opts] = this.prepareCallInfo(path, optInputs);
    if (info.requestSchema) {
      registerSchema(info.requestSchema);
    }

    let bodyBytes: Uint8Array | undefined;
    let contentTypeStr = "";
    if (args !== null && args !== undefined) {
      bodyBytes = this.encoder(info.contentType, args, info.requestSchema);
      contentTypeStr = info.contentType;
    }

    const upperMethod = method.toUpperCase();
    const reqHeader = this.buildInitialHeaders(info, contentTypeStr);
    const tr = new HTTPTransport({
      endpoint: this.endpoint,
      operation: info.operation,
      requestHeader: reqHeader,
      pathTemplate: info.pathTemplate,
      method: upperMethod,
    });

    const inner = async (_reqArg: unknown): Promise<TReply> => {
      const [scheme, authority, done] = this.selectNode(info.nodeFilters);
      const url = `${scheme}://${authority}${path}`;
      const effTimeoutMs = info.timeoutMs !== undefined ? info.timeoutMs : this.timeoutMs;
      const { signal, cleanup } = createCombinedSignal(effTimeoutMs, info.signal);

      const reqInit: RequestInit = {
        method: upperMethod,
        headers: tr.requestHeader.toHeaders(),
        signal,
      };
      if (bodyBytes !== undefined && upperMethod !== "GET" && upperMethod !== "HEAD") {
        reqInit.body = Buffer.from(bodyBytes.buffer, bodyBytes.byteOffset, bodyBytes.byteLength);
      }

      const webReq = new Request(url, reqInit);
      tr.request = webReq;

      let res: Response | null = null;
      let err: unknown = undefined;
      try {
        res = await this.fetchImpl(webReq);
        tr.replyHeader = Header.fromHeaders(res.headers);
        for (const opt of opts) {
          opt.after?.(info, res);
        }
        const resBytes = new Uint8Array(await res.arrayBuffer());
        const decodedErr = this.errorDecoder(res, resBytes);
        if (decodedErr !== null) {
          err = decodedErr;
          throw decodedErr;
        }
        return this.decoder<TReply>(res, resBytes, replySchema);
      } catch (exc) {
        if (err === undefined) {
          err = exc;
        }
        throw exc;
      } finally {
        cleanup();
        if (done !== null) {
          done({ err, bytesSent: true, bytesReceived: res !== null });
        }
      }
    };

    const handler = this.middlewares.length > 0 ? middleware.chain(...this.middlewares)(inner) : inner;
    return this.runWithClientContexts(tr, info, () => handler(args) as Promise<TReply>);
  }

  /**
   * Send a raw Web `Request` through discovery node selection, error decoding, and selector feedback.
   */
  async do(req: Request, ...optInputs: HTTPCallOptionInput[]): Promise<Response> {
    await this.start();
    const parsedUrl = new URL(req.url);
    const [info, opts] = this.prepareCallInfo(parsedUrl.pathname, optInputs);
    const [scheme, authority, done] = this.selectNode(info.nodeFilters);

    let targetReq = req;
    if (this.resolver !== null) {
      const nextUrl = new URL(req.url);
      nextUrl.protocol = `${scheme}:`;
      nextUrl.host = authority;
      const headers = new Headers(req.headers);
      headers.set("host", authority);
      targetReq = new Request(nextUrl, {
        method: req.method,
        headers,
        body: req.method !== "GET" && req.method !== "HEAD" ? req.body : undefined,
        signal: req.signal,
      });
    }

    let res: Response | null = null;
    let err: unknown = undefined;
    try {
      res = await this.fetchImpl(targetReq);
      for (const opt of opts) {
        opt.after?.(info, res);
      }
      if (res.status < 200 || res.status > 299) {
        const resBytes = new Uint8Array(await res.arrayBuffer());
        const decodedErr = this.errorDecoder(res, resBytes);
        if (decodedErr !== null) {
          err = decodedErr;
          throw decodedErr;
        }
      }
      return res;
    } catch (exc) {
      if (err === undefined) {
        err = exc;
      }
      throw exc;
    } finally {
      if (done !== null) {
        done({ err, bytesSent: true, bytesReceived: res !== null });
      }
    }
  }

  /**
   * Open an HTTP server-streaming call receiving SSE events.
   */
  async serverSentEvent<TReply = unknown>(
    method: string,
    path: string,
    args: unknown,
    replySchema?: DescMessage,
    ...optInputs: HTTPCallOptionInput[]
  ): Promise<SSEClientStream<TReply>> {
    await this.start();
    if (replySchema) {
      registerSchema(replySchema);
    }
    const [info, opts] = this.prepareCallInfo(path, optInputs);
    if (info.requestSchema) {
      registerSchema(info.requestSchema);
    }

    let bodyBytes: Uint8Array | undefined;
    let contentTypeStr = "";
    if (args !== null && args !== undefined) {
      bodyBytes = this.encoder(info.contentType, args, info.requestSchema);
      contentTypeStr = info.contentType;
    } else if (info.contentTypeSet) {
      contentTypeStr = info.contentType;
    }

    const upperMethod = method.toUpperCase();
    const reqHeader = this.buildInitialHeaders(info, contentTypeStr);
    const tr = new HTTPTransport({
      endpoint: this.endpoint,
      operation: info.operation,
      requestHeader: reqHeader,
      pathTemplate: info.pathTemplate,
      method: upperMethod,
    });

    const inner = async (_reqArg: unknown): Promise<SSEClientStream<TReply>> => {
      const [scheme, authority, done] = this.selectNode(info.nodeFilters);
      const url = `${scheme}://${authority}${path}`;
      const effTimeoutMs = info.timeoutMs !== undefined ? info.timeoutMs : this.timeoutMs;

      // For SSE streams, timeout only covers initial handshake/headers, not the long-lived stream reads.
      const controller = new AbortController();
      let connectTimer: ReturnType<typeof setTimeout> | undefined;
      const userSignal = info.signal;
      const onUserAbort = (): void => {
        controller.abort(userSignal?.reason ?? new DOMException("The operation was aborted", "AbortError"));
      };
      if (userSignal) {
        if (userSignal.aborted) {
          onUserAbort();
        } else {
          userSignal.addEventListener("abort", onUserAbort, { once: true });
        }
      }
      if (effTimeoutMs > 0) {
        connectTimer = setTimeout(() => {
          const err = new Error(`SSE connect timed out after ${effTimeoutMs}ms`);
          err.name = "TimeoutError";
          controller.abort(err);
        }, effTimeoutMs);
      }

      const clearConnectTimer = (): void => {
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
      };

      const reqInit: RequestInit = {
        method: upperMethod,
        headers: tr.requestHeader.toHeaders(),
        signal: controller.signal,
      };
      if (bodyBytes !== undefined && upperMethod !== "GET" && upperMethod !== "HEAD") {
        reqInit.body = Buffer.from(bodyBytes.buffer, bodyBytes.byteOffset, bodyBytes.byteLength);
      }
      const webReq = new Request(url, reqInit);
      tr.request = webReq;

      let res: Response | null = null;
      try {
        res = await this.fetchImpl(webReq);
        clearConnectTimer();
        tr.replyHeader = Header.fromHeaders(res.headers);
        for (const opt of opts) {
          opt.after?.(info, res);
        }
        if (res.status < 200 || res.status > 299) {
          const resBytes = new Uint8Array(await res.arrayBuffer());
          const decodedErr = this.errorDecoder(res, resBytes);
          if (userSignal) {
            userSignal.removeEventListener("abort", onUserAbort);
          }
          if (done !== null) {
            done({ err: decodedErr, bytesSent: true, bytesReceived: true });
          }
          if (decodedErr !== null) {
            throw decodedErr;
          }
        }
      } catch (exc) {
        clearConnectTimer();
        if (userSignal) {
          userSignal.removeEventListener("abort", onUserAbort);
        }
        if (done !== null && !(exc instanceof errors.KratosError)) {
          done({ err: exc, bytesSent: true, bytesReceived: res !== null });
        }
        throw exc;
      }

      const decoderHdr = new Header();
      if (info.accept) {
        decoderHdr.set("Accept", info.accept);
      }
      if (info.contentTypeSet) {
        decoderHdr.set("Content-Type", info.contentType);
      }
      const streamDecoder = streamCodecFromHeaders(decoderHdr, "Accept", "Content-Type");

      const onStreamClose = (closeErr: unknown): void => {
        if (userSignal) {
          userSignal.removeEventListener("abort", onUserAbort);
        }
        if (done !== null) {
          done({ err: closeErr, bytesSent: true, bytesReceived: true });
        }
      };

      return new SSEClientStream<TReply>(res, replySchema, streamDecoder, onStreamClose);
    };

    const handler = this.middlewares.length > 0 ? middleware.chain(...this.middlewares)(inner) : inner;
    return this.runWithClientContexts(tr, info, () => handler(args) as Promise<SSEClientStream<TReply>>);
  }

  /**
   * Open an HTTP client-streaming or bidirectional-streaming call over WebSocket.
   */
  async websocket<TReq = unknown, TReply = unknown>(
    path: string,
    replySchema?: DescMessage,
    ...optInputs: HTTPCallOptionInput[]
  ): Promise<WebSocketClientStream<TReq, TReply>> {
    await this.start();
    if (replySchema) {
      registerSchema(replySchema);
    }
    const [info] = this.prepareCallInfo(path, optInputs);
    if (info.requestSchema) {
      registerSchema(info.requestSchema);
    }

    const contentTypeStr = info.contentTypeSet ? info.contentType : "";
    const reqHeader = this.buildInitialHeaders(info, contentTypeStr);

    const tr = new HTTPTransport({
      endpoint: this.endpoint,
      operation: info.operation,
      requestHeader: reqHeader,
      pathTemplate: info.pathTemplate,
      method: "GET",
    });

    const inner = async (_reqArg: unknown): Promise<WebSocketClientStream<TReq, TReply>> => {
      const [scheme, authority, done] = this.selectNode(info.nodeFilters);
      const wsScheme = scheme === SCHEME_HTTPS ? "wss" : "ws";
      const dialUrl = `${wsScheme}://${authority}${path}`;
      const effTimeoutMs = info.timeoutMs !== undefined ? info.timeoutMs : this.timeoutMs;

      let opened;
      try {
        opened = await this.wsFactory(dialUrl, {
          headers: tr.requestHeader.toNodeHeadersRecord(),
          handshakeTimeoutMs: effTimeoutMs,
        });
      } catch (exc) {
        if (done !== null) {
          done({ err: exc, bytesSent: false, bytesReceived: false });
        }
        throw exc;
      }

      tr.replyHeader = opened.responseHeaders;
      if (info.responseHeadersOut) {
        info.responseHeadersOut.clear();
        for (const [k, vals] of opened.responseHeaders.entries()) {
          for (const v of vals) {
            info.responseHeadersOut.add(k, v);
          }
        }
      }
      info.onResponseHeaders?.(opened.responseHeaders);

      const codecHdr = new Header();
      if (info.accept) {
        codecHdr.set("Accept", info.accept);
      }
      if (info.contentTypeSet) {
        codecHdr.set("Content-Type", info.contentType);
      }
      const streamEncoder = streamCodecFromHeaders(codecHdr, "Content-Type", "Accept");
      const streamDecoder = streamCodecFromHeaders(codecHdr, "Accept", "Content-Type");

      const onStreamClose = (closeErr: unknown): void => {
        if (done !== null) {
          done({ err: closeErr, bytesSent: true, bytesReceived: true });
        }
      };

      return new WebSocketClientStream<TReq, TReply>(
        opened.socket,
        opened.queue,
        replySchema,
        info.requestSchema,
        streamEncoder,
        streamDecoder,
        opened.responseHeaders,
        onStreamClose,
      );
    };

    const handler = this.middlewares.length > 0 ? middleware.chain(...this.middlewares)(inner) : inner;
    return this.runWithClientContexts(tr, info, () => handler(null) as Promise<WebSocketClientStream<TReq, TReply>>);
  }
}

/**
 * Create and start an async Kratos HTTP Client.
 */
export async function newClient(endpoint: string, options?: HTTPClientOptions): Promise<Client> {
  const client = new Client(endpoint, options);
  await client.start();
  return client;
}
