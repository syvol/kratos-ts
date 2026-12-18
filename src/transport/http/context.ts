import type { DescMessage, Message } from "@bufbuild/protobuf";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import type { WebSocketServer } from "ws";
import * as encoding from "../../encoding/index.js";
import * as errors from "../../errors/index.js";
import * as middleware from "../../middleware/index.js";
import type { Header } from "../index.js";
import type { Server } from "./server.js";
import type { HTTPTransport } from "./transport.js";

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8");

export interface WebSocketUpgradeHandle {
  req: IncomingMessage;
  socket: Duplex;
  head: Buffer;
  wss: WebSocketServer;
}

/**
 * Internal responder bridge unifying `node:http` ServerResponse and Web Fetch `Response` / `ReadableStream`.
 */
export interface ServerResponder {
  readonly isWebSocket: boolean;
  readBody(): Promise<Uint8Array>;
  sendRaw(statusCode: number, replyHeader: Header, body: Uint8Array): Promise<void>;
  startStream(statusCode: number, replyHeader: Header): Promise<void>;
  writeStreamChunk(chunk: Uint8Array): Promise<void>;
  endStream(): Promise<void>;
  readonly upgrade?: WebSocketUpgradeHandle;
}

/**
 * Per-request HTTP / WebSocket server context matching go-kratos/transport/http/context.go.
 */
export class Context {
  readonly method: string;
  readonly path: string;
  private readonly rawQuery: string;
  private readonly varsRaw: Record<string, string>;
  private readonly server: Server;
  private readonly transport: HTTPTransport;
  private readonly responder: ServerResponder;

  private bodyCache: Uint8Array | null = null;
  private queryCache: Record<string, string[]> | null = null;
  private _responseStarted = false;

  constructor(init: {
    method: string;
    path: string;
    rawQuery: string;
    vars: Record<string, string>;
    server: Server;
    transport: HTTPTransport;
    responder: ServerResponder;
  }) {
    this.method = init.method.toUpperCase();
    this.path = init.path;
    this.rawQuery = init.rawQuery;
    this.varsRaw = { ...init.vars };
    this.server = init.server;
    this.transport = init.transport;
    this.responder = init.responder;
  }

  get isWebSocket(): boolean {
    return this.responder.isWebSocket;
  }

  get header(): Header {
    return this.transport.requestHeader;
  }

  get replyHeader(): Header {
    return this.transport.replyHeader;
  }

  get vars(): Record<string, string[]> {
    const out: Record<string, string[]> = {};
    for (const [k, v] of Object.entries(this.varsRaw)) {
      out[k] = [v];
    }
    return out;
  }

  var(key: string): string {
    return this.varsRaw[key] ?? "";
  }

  get query(): Record<string, string[]> {
    if (this.queryCache === null) {
      const out: Record<string, string[]> = {};
      if (this.rawQuery) {
        const params = new URLSearchParams(this.rawQuery);
        for (const [k, v] of params.entries()) {
          (out[k] ?? (out[k] = [])).push(v);
        }
      }
      this.queryCache = out;
    }
    return this.queryCache;
  }

  get responseStarted(): boolean {
    return this._responseStarted;
  }

  markResponseStarted(): void {
    this._responseStarted = true;
  }

  /** @internal */
  _getResponder(): ServerResponder {
    return this.responder;
  }

  /**
   * Set the Kratos operation name on the current HTTPTransport.
   */
  setOperation(operation: string): void {
    this.transport.operation = operation;
  }

  /**
   * Wrap `handler` with all server middlewares matching the current operation.
   */
  middleware(handler: middleware.Handler): middleware.Handler {
    const ms = this.server._matcher.match(this.transport.operation);
    if (ms.length === 0) {
      return handler;
    }
    return middleware.chain(...ms)(handler);
  }

  /**
   * Read and cache the full HTTP request body bytes.
   */
  async readBody(): Promise<Uint8Array> {
    if (this.bodyCache !== null) {
      return this.bodyCache;
    }
    this.bodyCache = await this.responder.readBody();
    return this.bodyCache;
  }

  /**
   * Decode the HTTP request body into `schema`. If `target` is also passed,
   * decoded fields are merged onto `target` in place.
   */
  async bind<T = unknown>(schema?: DescMessage, target?: Message): Promise<T> {
    const body = await this.readBody();
    const decoded = this.server._decBody<T>(this.header, body, schema);
    if (target && decoded && typeof decoded === "object") {
      Object.assign(target, decoded);
      return target as T;
    }
    return decoded;
  }

  /**
   * Decode URL path variables into `schema` (or mutate `target` in place).
   */
  bindVars<T = unknown>(schema?: DescMessage, target?: Message): T {
    return this.server._decVars<T>(this.vars, schema, target);
  }

  /**
   * Decode URL query parameters into `schema` (or mutate `target` in place).
   */
  bindQuery<T = unknown>(schema?: DescMessage, target?: Message): T {
    return this.server._decQuery<T>(this.query, schema, target);
  }

  /**
   * Decode URL-encoded form body + query parameters into `schema` (or mutate `target` in place).
   */
  async bindForm<T = unknown>(schema?: DescMessage, target?: Message): Promise<T> {
    const body = await this.readBody();
    const merged: Record<string, string[]> = {};
    for (const [k, vals] of Object.entries(this.query)) {
      merged[k] = [...vals];
    }
    if (body.byteLength > 0) {
      const params = new URLSearchParams(utf8Decoder.decode(body));
      for (const [k, v] of params.entries()) {
        (merged[k] ?? (merged[k] = [])).push(v);
      }
    }
    try {
      if (schema && target) {
        encoding.decodeValuesInto(target, schema, merged);
        return target as T;
      }
      return encoding.decodeValues<T>(merged, schema);
    } catch (err) {
      const msg = err instanceof globalThis.Error ? err.message : String(err);
      throw errors.badRequest("CODEC", msg).withCause(err);
    }
  }

  /**
   * Send a complete unary HTTP response.
   */
  async sendRaw(statusCode: number, body: Uint8Array): Promise<void> {
    this._responseStarted = true;
    await this.responder.sendRaw(statusCode, this.replyHeader, body);
  }

  /**
   * Encode `v` using the server `responseEncoder` and send the HTTP response.
   */
  async result(statusCode: number, v: unknown, schema?: DescMessage): Promise<void> {
    const [code, data] = this.server._enc(this.header, this.replyHeader, statusCode, v, schema);
    await this.sendRaw(code, data);
  }

  /**
   * Send raw binary data with the given `Content-Type`.
   */
  async blob(statusCode: number, contentType: string, data: Uint8Array): Promise<void> {
    this.replyHeader.set("Content-Type", contentType);
    await this.sendRaw(statusCode, data);
  }

  /**
   * Send JSON-encoded data.
   */
  async json(statusCode: number, v: unknown): Promise<void> {
    this.replyHeader.set("Content-Type", "application/json");
    await this.sendRaw(statusCode, utf8Encoder.encode(JSON.stringify(v)));
  }

  /**
   * Send plain text response.
   */
  async string(statusCode: number, text: string): Promise<void> {
    this.replyHeader.set("Content-Type", "text/plain; charset=utf-8");
    await this.sendRaw(statusCode, utf8Encoder.encode(text));
  }
}
