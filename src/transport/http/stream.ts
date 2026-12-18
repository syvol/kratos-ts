import { create, isMessage, type DescMessage, type Message, type MessageInitShape } from "@bufbuild/protobuf";
import type { IncomingMessage } from "node:http";
import WebSocket, { type RawData } from "ws";
import * as encoding from "../../encoding/index.js";
import * as errors from "../../errors/index.js";
import {
  Metadata,
  fromClientContext,
  fromServerContext,
  withClientContext,
  withServerContext,
  type MetadataInit,
} from "../../metadata/index.js";
import { HttpBodySchema } from "../../gen/google/api/httpbody_pb.js";
import { Header } from "../index.js";
import {
  contentType as contentTypeOpt,
  requestSchema as requestSchemaOpt,
  type HTTPCallOptionInput,
} from "./calloption.js";
import {
  bodyContentType,
  defaultStreamCodec,
  isHttpBody,
  isHttpBodySchema,
  streamCodecFromHeaders,
} from "./codec.js";
import type { Context } from "./context.js";
import { buildPath } from "./path.js";
import type { Client } from "./client.js";

export const SSE_CONTENT_TYPE = "text/event-stream";

export const WEBSOCKET_CONTROL_PREFIX = "\x1e";
export const WEBSOCKET_CONTROL_END = `${WEBSOCKET_CONTROL_PREFIX}end`;
export const WEBSOCKET_CONTROL_ERROR = `${WEBSOCKET_CONTROL_PREFIX}error:`;

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8");

function marshalStreamMessage(
  value: unknown,
  codec: encoding.Codec | undefined,
  schema?: DescMessage,
): Uint8Array {
  if (isHttpBody(value) || isHttpBodySchema(schema)) {
    const data = (value as { data?: Uint8Array } | null)?.data;
    return data instanceof Uint8Array ? data : new Uint8Array(0);
  }
  const c = codec ?? defaultStreamCodec();
  return c.marshal(value, schema);
}

function unmarshalStreamMessage<T>(
  data: Uint8Array,
  replySchema: DescMessage | undefined,
  codec: encoding.Codec | undefined,
): T {
  if (isHttpBodySchema(replySchema)) {
    return create(HttpBodySchema, { data }) as T;
  }
  const c = codec ?? defaultStreamCodec();
  return c.unmarshal<T>(data, replySchema);
}

function metadataFromHeader(header: Header): Metadata {
  const md = new Metadata();
  for (const [k, vals] of header.entries()) {
    for (const v of vals) {
      md.add(k, v);
    }
  }
  return md;
}

/**
 * Async SSE stream for HTTP server-streaming RPCs matching go-kratos/transport/http/stream.go.
 */
export class SSEClientStream<TReply> implements AsyncIterable<TReply>, AsyncDisposable {
  private readonly headerCarrier: Header;
  private readonly reader: ReadableStreamDefaultReader<Uint8Array> | null;
  private readonly lineDecoder = new TextDecoder("utf-8");
  private buffer = "";
  private pendingLines: string[] = [];
  private eofReached = false;
  private closed = false;

  constructor(
    private readonly response: Response,
    private readonly replySchema: DescMessage | undefined,
    private readonly decoder: encoding.Codec,
    private readonly onClose?: (err: unknown) => void,
  ) {
    this.headerCarrier = Header.fromHeaders(response.headers);
    this.reader = response.body ? response.body.getReader() : null;
  }

  header(): Metadata {
    return metadataFromHeader(this.headerCarrier);
  }

  private async nextLine(): Promise<string | null> {
    while (this.pendingLines.length === 0) {
      if (this.eofReached || !this.reader) {
        if (this.buffer.length > 0) {
          const tail = this.buffer.endsWith("\r") ? this.buffer.slice(0, -1) : this.buffer;
          this.buffer = "";
          return tail;
        }
        return null;
      }

      const { done, value } = await this.reader.read();
      if (done) {
        this.eofReached = true;
        const flushed = this.lineDecoder.decode();
        if (flushed) {
          this.buffer += flushed;
        }
        if (this.buffer.length > 0) {
          const lines = this.buffer.split("\n").map((l) => (l.endsWith("\r") ? l.slice(0, -1) : l));
          this.buffer = "";
          this.pendingLines.push(...lines);
        }
        continue;
      }

      if (value && value.byteLength > 0) {
        this.buffer += this.lineDecoder.decode(value, { stream: true });
        let nlIdx = this.buffer.indexOf("\n");
        while (nlIdx !== -1) {
          let line = this.buffer.slice(0, nlIdx);
          if (line.endsWith("\r")) {
            line = line.slice(0, -1);
          }
          this.pendingLines.push(line);
          this.buffer = this.buffer.slice(nlIdx + 1);
          nlIdx = this.buffer.indexOf("\n");
        }
      }
    }
    return this.pendingLines.shift()!;
  }

  private async readEvent(): Promise<[string, Uint8Array] | null> {
    let event = "";
    const dataLines: string[] = [];

    while (true) {
      const line = await this.nextLine();
      if (line === null) {
        if (event !== "" || dataLines.length > 0) {
          return [event, utf8Encoder.encode(dataLines.join("\n"))];
        }
        return null;
      }
      if (line === "") {
        if (event === "" && dataLines.length === 0) {
          continue;
        }
        return [event, utf8Encoder.encode(dataLines.join("\n"))];
      }
      if (line.startsWith(":")) {
        // SSE comment / heartbeat
        continue;
      }
      if (line.startsWith("event:")) {
        event = line.slice("event:".length).trim();
      } else if (line.startsWith("data:")) {
        let val = line.slice("data:".length);
        if (val.startsWith(" ")) {
          val = val.slice(1);
        }
        dataLines.push(val);
      }
    }
  }

  /**
   * Receive the next decoded SSE message, or `undefined` on clean EOF.
   */
  async recv(): Promise<TReply | undefined> {
    if (this.closed) {
      return undefined;
    }
    while (true) {
      let ev: [string, Uint8Array] | null;
      try {
        ev = await this.readEvent();
      } catch (err) {
        await this.close(err);
        throw err;
      }
      if (ev === null) {
        await this.close(undefined);
        return undefined;
      }

      const [eventName, payload] = ev;
      if (eventName === "" || eventName === "message") {
        try {
          return unmarshalStreamMessage<TReply>(payload, this.replySchema, this.decoder);
        } catch (err) {
          await this.close(err);
          throw err;
        }
      }

      if (eventName === "error") {
        let kerr: errors.KratosError;
        try {
          const st = unmarshalStreamMessage<errors.ErrorsStatus>(
            payload,
            errors.ErrorsStatusSchema,
            this.decoder,
          );
          if (st && (st.code || st.reason || st.message)) {
            kerr = errors.KratosError.fromProto(st, st.code || 500);
          } else {
            kerr = errors.internalServer("SSE_ERROR", utf8Decoder.decode(payload));
          }
        } catch {
          kerr = errors.internalServer("SSE_ERROR", utf8Decoder.decode(payload));
        }
        await this.close(kerr);
        throw kerr;
      }
    }
  }

  async close(err?: unknown): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    try {
      if (this.reader) {
        await this.reader.cancel();
      }
    } catch {
      // Ignore stream cancel errors on close
    } finally {
      this.onClose?.(err);
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReply> {
    while (true) {
      const msg = await this.recv();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
export interface WebSocketConnectOptions {
  headers: Record<string, string | string[]>;
  handshakeTimeoutMs?: number;
}

export interface OpenedWebSocket {
  socket: WebSocket;
  responseHeaders: Header;
  queue: WsQueue;
}

export type WebSocketFactory = (url: string, options: WebSocketConnectOptions) => Promise<OpenedWebSocket>;

type WsQueueItem =
  | { kind: "message"; data: Uint8Array; isBinary: boolean }
  | { kind: "close"; code: number; reason: string }
  | { kind: "error"; err: unknown };

function rawDataToUint8Array(data: RawData): Uint8Array {
  if (Buffer.isBuffer(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  if (data instanceof ArrayBuffer) {
    return new Uint8Array(data);
  }
  if (Array.isArray(data)) {
    const buf = Buffer.concat(data);
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  return new Uint8Array(0);
}

/**
 * Buffered async queue attached immediately to a `ws` socket before `"open"` completes
 * so frames sent immediately after HTTP 101 upgrade are never lost.
 */
export class WsQueue {
  private readonly items: WsQueueItem[] = [];
  private readonly waiters: Array<(item: WsQueueItem) => void> = [];

  push(item: WsQueueItem): void {
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
    } else {
      this.items.push(item);
    }
  }

  next(): Promise<WsQueueItem> {
    if (this.items.length > 0) {
      return Promise.resolve(this.items.shift()!);
    }
    return new Promise<WsQueueItem>((resolve) => {
      this.waiters.push(resolve);
    });
  }
}

/**
 * Default WebSocket dialer built on `ws` (Node.js & Bun compatible) with header propagation
 * and immediate message buffering.
 */
export function defaultWebSocketFactory(
  url: string,
  options: WebSocketConnectOptions,
): Promise<OpenedWebSocket> {
  return new Promise<OpenedWebSocket>((resolve, reject) => {
    const ws = new WebSocket(url, {
      headers: options.headers,
      handshakeTimeout:
        options.handshakeTimeoutMs && options.handshakeTimeoutMs > 0
          ? options.handshakeTimeoutMs
          : undefined,
    });

    const responseHeaders = new Header();
    const queue = new WsQueue();
    let settled = false;

    if (typeof (globalThis as { Bun?: unknown }).Bun === "undefined") {
      ws.on("upgrade", (res: IncomingMessage) => {
        for (const [k, v] of Object.entries(res.headers)) {
          if (typeof v === "string") {
            responseHeaders.add(k, v);
          } else if (Array.isArray(v)) {
            for (const item of v) {
              responseHeaders.add(k, item);
            }
          }
        }
      });
    }

    // Attach frame/close/error listeners BEFORE "open" resolves so early frames are queued safely.
    ws.on("message", (data: RawData, isBinary: boolean) => {
      queue.push({ kind: "message", data: rawDataToUint8Array(data), isBinary });
    });

    ws.on("close", (code: number, reason: Buffer) => {
      const reasonStr = reason.toString("utf-8");
      queue.push({ kind: "close", code, reason: reasonStr });
      if (!settled) {
        settled = true;
        reject(errors.internalServer("WEBSOCKET_CLOSED", `websocket closed during handshake (${code}): ${reasonStr}`));
      }
    });

    ws.on("error", (err: Error) => {
      if (!settled) {
        settled = true;
        reject(err);
      } else {
        queue.push({ kind: "error", err });
      }
    });

    ws.once("open", () => {
      if (!settled) {
        settled = true;
        resolve({ socket: ws, responseHeaders, queue });
      }
    });
  });
}

/**
 * Async WebSocket stream for HTTP client-streaming and bidirectional-streaming RPCs,
 * matching go-kratos v3 (`\x1eend` / `\x1eerror:` control frames).
 */
export class WebSocketClientStream<TReq, TReply> implements AsyncIterable<TReply>, AsyncDisposable {
  private sendClosed = false;
  private closed = false;

  constructor(
    private readonly ws: WebSocket,
    private readonly queue: WsQueue,
    private readonly replySchema: DescMessage | undefined,
    private readonly requestSchema: DescMessage | undefined,
    private readonly encoder: encoding.Codec,
    private readonly decoder: encoding.Codec,
    private readonly responseHeaders: Header,
    private readonly onClose?: (err: unknown) => void,
  ) {}

  header(): Metadata {
    return metadataFromHeader(this.responseHeaders);
  }

  private sendRaw(payload: string | Uint8Array): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      this.ws.send(payload, (err) => {
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      });
    });
  }

  /**
   * Send a single message frame over the WebSocket stream.
   */
  async send(msg: TReq): Promise<void> {
    if (this.sendClosed) {
      throw errors.internalServer("STREAM_CLOSED", "websocket client stream send side is closed");
    }
    if (this.closed) {
      throw errors.internalServer("STREAM_CLOSED", "websocket client stream is closed");
    }
    const data = marshalStreamMessage(msg, this.encoder, this.requestSchema);
    if (isHttpBody(msg) || isHttpBodySchema(this.requestSchema)) {
      await this.sendRaw(data);
    } else {
      await this.sendRaw(utf8Decoder.decode(data));
    }
  }

  /**
   * Signal end-of-client-stream via go-kratos control frame `"\x1eend"`.
   */
  async closeSend(): Promise<void> {
    if (this.sendClosed || this.closed) {
      return;
    }
    this.sendClosed = true;
    await this.sendRaw(WEBSOCKET_CONTROL_END);
  }

  /**
   * Receive the next server message frame, or `undefined` on clean EOF.
   */
  async recv(): Promise<TReply | undefined> {
    if (this.closed) {
      return undefined;
    }
    const item = await this.queue.next();
    if (item.kind === "close") {
      if (item.code === 1000 || item.code === 1001) {
        await this.close(undefined);
        return undefined;
      }
      const kerr = errors.internalServer(
        "WEBSOCKET_CLOSED",
        `websocket closed (${item.code}): ${item.reason}`,
      );
      await this.close(kerr);
      throw kerr;
    }

    if (item.kind === "error") {
      const kerr = errors.fromError(item.err) ?? errors.internalServer("WEBSOCKET_ERROR", String(item.err));
      await this.close(kerr);
      throw kerr;
    }

    const data = item.data;
    const text = utf8Decoder.decode(data);

    if (text === WEBSOCKET_CONTROL_END) {
      await this.close(undefined);
      return undefined;
    }
    if (text.startsWith(WEBSOCKET_CONTROL_ERROR)) {
      const errBody = text.slice(WEBSOCKET_CONTROL_ERROR.length);
      let kerr: errors.KratosError;
      try {
        const st = unmarshalStreamMessage<errors.ErrorsStatus>(
          utf8Encoder.encode(errBody),
          errors.ErrorsStatusSchema,
          this.decoder,
        );
        if (st && (st.code || st.reason || st.message)) {
          kerr = errors.KratosError.fromProto(st, st.code || 500);
        } else {
          kerr = errors.internalServer("WEBSOCKET_ERROR", errBody);
        }
      } catch {
        kerr = errors.internalServer("WEBSOCKET_ERROR", errBody);
      }
      await this.close(kerr);
      throw kerr;
    }

    try {
      return unmarshalStreamMessage<TReply>(data, this.replySchema, this.decoder);
    } catch (err) {
      await this.close(err);
      throw err;
    }
  }

  /**
   * Half-close client send side and receive the single final reply (client-streaming).
   */
  async closeAndRecv(): Promise<TReply> {
    await this.closeSend();
    try {
      const msg = await this.recv();
      if (msg === undefined) {
        throw errors.internalServer("STREAM_EOF", "unexpected EOF before receiving reply");
      }
      return msg;
    } finally {
      await this.close(undefined);
    }
  }

  async close(err?: unknown): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.sendClosed = true;
    try {
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close();
      }
    } catch {
      // Ignore close errors
    } finally {
      this.onClose?.(err);
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReply> {
    while (true) {
      const msg = await this.recv();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
export interface LazyWebSocketStreamConfig {
  hasBody?: boolean;
  bodyField?: string;
  bodyLocalName?: string;
  bodyQueryName?: string;
  bodyMessage?: boolean;
  bodyHttpBody?: boolean;
  requestSchema?: DescMessage;
  bodySchema?: DescMessage;
}

/**
 * Lazy-opening WebSocket stream wrapper used by generated HTTP clients.
 * Defers path building and WebSocket handshake until the first `send()` (or `recv()`/`closeSend()`).
 */
export class LazyWebSocketClientStream<TReq, TReply>
  implements AsyncIterable<TReply>, AsyncDisposable
{
  private stream: WebSocketClientStream<unknown, TReply> | null = null;
  private readonly clientMdSnapshot?: Metadata;
  private readonly serverMdSnapshot?: Metadata;

  constructor(
    private readonly client: Client,
    private readonly pattern: string,
    private readonly replySchema: DescMessage | undefined,
    private readonly opts: readonly HTTPCallOptionInput[],
    private readonly config: LazyWebSocketStreamConfig = {},
  ) {
    this.clientMdSnapshot = fromClientContext()?.clone();
    this.serverMdSnapshot = fromServerContext()?.clone();
  }

  private normalizeRequest(msg: TReq): unknown {
    const reqSchema = this.config.requestSchema;
    if (!reqSchema) {
      return msg;
    }
    return isMessage(msg, reqSchema)
      ? msg
      : create(reqSchema, msg as MessageInitShape<typeof reqSchema>);
  }

  private extractBodyPayload(normalizedMsg: unknown): unknown {
    const prop = this.config.bodyLocalName || this.config.bodyField;
    if (this.config.bodyMessage && prop && prop !== "*") {
      return (normalizedMsg as Record<string, unknown>)[prop];
    }
    return normalizedMsg;
  }

  private async open(firstMsg: unknown): Promise<WebSocketClientStream<unknown, TReply>> {
    if (this.stream !== null) {
      return this.stream;
    }

    const callOpts: HTTPCallOptionInput[] = [...this.opts];
    const frameSchema =
      this.config.bodyMessage && this.config.bodySchema
        ? this.config.bodySchema
        : this.config.requestSchema;
    if (frameSchema) {
      callOpts.unshift(requestSchemaOpt(frameSchema));
    }

    if (this.config.bodyHttpBody && firstMsg != null) {
      const payload =
        this.config.bodyLocalName && this.config.bodyField !== "*"
          ? (firstMsg as Record<string, unknown>)[this.config.bodyLocalName]
          : firstMsg;
      callOpts.unshift(contentTypeOpt(bodyContentType(payload)));
    }

    let path: string;
    if (this.config.hasBody) {
      if (!this.config.bodyField || this.config.bodyField === "*") {
        path = buildPath(this.pattern, firstMsg, { schema: this.config.requestSchema });
      } else {
        path = buildPath(this.pattern, firstMsg, {
          schema: this.config.requestSchema,
          queryParams: true,
          omitFields: [this.config.bodyQueryName || this.config.bodyField],
        });
      }
    } else {
      path = buildPath(this.pattern, firstMsg, {
        schema: this.config.requestSchema,
        queryParams: true,
      });
    }

    const dial = () => this.client.websocket<unknown, TReply>(path, this.replySchema, ...callOpts);

    const activeClientMd = fromClientContext();
    const activeServerMd = fromServerContext();
    const runWithServer = () =>
      !activeServerMd && this.serverMdSnapshot
        ? withServerContext(this.serverMdSnapshot, dial)
        : dial();
    this.stream = await (
      !activeClientMd && this.clientMdSnapshot
        ? withClientContext(this.clientMdSnapshot, runWithServer)
        : runWithServer()
    );
    return this.stream;
  }

  header(): Metadata {
    return this.stream ? this.stream.header() : new Metadata();
  }

  async send(msg: TReq): Promise<void> {
    const normalized = this.normalizeRequest(msg);
    const stream = await this.open(normalized);
    const payload = this.extractBodyPayload(normalized);
    await stream.send(payload);
  }

  async closeSend(): Promise<void> {
    const stream = await this.open(null);
    await stream.closeSend();
  }

  async recv(): Promise<TReply | undefined> {
    const stream = await this.open(null);
    return stream.recv();
  }

  async closeAndRecv(): Promise<TReply> {
    const stream = await this.open(null);
    return stream.closeAndRecv();
  }

  async close(err?: unknown): Promise<void> {
    if (this.stream !== null) {
      await this.stream.close(err);
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReply> {
    while (true) {
      const msg = await this.recv();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

// ---------- Server-side HTTP streams (SSE & WebSocket, matching go-kratos/transport/http/stream.go) ----------

/**
 * Async SSE server stream for HTTP server-streaming RPCs.
 */
export class SSEServerStream<TReply> {
  private readonly encoder: encoding.Codec;
  private started = false;
  private closed = false;

  constructor(
    private readonly ctx: Context,
    private readonly replySchema?: DescMessage,
  ) {
    this.encoder = streamCodecFromHeaders(ctx.header, "Accept", "Content-Type");
  }

  setHeader(md: MetadataInit): void {
    const normalized = md instanceof Metadata ? md : new Metadata(md);
    for (const [k, vals] of normalized.entries()) {
      for (const v of vals) {
        this.ctx.replyHeader.add(k, v);
      }
    }
  }

  async sendHeader(md?: MetadataInit): Promise<void> {
    if (md !== undefined) {
      this.setHeader(md);
    }
    await this.startSSE();
  }

  private async startSSE(): Promise<void> {
    if (this.started) {
      return;
    }
    this.started = true;
    this.ctx.markResponseStarted();
    const hdr = this.ctx.replyHeader;
    hdr.set("Content-Type", SSE_CONTENT_TYPE);
    hdr.set("Cache-Control", "no-cache");
    hdr.set("Connection", "keep-alive");
    hdr.set("X-Accel-Buffering", "no");
    await this.ctx._getResponder().startStream(200, hdr);
  }

  private async sendEvent(event: string, payload: unknown, schema?: DescMessage): Promise<void> {
    const data = marshalStreamMessage(payload, this.encoder, schema);
    await this.startSSE();
    const text = utf8Decoder.decode(data);
    let chunk = `event: ${event}\n`;
    for (const line of text.split("\n")) {
      chunk += `data: ${line}\n`;
    }
    chunk += "\n";
    await this.ctx._getResponder().writeStreamChunk(utf8Encoder.encode(chunk));
  }

  /**
   * Send a single message as an SSE `message` event.
   */
  async send(msg: TReply): Promise<void> {
    if (this.closed) {
      throw errors.internalServer("STREAM_CLOSED", "SSE server stream is closed");
    }
    const payload =
      this.replySchema && !isMessage(msg, this.replySchema)
        ? create(this.replySchema, msg as MessageInitShape<typeof this.replySchema>)
        : msg;
    await this.sendEvent("message", payload, this.replySchema);
  }

  /**
   * Finalize the SSE stream. Re-throws `err` if headers were not sent yet so `http.Server`
   * encodes it as a regular non-200 HTTP error response.
   */
  async close(err?: unknown): Promise<void> {
    if (this.closed) {
      return;
    }
    if (err != null && !this.started) {
      this.closed = true;
      throw err;
    }
    this.closed = true;
    if (err != null) {
      const se = errors.fromError(err);
      const payload = se
        ? se.toProto()
        : errors.internalServer("SSE_ERROR", err instanceof globalThis.Error ? err.message : String(err)).toProto();
      await this.sendEvent("error", payload, errors.ErrorsStatusSchema);
    } else {
      await this.startSSE();
    }
    await this.ctx._getResponder().endStream();
  }
}

/**
 * Create a new `SSEServerStream` bound to `ctx`.
 */
export function newSSEServerStream<TReply = unknown>(
  ctx: Context,
  replySchema?: DescMessage,
): SSEServerStream<TReply> {
  return new SSEServerStream<TReply>(ctx, replySchema);
}

export interface WebSocketServerStreamOptions {
  replySchema?: DescMessage;
  bodyField?: string;
  bodyLocalName?: string;
  bodySchema?: DescMessage;
}

/**
 * Async WebSocket server stream for HTTP client-streaming and bidirectional-streaming RPCs.
 */
export class WebSocketServerStream<TReq, TReply> implements AsyncIterable<TReq> {
  private readonly encoder: encoding.Codec;
  private readonly decoder: encoding.Codec;
  private readonly replySchema?: DescMessage;
  private readonly bodyField: string;
  private readonly bodyLocalName: string;
  private readonly bodySchema?: DescMessage;

  private ws: WebSocket | null = null;
  private queue: WsQueue | null = null;
  private accepted = false;
  private disconnected = false;
  private closed = false;
  private _sentAny = false;

  constructor(
    private readonly ctx: Context,
    private readonly reqSchema: DescMessage,
    options?: WebSocketServerStreamOptions,
  ) {
    this.replySchema = options?.replySchema;
    this.bodyField = options?.bodyField ?? "";
    this.bodyLocalName = options?.bodyLocalName ?? this.bodyField;
    this.bodySchema = options?.bodySchema;
    this.encoder = streamCodecFromHeaders(ctx.header, "Accept", "Content-Type");
    this.decoder = streamCodecFromHeaders(ctx.header, "Content-Type", "Accept");
  }

  get sentAny(): boolean {
    return this._sentAny;
  }

  async accept(): Promise<void> {
    if (this.accepted) {
      return;
    }
    const upgrade = this.ctx._getResponder().upgrade;
    if (!this.ctx.isWebSocket || !upgrade) {
      throw errors.badRequest("WEBSOCKET_REQUIRED", "endpoint requires a WebSocket upgrade");
    }

    const { req, socket, head, wss } = upgrade;
    const replyHeader = this.ctx.replyHeader;
    const onHeaders = (headers: string[], incoming: IncomingMessage) => {
      if (incoming !== req) {
        return;
      }
      for (const [k, v] of replyHeader.toTupleList()) {
        headers.push(`${k}: ${v}`);
      }
    };
    wss.on("headers", onHeaders);

    try {
      await new Promise<void>((resolve, reject) => {
        try {
          wss.handleUpgrade(req, socket, head, (ws) => {
            const queue = new WsQueue();
            ws.on("message", (data: RawData, isBinary: boolean) => {
              queue.push({ kind: "message", data: rawDataToUint8Array(data), isBinary });
            });
            ws.on("close", (code: number, reason: Buffer) => {
              this.disconnected = true;
              queue.push({ kind: "close", code, reason: reason.toString("utf-8") });
            });
            ws.on("error", (err: Error) => {
              queue.push({ kind: "error", err });
            });
            this.ws = ws;
            this.queue = queue;
            this.accepted = true;
            this.ctx.markResponseStarted();
            resolve();
          });
        } catch (err) {
          reject(err);
        }
      });
    } finally {
      wss.off("headers", onHeaders);
    }
  }

  private sendRaw(payload: string | Uint8Array): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (!this.ws) {
        reject(errors.internalServer("STREAM_CLOSED", "websocket server stream not accepted"));
        return;
      }
      this.ws.send(payload, (err) => {
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      });
    });
  }

  /**
   * Receive and decode the next client frame (binding query & path vars), or `undefined` on EOF.
   */
  async recv(): Promise<TReq | undefined> {
    if (this.closed || !this.queue) {
      return undefined;
    }
    const item = await this.queue.next();
    if (item.kind === "close") {
      this.disconnected = true;
      return undefined;
    }
    if (item.kind === "error") {
      throw errors.fromError(item.err) ?? errors.internalServer("WEBSOCKET_ERROR", String(item.err));
    }

    const data = item.data;
    const textVal = utf8Decoder.decode(data);
    if (textVal === WEBSOCKET_CONTROL_END) {
      return undefined;
    }
    if (textVal.startsWith(WEBSOCKET_CONTROL_ERROR)) {
      throw errors.internalServer(
        "WEBSOCKET_ERROR",
        textVal.slice(WEBSOCKET_CONTROL_ERROR.length),
      );
    }

    let out: Message;
    if (this.bodyLocalName && this.bodyField !== "*" && this.bodySchema) {
      out = create(this.reqSchema);
      const subDecoded = unmarshalStreamMessage<unknown>(data, this.bodySchema, this.decoder);
      (out as unknown as Record<string, unknown>)[this.bodyLocalName] = subDecoded;
    } else {
      out = unmarshalStreamMessage<Message>(data, this.reqSchema, this.decoder);
    }

    this.ctx.bindQuery(this.reqSchema, out);
    this.ctx.bindVars(this.reqSchema, out);
    return out as TReq;
  }

  /**
   * Encode and send a reply message frame.
   */
  async send(msg: TReply): Promise<void> {
    if (this.closed || this.disconnected || !this.ws) {
      throw errors.internalServer("STREAM_CLOSED", "websocket server stream is closed");
    }
    const payload =
      this.replySchema && !isMessage(msg, this.replySchema)
        ? create(this.replySchema, msg as MessageInitShape<typeof this.replySchema>)
        : msg;
    const data = marshalStreamMessage(payload, this.encoder, this.replySchema);
    this._sentAny = true;
    if (isHttpBody(payload) || isHttpBodySchema(this.replySchema)) {
      await this.sendRaw(data);
    } else {
      await this.sendRaw(utf8Decoder.decode(data));
    }
  }

  /**
   * Send final reply for client-streaming RPC.
   */
  async sendAndClose(msg: TReply): Promise<void> {
    await this.send(msg);
  }

  /**
   * Close the WebSocket stream, sending `\x1eerror:` frame if `err` is provided.
   */
  async close(err?: unknown): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    if (this.disconnected || !this.accepted || !this.ws) {
      return;
    }
    try {
      if (this.ws.readyState === WebSocket.OPEN) {
        if (err != null) {
          const se = errors.fromError(err);
          const errText = se
            ? utf8Decoder.decode(
                marshalStreamMessage(se.toProto(), this.encoder, errors.ErrorsStatusSchema),
              )
            : err instanceof globalThis.Error
              ? err.message
              : String(err);
          await this.sendRaw(`${WEBSOCKET_CONTROL_ERROR}${errText}`);
          this.ws.close(1011);
        } else {
          await this.sendRaw(WEBSOCKET_CONTROL_END);
          this.ws.close(1000);
        }
      }
    } catch {
      // Ignore socket close errors
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReq> {
    while (true) {
      const msg = await this.recv();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }
}

/**
 * Accept a WebSocket upgrade on `ctx` and return a `WebSocketServerStream`.
 */
export async function newWebSocketServerStream<TReq = unknown, TReply = unknown>(
  ctx: Context,
  reqSchema: DescMessage,
  options?: WebSocketServerStreamOptions,
): Promise<WebSocketServerStream<TReq, TReply>> {
  const stream = new WebSocketServerStream<TReq, TReply>(ctx, reqSchema, options);
  await stream.accept();
  return stream;
}
