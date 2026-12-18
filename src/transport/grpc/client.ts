import {
  create,
  fromBinary,
  isMessage,
  toBinary,
  type DescMessage,
  type DescMethod,
  type Message,
  type MessageInitShape,
  type MessageShape,
} from "@bufbuild/protobuf";
import type { GenService, GenServiceMethods } from "@bufbuild/protobuf/codegenv2";
import * as grpc from "@grpc/grpc-js";
import { registerSchema } from "../../encoding/base.js";
import * as errors from "../../errors/index.js";
import {
  Metadata,
  fromClientContext,
  fromServerContext,
  mergeToClientContext,
  withClientContext,
  withServerContext,
  type MetadataInit,
} from "../../metadata/index.js";
import * as middleware from "../../middleware/index.js";
import * as selector from "../../selector/index.js";
import { Header, withClientTransport, type HeaderInitInput } from "../index.js";
import type { ClientChannel } from "./channel.js";
import { GRPCTransport } from "./transport.js";

export interface GrpcCallOptions {
  /** Per-call timeout in milliseconds. */
  timeoutMs?: number;
  /** AbortSignal to cancel the RPC. */
  signal?: AbortSignal;
  /** Per-call Kratos client metadata merged into client context. */
  metadata?: MetadataInit;
  /** Raw initial gRPC request headers. */
  headers?: HeaderInitInput;
  /** Per-call Selector NodeFilters appended to channel filters. */
  nodeFilters?: readonly selector.NodeFilter[];
  /** Optional `@grpc/grpc-js` CallCredentials. */
  credentials?: grpc.CallCredentials;
}

function headerToGrpcMetadata(header: Header): grpc.Metadata {
  const md = new grpc.Metadata();
  for (const [key, value] of header.toGrpcMetadataEntries()) {
    if (key.endsWith("-bin")) {
      md.add(key, Buffer.from(value, "base64"));
    } else {
      md.add(key, value);
    }
  }
  return md;
}

function copyGrpcMetadataToHeader(md: grpc.Metadata | undefined, target: Header): void {
  if (!md) {
    return;
  }
  const internalRepr = (md as unknown as { internalRepr?: Map<string, Array<string | Buffer>> }).internalRepr;
  if (internalRepr instanceof Map) {
    for (const [k, vals] of internalRepr.entries()) {
      for (const v of vals) {
        if (typeof v === "string") {
          target.add(k, v);
        } else if (Buffer.isBuffer(v)) {
          target.add(k, v.toString("base64"));
        }
      }
    }
    return;
  }
  for (const [k, v] of Object.entries(md.getMap())) {
    if (typeof v === "string") {
      target.add(k, v);
    } else if (Buffer.isBuffer(v)) {
      target.add(k, v.toString("base64"));
    }
  }
}

function buildReplyMd(header: Header): selector.ReplyMD {
  return {
    get(key: string): string {
      return header.get(key);
    },
  };
}

function normalizeMessage<D extends DescMessage>(schema: D, input: MessageInitShape<D>): MessageShape<D> {
  if (isMessage(input, schema)) {
    return input as MessageShape<D>;
  }
  return create(schema, input) as MessageShape<D>;
}

function serializeWithSchema<D extends DescMessage>(schema: D): (value: MessageShape<D>) => Buffer {
  return (value: MessageShape<D>): Buffer => {
    const bytes = toBinary(schema, value);
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  };
}

function deserializeWithSchema<D extends DescMessage>(schema: D): (buf: Buffer) => MessageShape<D> {
  return (buf: Buffer): MessageShape<D> => {
    return fromBinary(schema, new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)) as MessageShape<D>;
  };
}

function buildGrpcCallOptions(effTimeoutMs: number | undefined, opts?: GrpcCallOptions): grpc.CallOptions {
  const callOpts: grpc.CallOptions = {};
  if (effTimeoutMs !== undefined && effTimeoutMs > 0) {
    callOpts.deadline = new Date(Date.now() + effTimeoutMs);
  }
  if (opts?.credentials) {
    callOpts.credentials = opts.credentials;
  }
  return callOpts;
}

function isIterableInput(
  v: unknown,
): v is AsyncIterable<unknown> | Iterable<unknown> {
  if (typeof v !== "object" || v === null) {
    return false;
  }
  return Symbol.asyncIterator in v || Symbol.iterator in v;
}

function runWithSnapshots<R>(
  tr: GRPCTransport,
  optsMetadata: MetadataInit | undefined,
  clientSnap: Metadata | undefined,
  serverSnap: Metadata | undefined,
  fn: () => R,
): R {
  const activeClient = fromClientContext() ?? clientSnap;
  const activeServer = fromServerContext() ?? serverSnap;

  const runPeer = () => selector.withPeerContext(() => fn());
  const runExtraMd = () =>
    optsMetadata !== undefined ? mergeToClientContext(optsMetadata, runPeer) : runPeer();
  const runServerMd = () =>
    activeServer ? withServerContext(activeServer, runExtraMd) : runExtraMd();
  const runClientMd = () =>
    activeClient ? withClientContext(activeClient, runServerMd) : runServerMd();
  return withClientTransport(tr, runClientMd);
}

/**
 * Awaitable unary gRPC call wrapper carrying metadata & cancel helpers.
 */
export interface GrpcUnaryCall<TReply> extends Promise<TReply> {
  cancel(): void;
  initialMetadata(): Promise<Header>;
  trailingMetadata(): Promise<Header>;
}

function createUnaryCall<I extends DescMessage, O extends DescMessage>(
  channel: ClientChannel,
  methodPath: string,
  inputSchema: I,
  outputSchema: O,
  req: MessageInitShape<I>,
  opts?: GrpcCallOptions,
): GrpcUnaryCall<MessageShape<O>> {
  const clientSnap = fromClientContext()?.clone();
  const serverSnap = fromServerContext()?.clone();
  const initialMdHeader = new Header();
  const trailingMdHeader = new Header();
  let rawCall: grpc.ClientUnaryCall | null = null;
  let cancelled = false;
  let resolveInitial!: (h: Header) => void;
  let resolveTrailing!: (h: Header) => void;
  let initialSettled = false;
  let trailingSettled = false;

  const initialPromise = new Promise<Header>((r) => {
    resolveInitial = r;
  });
  const trailingPromise = new Promise<Header>((r) => {
    resolveTrailing = r;
  });

  const settleMeta = (): void => {
    if (!initialSettled) {
      initialSettled = true;
      resolveInitial(initialMdHeader);
    }
    if (!trailingSettled) {
      trailingSettled = true;
      resolveTrailing(trailingMdHeader);
    }
  };

  const execute = async (): Promise<MessageShape<O>> => {
    await channel.start();
    const reqMsg = normalizeMessage(inputSchema, req);
    const seedHeader = opts?.headers ? new Header(opts.headers) : new Header();
    const combinedFilters = opts?.nodeFilters
      ? [...channel.nodeFilters, ...opts.nodeFilters]
      : [...channel.nodeFilters];
    const tr = new GRPCTransport({
      endpoint: channel.endpoint,
      operation: methodPath,
      requestHeader: seedHeader,
      nodeFilters: combinedFilters,
    });
    const effTimeoutMs =
      opts?.timeoutMs !== undefined ? opts.timeoutMs : channel.timeoutMs > 0 ? channel.timeoutMs : undefined;

    const inner = async (arg: unknown): Promise<MessageShape<O>> => {
      const [subch, done] = channel._pickSubchannel(tr.nodeFilters);
      const grpcMd = headerToGrpcMetadata(tr.requestHeader);
      const grpcCallOpts = buildGrpcCallOptions(effTimeoutMs, opts);

      return new Promise<MessageShape<O>>((resolve, reject) => {
        let finished = false;
        const finishDone = (err: unknown): void => {
          if (finished) {
            return;
          }
          finished = true;
          settleMeta();
          if (done !== null) {
            done({
              err,
              replyMd: buildReplyMd(tr.replyHeader),
              bytesSent: true,
              bytesReceived: err == null,
            });
          }
        };

        const call = subch.makeUnaryRequest<MessageShape<I>, MessageShape<O>>(
          methodPath,
          serializeWithSchema(inputSchema),
          deserializeWithSchema(outputSchema),
          arg as MessageShape<I>,
          grpcMd,
          grpcCallOpts,
          (rpcErr, response) => {
            if (opts?.signal) {
              opts.signal.removeEventListener("abort", onAbort);
            }
            if (rpcErr) {
              const kerr = errors.fromError(rpcErr) ?? errors.internalServer("GRPC_ERROR", rpcErr.message);
              finishDone(kerr);
              reject(kerr);
              return;
            }
            finishDone(undefined);
            resolve(response ?? (create(outputSchema) as MessageShape<O>));
          },
        );
        rawCall = call;

        const onAbort = (): void => {
          call.cancel();
        };
        if (opts?.signal) {
          if (opts.signal.aborted) {
            call.cancel();
          } else {
            opts.signal.addEventListener("abort", onAbort, { once: true });
          }
        }
        if (cancelled) {
          call.cancel();
        }

        call.on("metadata", (md: grpc.Metadata) => {
          copyGrpcMetadataToHeader(md, initialMdHeader);
          copyGrpcMetadataToHeader(md, tr.replyHeader);
          if (!initialSettled) {
            initialSettled = true;
            resolveInitial(initialMdHeader);
          }
        });

        call.on("status", (st: grpc.StatusObject) => {
          copyGrpcMetadataToHeader(st.metadata, trailingMdHeader);
          copyGrpcMetadataToHeader(st.metadata, tr.replyHeader);
          if (!trailingSettled) {
            trailingSettled = true;
            resolveTrailing(trailingMdHeader);
          }
        });
      });
    };

    const handler = channel.middlewares.length > 0 ? middleware.chain(...channel.middlewares)(inner) : inner;
    try {
      return (await runWithSnapshots(tr, opts?.metadata, clientSnap, serverSnap, () => handler(reqMsg))) as MessageShape<O>;
    } catch (err) {
      settleMeta();
      throw err;
    }
  };

  const promise = execute() as GrpcUnaryCall<MessageShape<O>>;
  promise.cancel = () => {
    cancelled = true;
    rawCall?.cancel();
  };
  promise.initialMetadata = () => initialPromise;
  promise.trailingMetadata = () => trailingPromise;
  return promise;
}

type StreamItem<T> =
  | { kind: "data"; value: T }
  | { kind: "end" }
  | { kind: "error"; err: errors.KratosError };

class StreamQueue<T> {
  private readonly items: StreamItem<T>[] = [];
  private readonly waiters: Array<(item: StreamItem<T>) => void> = [];
  private ended = false;

  push(item: StreamItem<T>): void {
    if (this.ended) {
      return;
    }
    if (item.kind === "end" || item.kind === "error") {
      this.ended = true;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
    } else {
      this.items.push(item);
    }
  }

  next(): Promise<StreamItem<T>> {
    if (this.items.length > 0) {
      return Promise.resolve(this.items.shift()!);
    }
    if (this.ended) {
      return Promise.resolve({ kind: "end" });
    }
    return new Promise<StreamItem<T>>((resolve) => {
      this.waiters.push(resolve);
    });
  }
}

/**
 * Server-streaming gRPC call supporting `read()`, `for await`, and `AsyncDisposable`.
 */
export class GrpcServerStreamCall<TReply> implements AsyncIterable<TReply>, AsyncDisposable {
  private readonly queue = new StreamQueue<TReply>();
  private readonly initialMdHeader = new Header();
  private readonly trailingMdHeader = new Header();
  private readonly clientSnap?: Metadata;
  private readonly serverSnap?: Metadata;
  private rawCall: grpc.ClientReadableStream<TReply> | null = null;
  private startPromise: Promise<void> | null = null;
  private done: selector.DoneFunc | null = null;
  private doneCalled = false;
  private tr: GRPCTransport | null = null;
  private cancelled = false;
  private onAbort?: () => void;

  constructor(
    private readonly channel: ClientChannel,
    private readonly methodPath: string,
    private readonly inputSchema: DescMessage,
    private readonly outputSchema: DescMessage,
    private readonly req: unknown,
    private readonly opts?: GrpcCallOptions,
  ) {
    this.clientSnap = fromClientContext()?.clone();
    this.serverSnap = fromServerContext()?.clone();
  }

  private finish(err: unknown): void {
    if (this.doneCalled) {
      return;
    }
    this.doneCalled = true;
    if (this.opts?.signal && this.onAbort) {
      this.opts.signal.removeEventListener("abort", this.onAbort);
    }
    if (this.done !== null) {
      this.done({
        err,
        replyMd: this.tr ? buildReplyMd(this.tr.replyHeader) : undefined,
        bytesSent: true,
        bytesReceived: err == null,
      });
    }
  }

  private async ensureStarted(): Promise<void> {
    if (this.startPromise !== null) {
      return this.startPromise;
    }
    this.startPromise = (async () => {
      await this.channel.start();
      const reqMsg = normalizeMessage(this.inputSchema, this.req as MessageInitShape<typeof this.inputSchema>);
      const seedHeader = this.opts?.headers ? new Header(this.opts.headers) : new Header();
      const combinedFilters = this.opts?.nodeFilters
        ? [...this.channel.nodeFilters, ...this.opts.nodeFilters]
        : [...this.channel.nodeFilters];
      const tr = new GRPCTransport({
        endpoint: this.channel.endpoint,
        operation: this.methodPath,
        requestHeader: seedHeader,
        nodeFilters: combinedFilters,
      });
      this.tr = tr;

      const open = async (arg: unknown): Promise<grpc.ClientReadableStream<TReply>> => {
        const [subch, done] = this.channel._pickSubchannel(tr.nodeFilters);
        this.done = done;
        const grpcMd = headerToGrpcMetadata(tr.requestHeader);
        const grpcCallOpts = buildGrpcCallOptions(this.opts?.timeoutMs, this.opts);
        return subch.makeServerStreamRequest(
          this.methodPath,
          serializeWithSchema(this.inputSchema),
          deserializeWithSchema(this.outputSchema) as (b: Buffer) => TReply,
          arg as Message,
          grpcMd,
          grpcCallOpts,
        );
      };

      const handler =
        this.channel.streamMiddlewares.length > 0
          ? middleware.chain(...this.channel.streamMiddlewares)(open)
          : open;

      let call: grpc.ClientReadableStream<TReply>;
      try {
        call = (await runWithSnapshots(tr, this.opts?.metadata, this.clientSnap, this.serverSnap, () =>
          handler(reqMsg),
        )) as grpc.ClientReadableStream<TReply>;
      } catch (err) {
        this.finish(err);
        throw err;
      }

      this.rawCall = call;

      this.onAbort = () => {
        call.cancel();
      };
      if (this.opts?.signal) {
        if (this.opts.signal.aborted) {
          call.cancel();
        } else {
          this.opts.signal.addEventListener("abort", this.onAbort, { once: true });
        }
      }
      if (this.cancelled) {
        call.cancel();
      }

      call.on("metadata", (md: grpc.Metadata) => {
        copyGrpcMetadataToHeader(md, this.initialMdHeader);
        copyGrpcMetadataToHeader(md, tr.replyHeader);
      });

      call.on("status", (st: grpc.StatusObject) => {
        copyGrpcMetadataToHeader(st.metadata, this.trailingMdHeader);
        copyGrpcMetadataToHeader(st.metadata, tr.replyHeader);
      });

      call.on("data", (msg: TReply) => {
        this.queue.push({ kind: "data", value: msg });
      });

      call.on("end", () => {
        this.finish(undefined);
        this.queue.push({ kind: "end" });
      });

      call.on("error", (rpcErr: grpc.ServiceError) => {
        const kerr = errors.fromError(rpcErr) ?? errors.internalServer("GRPC_ERROR", rpcErr.message);
        this.finish(kerr);
        this.queue.push({ kind: "error", err: kerr });
      });
    })();
    return this.startPromise;
  }

  async read(): Promise<TReply | undefined> {
    await this.ensureStarted();
    const item = await this.queue.next();
    if (item.kind === "data") {
      return item.value;
    }
    if (item.kind === "error") {
      throw item.err;
    }
    return undefined;
  }

  async initialMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.initialMdHeader;
  }

  async trailingMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.trailingMdHeader;
  }

  cancel(): void {
    this.cancelled = true;
    this.rawCall?.cancel();
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReply> {
    while (true) {
      const msg = await this.read();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
    this.finish(undefined);
  }
}

/**
 * Client-streaming gRPC call supporting both `AsyncIterable` input and imperative `write()` / `doneWriting()`.
 */
export class GrpcClientStreamCall<TReqInit, TReply>
  implements PromiseLike<TReply>, AsyncDisposable
{
  private readonly initialMdHeader = new Header();
  private readonly trailingMdHeader = new Header();
  private readonly clientSnap?: Metadata;
  private readonly serverSnap?: Metadata;
  private rawCall: grpc.ClientWritableStream<Message> | null = null;
  private startPromise: Promise<void> | null = null;
  private responsePromise: Promise<TReply>;
  private resolveResponse!: (val: TReply) => void;
  private rejectResponse!: (err: unknown) => void;
  private responseSettled = false;
  private done: selector.DoneFunc | null = null;
  private doneCalled = false;
  private tr: GRPCTransport | null = null;
  private cancelled = false;
  private pumpingPromise: Promise<void> | null = null;
  private onAbort?: () => void;

  constructor(
    private readonly channel: ClientChannel,
    private readonly methodPath: string,
    private readonly inputSchema: DescMessage,
    private readonly outputSchema: DescMessage,
    private readonly reqIterable?: AsyncIterable<TReqInit> | Iterable<TReqInit>,
    private readonly opts?: GrpcCallOptions,
  ) {
    this.clientSnap = fromClientContext()?.clone();
    this.serverSnap = fromServerContext()?.clone();
    this.responsePromise = new Promise<TReply>((resolve, reject) => {
      this.resolveResponse = resolve;
      this.rejectResponse = reject;
    });

    // If an iterable was passed upfront, kick off streaming immediately.
    if (this.reqIterable !== undefined) {
      this.pumpingPromise = this.pumpIterable(this.reqIterable);
    }
  }

  private finish(err: unknown): void {
    if (this.doneCalled) {
      return;
    }
    this.doneCalled = true;
    if (this.opts?.signal && this.onAbort) {
      this.opts.signal.removeEventListener("abort", this.onAbort);
    }
    if (this.done !== null) {
      this.done({
        err,
        replyMd: this.tr ? buildReplyMd(this.tr.replyHeader) : undefined,
        bytesSent: true,
        bytesReceived: err == null,
      });
    }
  }

  private settleError(err: unknown): void {
    if (!this.responseSettled) {
      this.responseSettled = true;
      this.rejectResponse(err);
    }
  }

  private async pumpIterable(iterable: AsyncIterable<TReqInit> | Iterable<TReqInit>): Promise<void> {
    try {
      await this.ensureStarted();
      for await (const item of iterable) {
        if (this.cancelled || this.responseSettled) {
          break;
        }
        await this.write(item);
      }
      if (!this.cancelled && !this.responseSettled) {
        await this.doneWriting();
      }
    } catch (err) {
      this.finish(err);
      this.settleError(err);
    }
  }

  private async ensureStarted(): Promise<grpc.ClientWritableStream<Message>> {
    if (this.rawCall !== null) {
      return this.rawCall;
    }
    if (this.startPromise !== null) {
      await this.startPromise;
      return this.rawCall!;
    }
    this.startPromise = (async () => {
      await this.channel.start();
      const seedHeader = this.opts?.headers ? new Header(this.opts.headers) : new Header();
      const combinedFilters = this.opts?.nodeFilters
        ? [...this.channel.nodeFilters, ...this.opts.nodeFilters]
        : [...this.channel.nodeFilters];
      const tr = new GRPCTransport({
        endpoint: this.channel.endpoint,
        operation: this.methodPath,
        requestHeader: seedHeader,
        nodeFilters: combinedFilters,
      });
      this.tr = tr;

      const open = async (_reqIter: unknown): Promise<grpc.ClientWritableStream<Message>> => {
        const [subch, done] = this.channel._pickSubchannel(tr.nodeFilters);
        this.done = done;
        const grpcMd = headerToGrpcMetadata(tr.requestHeader);
        const grpcCallOpts = buildGrpcCallOptions(this.opts?.timeoutMs, this.opts);

        return subch.makeClientStreamRequest<Message, TReply>(
          this.methodPath,
          serializeWithSchema(this.inputSchema),
          deserializeWithSchema(this.outputSchema) as (b: Buffer) => TReply,
          grpcMd,
          grpcCallOpts,
          (rpcErr, response) => {
            if (rpcErr) {
              const kerr = errors.fromError(rpcErr) ?? errors.internalServer("GRPC_ERROR", rpcErr.message);
              this.finish(kerr);
              this.settleError(kerr);
              return;
            }
            this.finish(undefined);
            if (!this.responseSettled) {
              this.responseSettled = true;
              this.resolveResponse(response ?? (create(this.outputSchema) as unknown as TReply));
            }
          },
        );
      };

      const handler =
        this.channel.streamMiddlewares.length > 0
          ? middleware.chain(...this.channel.streamMiddlewares)(open)
          : open;

      let call: grpc.ClientWritableStream<Message>;
      try {
        call = (await runWithSnapshots(tr, this.opts?.metadata, this.clientSnap, this.serverSnap, () =>
          handler(this.reqIterable ?? null),
        )) as grpc.ClientWritableStream<Message>;
      } catch (err) {
        this.finish(err);
        this.settleError(err);
        throw err;
      }

      this.rawCall = call;

      this.onAbort = () => {
        call.cancel();
      };
      if (this.opts?.signal) {
        if (this.opts.signal.aborted) {
          call.cancel();
        } else {
          this.opts.signal.addEventListener("abort", this.onAbort, { once: true });
        }
      }
      if (this.cancelled) {
        call.cancel();
      }

      call.on("metadata", (md: grpc.Metadata) => {
        copyGrpcMetadataToHeader(md, this.initialMdHeader);
        copyGrpcMetadataToHeader(md, tr.replyHeader);
      });

      call.on("status", (st: grpc.StatusObject) => {
        copyGrpcMetadataToHeader(st.metadata, this.trailingMdHeader);
        copyGrpcMetadataToHeader(st.metadata, tr.replyHeader);
      });

      // Prevent unhandled 'error' event on writable stream (callback handles final status).
      call.on("error", () => {});
    })();

    await this.startPromise;
    return this.rawCall!;
  }

  async write(msg: TReqInit): Promise<void> {
    const call = await this.ensureStarted();
    const normalized = normalizeMessage(this.inputSchema, msg as MessageInitShape<typeof this.inputSchema>);
    await new Promise<void>((resolve, reject) => {
      call.write(normalized as Message, (err?: Error | null) => {
        if (err) {
          reject(errors.fromError(err) ?? err);
        } else {
          resolve();
        }
      });
    });
  }

  async doneWriting(): Promise<void> {
    const call = await this.ensureStarted();
    await new Promise<void>((resolve) => {
      call.end();
      resolve();
    });
  }

  get response(): Promise<TReply> {
    return (async () => {
      await this.ensureStarted();
      if (this.pumpingPromise) {
        await this.pumpingPromise;
      }
      return this.responsePromise;
    })();
  }

  then<TResult1 = TReply, TResult2 = never>(
    onfulfilled?: ((value: TReply) => TResult1 | PromiseLike<TResult1>) | null,
    onrejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null,
  ): Promise<TResult1 | TResult2> {
    return this.response.then(onfulfilled, onrejected);
  }

  async initialMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.initialMdHeader;
  }

  async trailingMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.trailingMdHeader;
  }

  cancel(): void {
    this.cancelled = true;
    this.rawCall?.cancel();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    if (!this.responseSettled) {
      this.cancel();
    }
    this.finish(undefined);
  }
}

/**
 * Bidirectional-streaming gRPC call supporting `AsyncIterable` input, `write()`, `doneWriting()`, `read()`, and `for await`.
 */
export class GrpcBidiStreamCall<TReqInit, TReply>
  implements AsyncIterable<TReply>, AsyncDisposable
{
  private readonly queue = new StreamQueue<TReply>();
  private readonly initialMdHeader = new Header();
  private readonly trailingMdHeader = new Header();
  private readonly clientSnap?: Metadata;
  private readonly serverSnap?: Metadata;
  private rawCall: grpc.ClientDuplexStream<Message, TReply> | null = null;
  private startPromise: Promise<void> | null = null;
  private done: selector.DoneFunc | null = null;
  private doneCalled = false;
  private tr: GRPCTransport | null = null;
  private cancelled = false;
  private onAbort?: () => void;

  constructor(
    private readonly channel: ClientChannel,
    private readonly methodPath: string,
    private readonly inputSchema: DescMessage,
    private readonly outputSchema: DescMessage,
    private readonly reqIterable?: AsyncIterable<TReqInit> | Iterable<TReqInit>,
    private readonly opts?: GrpcCallOptions,
  ) {
    this.clientSnap = fromClientContext()?.clone();
    this.serverSnap = fromServerContext()?.clone();
    if (this.reqIterable !== undefined) {
      void this.pumpIterable(this.reqIterable);
    }
  }

  private finish(err: unknown): void {
    if (this.doneCalled) {
      return;
    }
    this.doneCalled = true;
    if (this.opts?.signal && this.onAbort) {
      this.opts.signal.removeEventListener("abort", this.onAbort);
    }
    if (this.done !== null) {
      this.done({
        err,
        replyMd: this.tr ? buildReplyMd(this.tr.replyHeader) : undefined,
        bytesSent: true,
        bytesReceived: err == null,
      });
    }
  }

  private async pumpIterable(iterable: AsyncIterable<TReqInit> | Iterable<TReqInit>): Promise<void> {
    try {
      await this.ensureStarted();
      for await (const item of iterable) {
        if (this.cancelled) {
          break;
        }
        await this.write(item);
      }
      if (!this.cancelled) {
        await this.doneWriting();
      }
    } catch (err) {
      const kerr = errors.fromError(err) ?? errors.internalServer("GRPC_ERROR", String(err));
      this.finish(kerr);
      this.queue.push({ kind: "error", err: kerr });
    }
  }

  private async ensureStarted(): Promise<grpc.ClientDuplexStream<Message, TReply>> {
    if (this.rawCall !== null) {
      return this.rawCall;
    }
    if (this.startPromise !== null) {
      await this.startPromise;
      return this.rawCall!;
    }
    this.startPromise = (async () => {
      await this.channel.start();
      const seedHeader = this.opts?.headers ? new Header(this.opts.headers) : new Header();
      const combinedFilters = this.opts?.nodeFilters
        ? [...this.channel.nodeFilters, ...this.opts.nodeFilters]
        : [...this.channel.nodeFilters];
      const tr = new GRPCTransport({
        endpoint: this.channel.endpoint,
        operation: this.methodPath,
        requestHeader: seedHeader,
        nodeFilters: combinedFilters,
      });
      this.tr = tr;

      const open = async (_reqIter: unknown): Promise<grpc.ClientDuplexStream<Message, TReply>> => {
        const [subch, done] = this.channel._pickSubchannel(tr.nodeFilters);
        this.done = done;
        const grpcMd = headerToGrpcMetadata(tr.requestHeader);
        const grpcCallOpts = buildGrpcCallOptions(this.opts?.timeoutMs, this.opts);
        return subch.makeBidiStreamRequest<Message, TReply>(
          this.methodPath,
          serializeWithSchema(this.inputSchema),
          deserializeWithSchema(this.outputSchema) as (b: Buffer) => TReply,
          grpcMd,
          grpcCallOpts,
        );
      };

      const handler =
        this.channel.streamMiddlewares.length > 0
          ? middleware.chain(...this.channel.streamMiddlewares)(open)
          : open;

      let call: grpc.ClientDuplexStream<Message, TReply>;
      try {
        call = (await runWithSnapshots(tr, this.opts?.metadata, this.clientSnap, this.serverSnap, () =>
          handler(this.reqIterable ?? null),
        )) as grpc.ClientDuplexStream<Message, TReply>;
      } catch (err) {
        this.finish(err);
        throw err;
      }

      this.rawCall = call;

      this.onAbort = () => {
        call.cancel();
      };
      if (this.opts?.signal) {
        if (this.opts.signal.aborted) {
          call.cancel();
        } else {
          this.opts.signal.addEventListener("abort", this.onAbort, { once: true });
        }
      }
      if (this.cancelled) {
        call.cancel();
      }

      call.on("metadata", (md: grpc.Metadata) => {
        copyGrpcMetadataToHeader(md, this.initialMdHeader);
        copyGrpcMetadataToHeader(md, tr.replyHeader);
      });

      call.on("status", (st: grpc.StatusObject) => {
        copyGrpcMetadataToHeader(st.metadata, this.trailingMdHeader);
        copyGrpcMetadataToHeader(st.metadata, tr.replyHeader);
      });

      call.on("data", (msg: TReply) => {
        this.queue.push({ kind: "data", value: msg });
      });

      call.on("end", () => {
        this.finish(undefined);
        this.queue.push({ kind: "end" });
      });

      call.on("error", (rpcErr: grpc.ServiceError) => {
        const kerr = errors.fromError(rpcErr) ?? errors.internalServer("GRPC_ERROR", rpcErr.message);
        this.finish(kerr);
        this.queue.push({ kind: "error", err: kerr });
      });
    })();

    await this.startPromise;
    return this.rawCall!;
  }

  async write(msg: TReqInit): Promise<void> {
    const call = await this.ensureStarted();
    const normalized = normalizeMessage(this.inputSchema, msg as MessageInitShape<typeof this.inputSchema>);
    await new Promise<void>((resolve, reject) => {
      call.write(normalized as Message, (err?: Error | null) => {
        if (err) {
          reject(errors.fromError(err) ?? err);
        } else {
          resolve();
        }
      });
    });
  }

  async doneWriting(): Promise<void> {
    const call = await this.ensureStarted();
    await new Promise<void>((resolve) => {
      call.end();
      resolve();
    });
  }

  async read(): Promise<TReply | undefined> {
    await this.ensureStarted();
    const item = await this.queue.next();
    if (item.kind === "data") {
      return item.value;
    }
    if (item.kind === "error") {
      throw item.err;
    }
    return undefined;
  }

  async initialMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.initialMdHeader;
  }

  async trailingMetadata(): Promise<Header> {
    await this.ensureStarted();
    return this.trailingMdHeader;
  }

  cancel(): void {
    this.cancelled = true;
    this.rawCall?.cancel();
  }

  async *[Symbol.asyncIterator](): AsyncIterator<TReply> {
    while (true) {
      const msg = await this.read();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
    this.finish(undefined);
  }
}

type MethodShapeToFn<M extends Pick<DescMethod, "input" | "output" | "methodKind">> =
  M["methodKind"] extends "unary"
    ? (req: MessageInitShape<M["input"]>, opts?: GrpcCallOptions) => GrpcUnaryCall<MessageShape<M["output"]>>
    : M["methodKind"] extends "server_streaming"
      ? (req: MessageInitShape<M["input"]>, opts?: GrpcCallOptions) => GrpcServerStreamCall<MessageShape<M["output"]>>
      : M["methodKind"] extends "client_streaming"
        ? (
            reqs?: AsyncIterable<MessageInitShape<M["input"]>> | Iterable<MessageInitShape<M["input"]>> | GrpcCallOptions,
            opts?: GrpcCallOptions,
          ) => GrpcClientStreamCall<MessageInitShape<M["input"]>, MessageShape<M["output"]>>
        : M["methodKind"] extends "bidi_streaming"
          ? (
              reqs?: AsyncIterable<MessageInitShape<M["input"]>> | Iterable<MessageInitShape<M["input"]>> | GrpcCallOptions,
              opts?: GrpcCallOptions,
            ) => GrpcBidiStreamCall<MessageInitShape<M["input"]>, MessageShape<M["output"]>>
          : never;

export type GrpcClient<S extends GenService<GenServiceMethods>> =
  S extends GenService<infer Methods>
    ? {
        [K in keyof Methods]: MethodShapeToFn<Methods[K]>;
      } & {
        [K in keyof Methods as Capitalize<K & string>]: MethodShapeToFn<Methods[K]>;
      }
    : never;

/**
 * Create a strongly-typed gRPC client directly from a `@bufbuild/protobuf` v2 `GenService` descriptor
 * and a Kratos `ClientChannel` — no separate gRPC code generation required.
 */
export function createClient<S extends GenService<GenServiceMethods>>(
  service: S,
  channel: ClientChannel,
): GrpcClient<S> {
  const clientObj: Record<string, unknown> = {};

  for (const method of service.methods) {
    registerSchema(method.input);
    registerSchema(method.output);
    const fullPath = `/${service.typeName}/${method.name}`;

    let fn: unknown;
    switch (method.methodKind) {
      case "unary":
        fn = (req: MessageInitShape<typeof method.input>, opts?: GrpcCallOptions) =>
          createUnaryCall(channel, fullPath, method.input, method.output, req, opts);
        break;
      case "server_streaming":
        fn = (req: MessageInitShape<typeof method.input>, opts?: GrpcCallOptions) =>
          new GrpcServerStreamCall(channel, fullPath, method.input, method.output, req, opts);
        break;
      case "client_streaming":
        fn = (
          reqsOrOpts?: AsyncIterable<unknown> | Iterable<unknown> | GrpcCallOptions,
          maybeOpts?: GrpcCallOptions,
        ) => {
          if (isIterableInput(reqsOrOpts)) {
            return new GrpcClientStreamCall(
              channel,
              fullPath,
              method.input,
              method.output,
              reqsOrOpts,
              maybeOpts,
            );
          }
          return new GrpcClientStreamCall(
            channel,
            fullPath,
            method.input,
            method.output,
            undefined,
            reqsOrOpts as GrpcCallOptions | undefined,
          );
        };
        break;
      case "bidi_streaming":
        fn = (
          reqsOrOpts?: AsyncIterable<unknown> | Iterable<unknown> | GrpcCallOptions,
          maybeOpts?: GrpcCallOptions,
        ) => {
          if (isIterableInput(reqsOrOpts)) {
            return new GrpcBidiStreamCall(
              channel,
              fullPath,
              method.input,
              method.output,
              reqsOrOpts,
              maybeOpts,
            );
          }
          return new GrpcBidiStreamCall(
            channel,
            fullPath,
            method.input,
            method.output,
            undefined,
            reqsOrOpts as GrpcCallOptions | undefined,
          );
        };
        break;
    }

    clientObj[method.localName] = fn;
    if (method.name !== method.localName) {
      clientObj[method.name] = fn;
    }
  }

  return clientObj as GrpcClient<S>;
}
