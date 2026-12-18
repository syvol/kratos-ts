import {
  create,
  fromBinary,
  isMessage,
  toBinary,
  type DescFile,
  type DescMessage,
  type DescMethod,
  type Message,
  type MessageInitShape,
  type MessageShape,
} from "@bufbuild/protobuf";
import type { GenService, GenServiceMethods } from "@bufbuild/protobuf/codegenv2";
import { FileDescriptorProtoSchema } from "@bufbuild/protobuf/wkt";
import * as grpc from "@grpc/grpc-js";
import { fromAppContext, withAppContext, type AppInfo } from "../../app.js";
import * as errors from "../../errors/index.js";
import {
  Health,
  HealthCheckRequestSchema,
  HealthCheckResponseSchema,
  HealthCheckResponse_ServingStatus,
  type HealthCheckRequest,
  type HealthCheckResponse,
} from "../../gen/grpc/health/v1/health_pb.js";
import {
  ServerReflection as ServerReflectionV1,
  ServerReflectionRequestSchema as ServerReflectionV1RequestSchema,
  ServerReflectionResponseSchema as ServerReflectionV1ResponseSchema,
  type ServerReflectionRequest as ServerReflectionV1Request,
  type ServerReflectionResponse as ServerReflectionV1Response,
} from "../../gen/grpc/reflection/v1/reflection_pb.js";
import {
  ServerReflection as ServerReflectionV1Alpha,
  ServerReflectionRequestSchema as ServerReflectionV1AlphaRequestSchema,
  ServerReflectionResponseSchema as ServerReflectionV1AlphaResponseSchema,
  type ServerReflectionRequest as ServerReflectionV1AlphaRequest,
  type ServerReflectionResponse as ServerReflectionV1AlphaResponse,
} from "../../gen/grpc/reflection/v1alpha/reflection_pb.js";
import * as middleware from "../../middleware/index.js";
import {
  Header,
  extractHostPort,
  parseHostPort,
  withServerTransport,
  type Endpointer,
  type Server as TransportServer,
} from "../index.js";
import { GRPCTransport } from "./transport.js";

export {
  Health,
  HealthCheckRequestSchema,
  HealthCheckResponseSchema,
  HealthCheckResponse_ServingStatus,
  HealthCheckResponse_ServingStatus as ServingStatus,
  ServerReflectionV1,
  ServerReflectionV1RequestSchema,
  ServerReflectionV1ResponseSchema,
  ServerReflectionV1Alpha,
  ServerReflectionV1AlphaRequestSchema,
  ServerReflectionV1AlphaResponseSchema,
};

export interface GrpcServerOptions {
  /** Bind address in `host:port` or `[ipv6]:port` form (default: `"0.0.0.0:0"`). */
  address?: string;
  /** Unary RPC timeout in milliseconds (default: 1000). Set <= 0 to disable. */
  timeoutMs?: number;
  /** Unary server middlewares. */
  middlewares?: readonly middleware.Middleware[];
  /** Stream server middlewares. */
  streamMiddlewares?: readonly middleware.Middleware[];
  /** `@grpc/grpc-js` ServerCredentials (defaults to insecure). */
  credentials?: grpc.ServerCredentials;
  /** Low-level `@grpc/grpc-js` ChannelOptions. */
  channelOptions?: grpc.ChannelOptions;
  /** Explicit advertized endpoint URL (overrides auto-detected `grpc(s)://host:port`). */
  endpoint?: string;
  /** Disable automatic `grpc.health.v1.Health` registration (default: false). */
  customHealth?: boolean;
  /** Disable automatic `grpc.reflection.v1` / `v1alpha` registration (default: false). */
  disableReflection?: boolean;
}

export interface GrpcServerWritableStream<TReplyInit> {
  send(msg: TReplyInit): Promise<void>;
  readonly cancelled: boolean;
}

export interface GrpcServerReadableStream<TReq> extends AsyncIterable<TReq> {
  recv(): Promise<TReq | undefined>;
}

export interface GrpcBidiServerStream<TReq, TReplyInit>
  extends GrpcServerReadableStream<TReq>,
    GrpcServerWritableStream<TReplyInit> {}

type GrpcMethodImplShape<M extends Pick<DescMethod, "input" | "output" | "methodKind">> =
  M["methodKind"] extends "unary"
    ? (
        req: MessageShape<M["input"]>,
      ) => Promise<MessageInitShape<M["output"]>> | MessageInitShape<M["output"]>
    : M["methodKind"] extends "server_streaming"
      ? (
          req: MessageShape<M["input"]>,
          stream: GrpcServerWritableStream<MessageInitShape<M["output"]>>,
        ) => Promise<void> | void | AsyncIterable<MessageInitShape<M["output"]>>
      : M["methodKind"] extends "client_streaming"
        ? (
            stream: GrpcServerReadableStream<MessageShape<M["input"]>>,
          ) => Promise<MessageInitShape<M["output"]>> | MessageInitShape<M["output"]>
        : M["methodKind"] extends "bidi_streaming"
          ? (
              stream: GrpcBidiServerStream<
                MessageShape<M["input"]>,
                MessageInitShape<M["output"]>
              >,
            ) => Promise<void> | void | AsyncIterable<MessageInitShape<M["output"]>>
          : never;

export type GrpcServiceImpl<S extends GenService<GenServiceMethods>> =
  S extends GenService<infer Methods>
    ? {
        [K in keyof Methods]?: GrpcMethodImplShape<Methods[K]>;
      } & {
        [K in keyof Methods as Capitalize<K & string>]?: GrpcMethodImplShape<Methods[K]>;
      }
    : never;

function headerFromGrpcMetadata(md?: grpc.Metadata): Header {
  const hdr = new Header();
  if (!md) {
    return hdr;
  }
  const internalRepr = (md as unknown as { internalRepr?: Map<string, Array<string | Buffer>> })
    .internalRepr;
  if (internalRepr instanceof Map) {
    for (const [k, vals] of internalRepr.entries()) {
      for (const v of vals) {
        if (typeof v === "string") {
          hdr.add(k, v);
        } else if (Buffer.isBuffer(v)) {
          hdr.add(k, v.toString("base64"));
        }
      }
    }
    return hdr;
  }
  for (const [k, v] of Object.entries(md.getMap())) {
    if (typeof v === "string") {
      hdr.add(k, v);
    } else if (Buffer.isBuffer(v)) {
      hdr.add(k, v.toString("base64"));
    }
  }
  return hdr;
}

function headerToGrpcMetadata(header: Header): grpc.Metadata {
  const md = new grpc.Metadata();
  for (const [k, v] of header.toGrpcMetadataEntries()) {
    if (k.endsWith("-bin")) {
      md.add(k, Buffer.from(v, "base64"));
    } else {
      md.add(k, v);
    }
  }
  return md;
}

function flushReplyHeaders(
  call: { sendMetadata(md: grpc.Metadata): void },
  replyHeader: Header,
): void {
  if (replyHeader.size === 0) {
    return;
  }
  try {
    call.sendMetadata(headerToGrpcMetadata(replyHeader));
  } catch {
    // Ignore if initial metadata was already sent
  }
}

function toGrpcErrorResponse(err: unknown): grpc.ServiceError {
  const kerr =
    errors.fromError(err) ??
    errors.internalServer(
      errors.UNKNOWN_REASON,
      err instanceof globalThis.Error ? err.message : String(err),
    );
  const trailing = new grpc.Metadata();
  trailing.add("grpc-status-details-bin", Buffer.from(kerr.toGrpcStatusBytes()));
  const out = new Error(kerr.message) as grpc.ServiceError;
  out.code = errors.toGrpcCode(kerr.code);
  out.details = kerr.message;
  out.metadata = trailing;
  return out;
}

function normalizeReply<D extends DescMessage>(
  schema: D,
  val: unknown,
): MessageShape<D> {
  if (isMessage(val, schema)) {
    return val as MessageShape<D>;
  }
  return create(schema, (val ?? {}) as MessageInitShape<D>) as MessageShape<D>;
}

function serSchema<D extends DescMessage>(schema: D): (val: MessageShape<D>) => Buffer {
  return (val: MessageShape<D>): Buffer => {
    const bytes = toBinary(schema, val);
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  };
}

function deserSchema<D extends DescMessage>(schema: D): (buf: Buffer) => MessageShape<D> {
  return (buf: Buffer): MessageShape<D> => {
    return fromBinary(
      schema,
      new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength),
    ) as MessageShape<D>;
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

type ReadableItem<T> = { kind: "data"; value: T } | { kind: "end" } | { kind: "error"; err: unknown };

class ServerReadableWrapper<T> implements GrpcServerReadableStream<T> {
  private readonly items: ReadableItem<T>[] = [];
  private readonly waiters: Array<(item: ReadableItem<T>) => void> = [];
  private ended = false;

  constructor(
    call: {
      on(event: "data", cb: (msg: T) => void): unknown;
      on(event: "end", cb: () => void): unknown;
      on(event: "error", cb: (err: Error) => void): unknown;
    },
  ) {
    call.on("data", (msg: T) => {
      this.push({ kind: "data", value: msg });
    });
    call.on("end", () => {
      this.push({ kind: "end" });
    });
    call.on("error", (err: Error) => {
      this.push({ kind: "error", err });
    });
  }

  private push(item: ReadableItem<T>): void {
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

  async recv(): Promise<T | undefined> {
    let item: ReadableItem<T>;
    if (this.items.length > 0) {
      item = this.items.shift()!;
    } else if (this.ended) {
      return undefined;
    } else {
      item = await new Promise<ReadableItem<T>>((resolve) => {
        this.waiters.push(resolve);
      });
    }
    if (item.kind === "data") {
      return item.value;
    }
    if (item.kind === "error") {
      throw item.err;
    }
    return undefined;
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    while (true) {
      const msg = await this.recv();
      if (msg === undefined) {
        return;
      }
      yield msg;
    }
  }
}

function isInternalGrpcMethod(methodPath: string): boolean {
  return (
    methodPath.startsWith("/grpc.health.v1.") ||
    methodPath.startsWith("/grpc.reflection.")
  );
}

/**
 * Kratos gRPC Server wrapping `@grpc/grpc-js` `grpc.Server` with typed `@bufbuild/protobuf` v2
 * service registration, Kratos Middlewares, Health (`grpc.health.v1`), and Reflection (`v1` & `v1alpha`).
 */
export class Server implements TransportServer, Endpointer {
  readonly grpcServer: grpc.Server;

  private readonly address: string;
  private readonly timeoutMs: number;
  private readonly credentials?: grpc.ServerCredentials;
  private readonly matcher = new middleware.Matcher();
  private readonly streamMatcher = new middleware.Matcher();
  private readonly customHealth: boolean;
  private readonly disableReflection: boolean;

  private endpointUrl: string | null;
  private bindPromise: Promise<string> | null = null;
  private boundAppInfo: AppInfo | undefined = undefined;

  private startedResolved = false;
  private startedPromise: Promise<void>;
  private resolveStarted!: () => void;

  private stoppedPromise: Promise<void> | null = null;
  private resolveStopped: (() => void) | null = null;

  // Health state
  private readonly healthMap = new Map<string, HealthCheckResponse_ServingStatus>([
    ["", HealthCheckResponse_ServingStatus.SERVING],
  ]);
  private readonly healthWatchers = new Map<
    string,
    Set<(status: HealthCheckResponse_ServingStatus) => void>
  >();

  // Reflection descriptor index
  private readonly serviceNames: string[] = [];
  private readonly filesByName = new Map<string, DescFile>();
  private readonly filesBySymbol = new Map<string, DescFile>();
  private reflectionRegistered = false;

  constructor(options?: GrpcServerOptions) {
    this.address = options?.address ?? "0.0.0.0:0";
    this.timeoutMs = options?.timeoutMs ?? 1000;
    this.credentials = options?.credentials;
    this.endpointUrl = options?.endpoint ?? null;
    this.customHealth = options?.customHealth ?? false;
    this.disableReflection = options?.disableReflection ?? false;

    if (options?.middlewares && options.middlewares.length > 0) {
      this.matcher.use(...options.middlewares);
    }
    if (options?.streamMiddlewares && options.streamMiddlewares.length > 0) {
      this.streamMatcher.use(...options.streamMiddlewares);
    }

    this.grpcServer = new grpc.Server(options?.channelOptions);
    this.startedPromise = new Promise<void>((resolve) => {
      this.resolveStarted = resolve;
    });

    if (!this.customHealth) {
      this.installBuiltinHealthService();
    }
  }

  /**
   * Attach unary middlewares to operations matching `selector`.
   */
  use(selector: string, ...ms: middleware.Middleware[]): void {
    this.matcher.add(selector, ...ms);
  }

  /**
   * Attach stream middlewares to operations matching `selector`.
   */
  useStream(selector: string, ...ms: middleware.Middleware[]): void {
    this.streamMatcher.add(selector, ...ms);
  }

  /**
   * Set serving status for `serviceName` (use `""` for overall server health).
   */
  setHealthStatus(serviceName: string, status: HealthCheckResponse_ServingStatus): void {
    this.healthMap.set(serviceName, status);
    const watchers = this.healthWatchers.get(serviceName);
    if (watchers) {
      for (const notify of [...watchers]) {
        notify(status);
      }
    }
  }

  private indexDescFile(file: DescFile): void {
    const filename = file.proto.name || `${file.name}.proto`;
    if (this.filesByName.has(filename)) {
      return;
    }
    this.filesByName.set(filename, file);

    for (const svc of file.services) {
      this.filesBySymbol.set(svc.typeName, file);
      for (const m of svc.methods) {
        this.filesBySymbol.set(`${svc.typeName}.${m.name}`, file);
      }
    }

    const walkMessages = (msgs: readonly DescMessage[]) => {
      for (const msg of msgs) {
        this.filesBySymbol.set(msg.typeName, file);
        for (const en of msg.nestedEnums) {
          this.filesBySymbol.set(en.typeName, file);
        }
        walkMessages(msg.nestedMessages);
      }
    };
    walkMessages(file.messages);

    for (const en of file.enums) {
      this.filesBySymbol.set(en.typeName, file);
    }

    for (const dep of file.dependencies) {
      this.indexDescFile(dep);
    }
  }

  private collectTransitiveDescriptorBytes(rootFile: DescFile): Uint8Array[] {
    const visited = new Set<string>();
    const out: Uint8Array[] = [];
    const visit = (file: DescFile) => {
      const name = file.proto.name || `${file.name}.proto`;
      if (visited.has(name)) {
        return;
      }
      visited.add(name);
      out.push(toBinary(FileDescriptorProtoSchema, file.proto));
      for (const dep of file.dependencies) {
        visit(dep);
      }
    };
    visit(rootFile);
    return out;
  }

  private recordServiceName(serviceName: string): void {
    if (serviceName && !this.serviceNames.includes(serviceName)) {
      this.serviceNames.push(serviceName);
    }
    if (!this.customHealth && serviceName) {
      this.setHealthStatus(serviceName, HealthCheckResponse_ServingStatus.SERVING);
    }
  }

  private runWithOptionalAppInfo<R>(fn: () => R): R {
    if (this.boundAppInfo && !fromAppContext()) {
      return withAppContext(this.boundAppInfo, fn);
    }
    return fn();
  }

  private installBuiltinHealthService(): void {
    this.recordServiceName(Health.typeName);
    this.indexDescFile(Health.file);

    const def: grpc.ServiceDefinition = {
      check: {
        path: `/${Health.typeName}/Check`,
        requestStream: false,
        responseStream: false,
        requestSerialize: serSchema(HealthCheckRequestSchema),
        requestDeserialize: deserSchema(HealthCheckRequestSchema),
        responseSerialize: serSchema(HealthCheckResponseSchema),
        responseDeserialize: deserSchema(HealthCheckResponseSchema),
      },
      watch: {
        path: `/${Health.typeName}/Watch`,
        requestStream: false,
        responseStream: true,
        requestSerialize: serSchema(HealthCheckRequestSchema),
        requestDeserialize: deserSchema(HealthCheckRequestSchema),
        responseSerialize: serSchema(HealthCheckResponseSchema),
        responseDeserialize: deserSchema(HealthCheckResponseSchema),
      },
    };

    const impl: grpc.UntypedServiceImplementation = {
      check: (
        call: grpc.ServerUnaryCall<HealthCheckRequest, HealthCheckResponse>,
        callback: grpc.sendUnaryData<HealthCheckResponse>,
      ) => {
        const svc = call.request.service;
        const status = this.healthMap.get(svc);
        if (status === undefined) {
          callback(toGrpcErrorResponse(errors.notFound("SERVICE_NOT_FOUND", `unknown service ${svc}`)));
          return;
        }
        callback(null, create(HealthCheckResponseSchema, { status }));
      },
      watch: (call: grpc.ServerWritableStream<HealthCheckRequest, HealthCheckResponse>) => {
        const svc = call.request.service;
        const initial =
          this.healthMap.get(svc) ?? HealthCheckResponse_ServingStatus.SERVICE_UNKNOWN;
        call.write(create(HealthCheckResponseSchema, { status: initial }));

        const listener = (st: HealthCheckResponse_ServingStatus) => {
          if (!call.cancelled) {
            call.write(create(HealthCheckResponseSchema, { status: st }));
          }
        };
        let set = this.healthWatchers.get(svc);
        if (!set) {
          set = new Set();
          this.healthWatchers.set(svc, set);
        }
        set.add(listener);

        const cleanup = () => {
          set?.delete(listener);
        };
        call.on("cancelled", cleanup);
        call.on("close", cleanup);
      },
    };

    this.grpcServer.addService(def, impl);
  }

  private installBuiltinReflectionServices(): void {
    if (this.disableReflection || this.reflectionRegistered) {
      return;
    }
    this.reflectionRegistered = true;

    this.recordServiceName(ServerReflectionV1.typeName);
    this.indexDescFile(ServerReflectionV1.file);
    this.recordServiceName(ServerReflectionV1Alpha.typeName);
    this.indexDescFile(ServerReflectionV1Alpha.file);

    const makeReflectionHandler = <
      TReq extends ServerReflectionV1Request | ServerReflectionV1AlphaRequest,
      TRep extends ServerReflectionV1Response | ServerReflectionV1AlphaResponse,
    >(
      repSchema: typeof ServerReflectionV1ResponseSchema | typeof ServerReflectionV1AlphaResponseSchema,
    ) => {
      return (call: grpc.ServerDuplexStream<TReq, TRep>) => {
        call.on("data", (req: TReq) => {
          const validHost = req.host;
          const mr = req.messageRequest;
          let messageResponse: TRep["messageResponse"];

          if (mr.case === "listServices") {
            messageResponse = {
              case: "listServicesResponse",
              value: {
                service: this.serviceNames.map((name) => ({ name })),
              },
            } as unknown as TRep["messageResponse"];
          } else if (mr.case === "fileByFilename") {
            const file = this.filesByName.get(mr.value);
            if (file) {
              messageResponse = {
                case: "fileDescriptorResponse",
                value: {
                  fileDescriptorProto: this.collectTransitiveDescriptorBytes(file),
                },
              } as unknown as TRep["messageResponse"];
            } else {
              messageResponse = {
                case: "errorResponse",
                value: {
                  errorCode: grpc.status.NOT_FOUND,
                  errorMessage: `file not found: ${mr.value}`,
                },
              } as unknown as TRep["messageResponse"];
            }
          } else if (mr.case === "fileContainingSymbol") {
            const cleanSymbol = mr.value.startsWith(".") ? mr.value.slice(1) : mr.value;
            const file = this.filesBySymbol.get(cleanSymbol);
            if (file) {
              messageResponse = {
                case: "fileDescriptorResponse",
                value: {
                  fileDescriptorProto: this.collectTransitiveDescriptorBytes(file),
                },
              } as unknown as TRep["messageResponse"];
            } else {
              messageResponse = {
                case: "errorResponse",
                value: {
                  errorCode: grpc.status.NOT_FOUND,
                  errorMessage: `symbol not found: ${mr.value}`,
                },
              } as unknown as TRep["messageResponse"];
            }
          } else {
            messageResponse = {
              case: "errorResponse",
              value: {
                errorCode: grpc.status.UNIMPLEMENTED,
                errorMessage: `unsupported reflection request: ${String(mr.case)}`,
              },
            } as unknown as TRep["messageResponse"];
          }

          const resp = create(repSchema as typeof ServerReflectionV1AlphaResponseSchema, {
            validHost,
            originalRequest: req as ServerReflectionV1AlphaRequest,
            messageResponse: messageResponse as ServerReflectionV1AlphaResponse["messageResponse"],
          });
          call.write(resp as unknown as TRep);
        });
        call.on("end", () => {
          call.end();
        });
      };
    };

    // Register grpc.reflection.v1.ServerReflection
    this.grpcServer.addService(
      {
        serverReflectionInfo: {
          path: `/${ServerReflectionV1.typeName}/ServerReflectionInfo`,
          requestStream: true,
          responseStream: true,
          requestSerialize: serSchema(ServerReflectionV1RequestSchema),
          requestDeserialize: deserSchema(ServerReflectionV1RequestSchema),
          responseSerialize: serSchema(ServerReflectionV1ResponseSchema),
          responseDeserialize: deserSchema(ServerReflectionV1ResponseSchema),
        },
      },
      {
        serverReflectionInfo: makeReflectionHandler<
          ServerReflectionV1Request,
          ServerReflectionV1Response
        >(ServerReflectionV1ResponseSchema),
      },
    );

    // Register grpc.reflection.v1alpha.ServerReflection
    this.grpcServer.addService(
      {
        serverReflectionInfo: {
          path: `/${ServerReflectionV1Alpha.typeName}/ServerReflectionInfo`,
          requestStream: true,
          responseStream: true,
          requestSerialize: serSchema(ServerReflectionV1AlphaRequestSchema),
          requestDeserialize: deserSchema(ServerReflectionV1AlphaRequestSchema),
          responseSerialize: serSchema(ServerReflectionV1AlphaResponseSchema),
          responseDeserialize: deserSchema(ServerReflectionV1AlphaResponseSchema),
        },
      },
      {
        serverReflectionInfo: makeReflectionHandler<
          ServerReflectionV1AlphaRequest,
          ServerReflectionV1AlphaResponse
        >(ServerReflectionV1AlphaResponseSchema),
      },
    );
  }

  /**
   * Register a strongly-typed service implementation using a `@bufbuild/protobuf` v2 `GenService`.
   * The same service implementation class can also be registered onto `http.Server`.
   */
  registerService<S extends GenService<GenServiceMethods>>(
    service: S,
    impl: GrpcServiceImpl<S>,
  ): void {
    this.recordServiceName(service.typeName);
    this.indexDescFile(service.file);

    const def: Record<string, grpc.MethodDefinition<Message, Message>> = {};
    const handlers: grpc.UntypedServiceImplementation = {};
    const implRec = impl as Record<string, unknown>;

    for (const method of service.methods) {
      const fullPath = `/${service.typeName}/${method.name}`;
      const isReqStream =
        method.methodKind === "client_streaming" || method.methodKind === "bidi_streaming";
      const isResStream =
        method.methodKind === "server_streaming" || method.methodKind === "bidi_streaming";

      def[method.localName] = {
        path: fullPath,
        requestStream: isReqStream,
        responseStream: isResStream,
        requestSerialize: serSchema(method.input),
        requestDeserialize: deserSchema(method.input),
        responseSerialize: serSchema(method.output),
        responseDeserialize: deserSchema(method.output),
      };

      const rawFn = implRec[method.localName] ?? implRec[method.name];
      const boundFn = typeof rawFn === "function" ? rawFn.bind(impl) : null;

      if (method.methodKind === "unary") {
        handlers[method.localName] = (
          call: grpc.ServerUnaryCall<Message, Message>,
          callback: grpc.sendUnaryData<Message>,
        ) => {
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });

          const run = async (): Promise<void> => {
            if (!boundFn) {
              throw errors.newError(501, "UNIMPLEMENTED", `method ${fullPath} not implemented`);
            }
            const ms = isInternalGrpcMethod(fullPath) ? [] : this.matcher.match(fullPath);
            const inner = async (req: unknown) => boundFn(req);
            const wrapped = ms.length > 0 ? middleware.chain(...ms)(inner) : inner;

            const rawOut =
              this.timeoutMs > 0
                ? await runWithTimeout(() => wrapped(call.request), this.timeoutMs)
                : await wrapped(call.request);
            const reply = normalizeReply(method.output, rawOut);
            flushReplyHeaders(call, tr.replyHeader);
            callback(null, reply);
          };

          void this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () =>
              run().catch((err) => {
                const finalErr =
                  err instanceof globalThis.Error && err.name === "TimeoutError"
                    ? errors.gatewayTimeout("DEADLINE_EXCEEDED", "request timeout").withCause(err)
                    : err;
                callback(toGrpcErrorResponse(finalErr));
              }),
            ),
          );
        };
      } else if (method.methodKind === "server_streaming") {
        handlers[method.localName] = (
          call: grpc.ServerWritableStream<Message, Message>,
        ) => {
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });

          let headersSent = false;
          const sendOne = async (rawItem: unknown): Promise<void> => {
            if (!headersSent) {
              headersSent = true;
              flushReplyHeaders(call, tr.replyHeader);
            }
            const msg = normalizeReply(method.output, rawItem);
            await new Promise<void>((resolve, reject) => {
              call.write(msg, (err?: Error | null) => {
                if (err) reject(err);
                else resolve();
              });
            });
          };

          const writable: GrpcServerWritableStream<unknown> = {
            send: sendOne,
            get cancelled() {
              return call.cancelled;
            },
          };

          const run = async (): Promise<void> => {
            if (!boundFn) {
              throw errors.newError(501, "UNIMPLEMENTED", `method ${fullPath} not implemented`);
            }
            const ms = isInternalGrpcMethod(fullPath) ? [] : this.streamMatcher.match(fullPath);
            const inner = async (req: unknown) => {
              const ret = boundFn(req, writable);
              if (
                ret != null &&
                typeof (ret as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function"
              ) {
                for await (const item of ret as AsyncIterable<unknown>) {
                  await sendOne(item);
                }
              } else {
                await ret;
              }
              if (!headersSent) {
                headersSent = true;
                flushReplyHeaders(call, tr.replyHeader);
              }
              return undefined;
            };
            const wrapped = ms.length > 0 ? middleware.chain(...ms)(inner) : inner;
            await wrapped(call.request);
            call.end();
          };

          void this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () =>
              run().catch((err) => {
                call.emit("error", toGrpcErrorResponse(err));
              }),
            ),
          );
        };
      } else if (method.methodKind === "client_streaming") {
        handlers[method.localName] = (
          call: grpc.ServerReadableStream<Message, Message>,
          callback: grpc.sendUnaryData<Message>,
        ) => {
          const readable = new ServerReadableWrapper<Message>(call);
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });

          const run = async (): Promise<void> => {
            if (!boundFn) {
              throw errors.newError(501, "UNIMPLEMENTED", `method ${fullPath} not implemented`);
            }
            const ms = isInternalGrpcMethod(fullPath) ? [] : this.streamMatcher.match(fullPath);
            const inner = async (streamArg: unknown) => boundFn(streamArg);
            const wrapped = ms.length > 0 ? middleware.chain(...ms)(inner) : inner;
            const rawOut = await wrapped(readable);
            const reply = normalizeReply(method.output, rawOut);
            flushReplyHeaders(call, tr.replyHeader);
            callback(null, reply);
          };

          void this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () =>
              run().catch((err) => {
                callback(toGrpcErrorResponse(err));
              }),
            ),
          );
        };
      } else {
        // bidi_streaming
        handlers[method.localName] = (
          call: grpc.ServerDuplexStream<Message, Message>,
        ) => {
          const readable = new ServerReadableWrapper<Message>(call);
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });

          let headersSent = false;
          const sendOne = async (rawItem: unknown): Promise<void> => {
            if (!headersSent) {
              headersSent = true;
              flushReplyHeaders(call, tr.replyHeader);
            }
            const msg = normalizeReply(method.output, rawItem);
            await new Promise<void>((resolve, reject) => {
              call.write(msg, (err?: Error | null) => {
                if (err) reject(err);
                else resolve();
              });
            });
          };

          const bidiStream: GrpcBidiServerStream<Message, unknown> = {
            recv: () => readable.recv(),
            [Symbol.asyncIterator]: () => readable[Symbol.asyncIterator](),
            send: sendOne,
            get cancelled() {
              return call.cancelled;
            },
          };

          const run = async (): Promise<void> => {
            if (!boundFn) {
              throw errors.newError(501, "UNIMPLEMENTED", `method ${fullPath} not implemented`);
            }
            const ms = isInternalGrpcMethod(fullPath) ? [] : this.streamMatcher.match(fullPath);
            const inner = async (streamArg: unknown) => {
              const ret = boundFn(streamArg);
              if (
                ret != null &&
                typeof (ret as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function"
              ) {
                for await (const item of ret as AsyncIterable<unknown>) {
                  await sendOne(item);
                }
              } else {
                await ret;
              }
              if (!headersSent) {
                headersSent = true;
                flushReplyHeaders(call, tr.replyHeader);
              }
              return undefined;
            };
            const wrapped = ms.length > 0 ? middleware.chain(...ms)(inner) : inner;
            await wrapped(bidiStream);
            call.end();
          };

          void this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () =>
              run().catch((err) => {
                call.emit("error", toGrpcErrorResponse(err));
              }),
            ),
          );
        };
      }
    }

    this.grpcServer.addService(def, handlers);
  }

  /**
   * Register a raw `@grpc/grpc-js` `ServiceDefinition` wrapped with Kratos server transport and middlewares.
   */
  addService(
    serviceDef: grpc.ServiceDefinition,
    implementation: grpc.UntypedServiceImplementation,
  ): void {
    const wrappedImpl: grpc.UntypedServiceImplementation = {};

    for (const [key, methodDef] of Object.entries(serviceDef)) {
      const fullPath = methodDef.path;
      const parts = fullPath.split("/").filter(Boolean);
      if (parts.length >= 1) {
        this.recordServiceName(parts[0]);
      }

      const origFn = implementation[key] ?? implementation[methodDef.originalName ?? ""];
      if (typeof origFn !== "function") {
        continue;
      }

      if (!methodDef.requestStream && !methodDef.responseStream) {
        wrappedImpl[key] = (
          call: grpc.ServerUnaryCall<unknown, unknown>,
          callback: grpc.sendUnaryData<unknown>,
        ) => {
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });
          const ms = isInternalGrpcMethod(fullPath) ? [] : this.matcher.match(fullPath);
          const inner = (req: unknown) =>
            new Promise<unknown>((resolve, reject) => {
              const callProxy = Object.assign(Object.create(call), { request: req });
              (origFn as grpc.handleUnaryCall<unknown, unknown>)(callProxy, (err, val) => {
                if (err) reject(err);
                else resolve(val);
              });
            });
          const wrapped = ms.length > 0 ? middleware.chain(...ms)(inner) : inner;

          void this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () =>
              (this.timeoutMs > 0
                ? runWithTimeout(() => wrapped(call.request), this.timeoutMs)
                : wrapped(call.request)
              )
                .then((res) => {
                  flushReplyHeaders(call, tr.replyHeader);
                  callback(null, res);
                })
                .catch((err) => {
                  const finalErr =
                    err instanceof globalThis.Error && err.name === "TimeoutError"
                      ? errors.gatewayTimeout("DEADLINE_EXCEEDED", "request timeout").withCause(err)
                      : err;
                  callback(toGrpcErrorResponse(finalErr));
                }),
            ),
          );
        };
      } else {
        // Streaming raw handlers execute inside ServerTransport & AppInfo context
        wrappedImpl[key] = (
          call: { metadata: grpc.Metadata },
          callback?: grpc.sendUnaryData<unknown>,
        ) => {
          const tr = new GRPCTransport({
            endpoint: this.endpointUrl ?? "",
            operation: fullPath,
            requestHeader: headerFromGrpcMetadata(call.metadata),
            replyHeader: new Header(),
          });
          this.runWithOptionalAppInfo(() =>
            withServerTransport(tr, () => {
              (origFn as (c: unknown, cb?: unknown) => void)(call, callback);
            }),
          );
        };
      }
    }

    this.grpcServer.addService(serviceDef, wrappedImpl);
  }

  private async listenAndEndpoint(): Promise<string> {
    if (this.bindPromise !== null) {
      return this.bindPromise;
    }

    this.bindPromise = (async () => {
      if (!this.disableReflection) {
        this.installBuiltinReflectionServices();
      }
      const [bindHost, bindPort] = parseHostPort(this.address);
      const bindAddr = bindHost.includes(":") ? `[${bindHost}]:${bindPort}` : `${bindHost}:${bindPort}`;
      const creds = this.credentials ?? grpc.ServerCredentials.createInsecure();

      const boundPort = await new Promise<number>((resolve, reject) => {
        this.grpcServer.bindAsync(bindAddr, creds, (err, port) => {
          if (err) {
            reject(err);
          } else {
            resolve(port);
          }
        });
      });

      if (boundPort === 0) {
        throw new Error(`gRPC server failed to bind address ${JSON.stringify(bindAddr)}`);
      }

      if (this.endpointUrl === null) {
        const hostPort = extractHostPort(this.address, boundPort);
        const scheme = this.credentials ? "grpcs" : "grpc";
        this.endpointUrl = `${scheme}://${hostPort}`;
      }
      return this.endpointUrl;
    })();

    return this.bindPromise;
  }

  /**
   * Return the advertizable server endpoint URL, lazily binding the port if needed.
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
   * Start serving gRPC traffic and block until `stop()` is called.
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

    if (!this.customHealth) {
      this.setHealthStatus("", HealthCheckResponse_ServingStatus.SERVING);
      for (const svc of this.serviceNames) {
        this.setHealthStatus(svc, HealthCheckResponse_ServingStatus.SERVING);
      }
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
   * Gracefully stop the gRPC server, transitioning health checks to `NOT_SERVING` first.
   */
  async stop(timeoutMs = 5000): Promise<void> {
    if (!this.customHealth) {
      for (const svc of [...this.healthMap.keys()]) {
        this.setHealthStatus(svc, HealthCheckResponse_ServingStatus.NOT_SERVING);
      }
    }

    const wasBound = this.bindPromise !== null;
    this.bindPromise = null;

    if (wasBound) {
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
            this.grpcServer.forceShutdown();
            finish();
          }, timeoutMs);
        }

        this.grpcServer.tryShutdown(() => {
          finish();
        });
      });
    } else {
      this.grpcServer.forceShutdown();
    }

    this.resolveStopped?.();
    this.resolveStopped = null;
  }
}

/**
 * Convenience helper registering a typed `@bufbuild/protobuf` v2 service onto `server`.
 */
export function registerService<S extends GenService<GenServiceMethods>>(
  server: Server,
  service: S,
  impl: GrpcServiceImpl<S>,
): void {
  server.registerService(service, impl);
}
