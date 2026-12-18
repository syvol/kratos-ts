import * as grpc from "@grpc/grpc-js";
import { KubeDiscovery } from "../../contrib/registry/kubernetes/index.js";
import * as errors from "../../errors/index.js";
import type { Middleware } from "../../middleware/base.js";
import type { Discovery } from "../../registry/base.js";
import * as selector from "../../selector/index.js";
import { SCHEME_DISCOVERY, SCHEME_KUBERNETES, parseDiscoveryEndpoint } from "../http/calloption.js";

const SCHEME_GRPC = "grpc";
const SCHEME_GRPCS = "grpcs";

function stripGrpcScheme(endpoint: string): [string, boolean] {
  const raw = endpoint.trim();
  if (raw.startsWith("grpcs://")) {
    return [raw.slice("grpcs://".length), true];
  }
  if (raw.startsWith("grpc://")) {
    return [raw.slice("grpc://".length), false];
  }
  return [raw, false];
}

export interface GrpcChannelOptions {
  /** Default unary call timeout in milliseconds (default: 2000). Set <= 0 to disable. */
  timeoutMs?: number;
  /** Custom `@grpc/grpc-js` ChannelCredentials (defaults to insecure unless `grpcs://`). */
  credentials?: grpc.ChannelCredentials;
  /** Unary client middlewares. */
  middlewares?: readonly Middleware[];
  /** Stream client middlewares (executed on stream open). */
  streamMiddlewares?: readonly Middleware[];
  discovery?: Discovery;
  selectorBuilder?: selector.SelectorBuilder;
  nodeFilters?: readonly selector.NodeFilter[];
  subsetSize?: number;
  block?: boolean;
  /** Low-level `@grpc/grpc-js` ClientOptions / ChannelOptions. */
  channelOptions?: grpc.ClientOptions;
}

/**
 * Kratos gRPC ClientChannel managing direct connections or a Discovery + Selector SubChannelPool.
 */
export class ClientChannel implements AsyncDisposable {
  readonly endpoint: string;
  readonly timeoutMs: number;
  readonly middlewares: Middleware[];
  readonly streamMiddlewares: Middleware[];
  readonly nodeFilters: selector.NodeFilter[];

  private readonly credentials?: grpc.ChannelCredentials;
  private readonly channelOptions?: grpc.ClientOptions;
  private readonly subsetSize: number;
  private readonly block: boolean;
  private readonly isDiscovery: boolean;
  private readonly insecure: boolean;
  private readonly selectorInst: selector.Selector;
  private readonly resolver: selector.Resolver | null;
  private readonly ownedDiscovery: KubeDiscovery | null;

  private directClient: grpc.Client | null = null;
  private readonly subchannels = new Map<string, grpc.Client>();
  private started = false;
  private closed = false;

  constructor(endpoint: string, options?: GrpcChannelOptions) {
    this.endpoint = endpoint;
    this.timeoutMs = options?.timeoutMs ?? 2000;
    this.credentials = options?.credentials;
    this.middlewares = options?.middlewares ? [...options.middlewares] : [];
    this.streamMiddlewares = options?.streamMiddlewares ? [...options.streamMiddlewares] : [];
    this.nodeFilters = options?.nodeFilters ? [...options.nodeFilters] : [];
    this.subsetSize = options?.subsetSize ?? 25;
    this.block = options?.block ?? false;
    this.channelOptions = options?.channelOptions;

    const builder = options?.selectorBuilder ?? selector.globalSelector();
    this.selectorInst = builder.build();

    const discParsed = parseDiscoveryEndpoint(endpoint);
    if (discParsed !== null) {
      this.isDiscovery = true;
      this.insecure = this.credentials === undefined;
      let disc: Discovery | undefined = options?.discovery;
      if (discParsed.scheme === SCHEME_DISCOVERY && disc instanceof KubeDiscovery) {
        throw new Error(
          "KubeDiscovery uses the 'kubernetes://' scheme (e.g. 'kubernetes://service.namespace:port'), not 'discovery:///'",
        );
      }
      if (!disc && discParsed.scheme === SCHEME_KUBERNETES) {
        const autoKube = new KubeDiscovery();
        this.ownedDiscovery = autoKube;
        disc = autoKube;
      } else if (!disc) {
        throw new Error(
          `${discParsed.scheme}:/// endpoint ${JSON.stringify(endpoint)} requires a discovery instance`,
        );
      } else {
        this.ownedDiscovery = null;
      }
      this.resolver = new selector.Resolver(
        disc,
        discParsed.target,
        SCHEME_GRPC,
        this.selectorInst,
        {
          insecure: this.insecure,
          subsetSize: this.subsetSize,
          deduplicateEndpoints: true,
          onNodesUpdated: (nodes) => this.onNodesUpdated(nodes),
        },
      );
    } else {
      const raw = endpoint.trim();
      const hasScheme = raw.includes("://");
      const parsed = new URL(hasScheme ? raw : `${SCHEME_GRPC}://${raw}`);
      const scheme = parsed.protocol.endsWith(":") ? parsed.protocol.slice(0, -1) : parsed.protocol;
      this.isDiscovery = false;
      this.insecure = this.credentials === undefined && scheme !== SCHEME_GRPCS;
      this.ownedDiscovery = null;
      this.resolver = null;
    }
  }

  private createRawClient(target: string): grpc.Client {
    const creds = this.credentials
      ? this.credentials
      : this.insecure
        ? grpc.credentials.createInsecure()
        : grpc.credentials.createSsl();
    return new grpc.Client(target, creds, this.channelOptions);
  }

  private onNodesUpdated(nodes: selector.Node[]): void {
    const activeAddrs = new Set(nodes.map((n) => n.address));
    for (const [addr, client] of [...this.subchannels.entries()]) {
      if (!activeAddrs.has(addr)) {
        this.subchannels.delete(addr);
        try {
          client.close();
        } catch {
          // Ignore close errors for stale subchannels
        }
      }
    }
  }

  /** @internal */
  _pickSubchannel(callFilters: readonly selector.NodeFilter[]): [grpc.Client, selector.DoneFunc | null] {
    if (!this.isDiscovery) {
      if (this.directClient === null) {
        const [rawTarget] = stripGrpcScheme(this.endpoint);
        this.directClient = this.createRawClient(rawTarget);
      }
      return [this.directClient, null];
    }

    let node: selector.Node;
    let done: selector.DoneFunc;
    try {
      [node, done] = this.selectorInst.select({ nodeFilters: callFilters });
    } catch (err) {
      const msg = err instanceof globalThis.Error ? err.message : String(err);
      throw errors.serviceUnavailable("NODE_NOT_FOUND", msg).withCause(err);
    }

    let sub = this.subchannels.get(node.address);
    if (!sub) {
      sub = this.createRawClient(node.address);
      this.subchannels.set(node.address, sub);
    }
    return [sub, done];
  }

  async start(): Promise<void> {
    if (this.started) {
      return;
    }
    this.started = true;
    if (this.resolver !== null) {
      await this.resolver.start({ block: this.block, timeoutMs: this.timeoutMs });
    } else if (this.directClient === null) {
      const [rawTarget] = stripGrpcScheme(this.endpoint);
      this.directClient = this.createRawClient(rawTarget);
    }
  }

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
    if (this.directClient !== null) {
      this.directClient.close();
      this.directClient = null;
    }
    for (const client of this.subchannels.values()) {
      client.close();
    }
    this.subchannels.clear();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/**
 * Create and start an async Kratos gRPC ClientChannel.
 */
export async function newClient(endpoint: string, options?: GrpcChannelOptions): Promise<ClientChannel> {
  const ch = new ClientChannel(endpoint, options);
  await ch.start();
  return ch;
}

export const newChannel = newClient;
