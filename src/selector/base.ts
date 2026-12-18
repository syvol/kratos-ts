import { createContextKey, type Context } from "../context/index.js";
import * as errors from "../errors/index.js";
import type { ServiceInstance } from "../registry/base.js";

export const ERR_NO_AVAILABLE = errors.serviceUnavailable("no_available_node", "");

export interface ReplyMD {
  get(key: string): string;
}

export interface DoneInfo {
  err?: unknown;
  replyMd?: ReplyMD;
  bytesSent?: boolean;
  bytesReceived?: boolean;
}

export type DoneFunc = (info: DoneInfo) => void;

export interface Node {
  readonly scheme: string;
  readonly address: string;
  readonly serviceName: string;
  readonly initialWeight: number | null;
  readonly version: string;
  readonly metadata: Record<string, string>;
}

export interface WeightedNode extends Node {
  raw(): Node;
  weight(): number;
  pick(): DoneFunc;
  pickElapsedNs(): bigint;
}

export interface WeightedNodeBuilder {
  build(node: Node): WeightedNode;
}

export type NodeFilter = (nodes: Node[]) => Node[];

export interface Balancer {
  pick(nodes: WeightedNode[]): [WeightedNode, DoneFunc];
}

export interface BalancerBuilder {
  build(): Balancer;
}

export interface Rebalancer {
  apply(nodes: readonly Node[]): void;
}

export interface Selector extends Rebalancer {
  select(options?: { nodeFilters?: readonly NodeFilter[] }): [Node, DoneFunc];
}

export interface SelectorBuilder {
  build(): Selector;
}

export class DefaultNode implements Node {
  readonly scheme: string;
  readonly address: string;
  readonly serviceName: string;
  readonly initialWeight: number | null;
  readonly version: string;
  readonly metadata: Record<string, string>;

  constructor(
    scheme: string,
    address: string,
    options?: {
      weight?: number | null;
      version?: string;
      serviceName?: string;
      metadata?: Record<string, string>;
    },
  ) {
    this.scheme = scheme;
    this.address = address;
    this.initialWeight = options?.weight ?? null;
    this.version = options?.version ?? "";
    this.serviceName = options?.serviceName ?? "";
    this.metadata = options?.metadata ? { ...options.metadata } : {};
  }
}

/**
 * Create a DefaultNode from a ServiceInstance, parsing `metadata.weight` if valid.
 */
export function newNode(scheme: string, addr: string, instance?: ServiceInstance | null): DefaultNode {
  let weight: number | null = null;
  let version = "";
  let serviceName = "";
  let metadata: Record<string, string> = {};
  if (instance) {
    serviceName = instance.name;
    version = instance.version;
    metadata = { ...instance.metadata };
    const rawWeight = instance.metadata["weight"];
    if (rawWeight !== undefined) {
      const parsed = Number.parseInt(rawWeight, 10);
      if (!Number.isNaN(parsed) && String(parsed) === rawWeight.trim()) {
        weight = parsed;
      }
    }
  }
  return new DefaultNode(scheme, addr, { weight, version, serviceName, metadata });
}

export class Peer {
  node: Node | null = null;
  metadata: Record<string, unknown> = {};
}

export const PEER_KEY = createContextKey<Peer>("kratos_selector_peer");

export function fromPeerContext(ctx?: Context): Peer | undefined {
  return PEER_KEY.get(ctx);
}

export function withPeerContext<R>(fn: (peer: Peer) => R, peer?: Peer): R {
  const p = peer ?? new Peer();
  return PEER_KEY.run(p, () => fn(p));
}

export function endpointScheme(scheme: string, isSecure: boolean): string {
  return isSecure ? `${scheme}s` : scheme;
}

/**
 * Return `host:port` for the first endpoint matching `scheme` (or `scheme + "s"` when `isSecure`).
 */
export function parseEndpoint(
  endpoints: readonly string[],
  scheme: string,
  options?: { isSecure?: boolean },
): string {
  const targetScheme = `${endpointScheme(scheme, options?.isSecure ?? false)}:`;
  for (const ep of endpoints) {
    try {
      const parsed = new URL(ep);
      if (parsed.protocol === targetScheme) {
        return parsed.host;
      }
    } catch {
      // Ignore malformed endpoint URLs
    }
  }
  return "";
}

/**
 * Composite Selector combining WeightedNodeBuilder, NodeFilters, and Balancer.
 */
export class DefaultSelector implements Selector {
  private nodes: WeightedNode[] = [];

  constructor(
    private readonly nodeBuilder: WeightedNodeBuilder,
    private readonly balancer: Balancer,
  ) {}

  apply(nodes: readonly Node[]): void {
    this.nodes = nodes.map((n) => this.nodeBuilder.build(n));
  }

  select(options?: { nodeFilters?: readonly NodeFilter[] }): [Node, DoneFunc] {
    const nodes = this.nodes;
    if (nodes.length === 0) {
      throw ERR_NO_AVAILABLE;
    }

    let candidates: WeightedNode[];
    const filters = options?.nodeFilters;
    if (filters && filters.length > 0) {
      let filtered: Node[] = [...nodes];
      for (const fn of filters) {
        filtered = fn(filtered);
      }
      candidates = filtered as WeightedNode[];
    } else {
      candidates = nodes;
    }

    if (candidates.length === 0) {
      throw ERR_NO_AVAILABLE;
    }

    const [wn, done] = this.balancer.pick(candidates);
    const peer = fromPeerContext();
    if (peer) {
      peer.node = wn.raw();
    }
    return [wn.raw(), done];
  }
}

export class DefaultBuilder implements SelectorBuilder {
  constructor(
    private readonly node: WeightedNodeBuilder,
    private readonly balancer: BalancerBuilder,
  ) {}

  build(): Selector {
    return new DefaultSelector(this.node, this.balancer.build());
  }
}

let globalSelectorBuilder: SelectorBuilder | null = null;

export function setGlobalSelector(builder: SelectorBuilder): void {
  globalSelectorBuilder = builder;
}

export function getGlobalSelector(): SelectorBuilder | null {
  return globalSelectorBuilder;
}
