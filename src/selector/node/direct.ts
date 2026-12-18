import type { DoneFunc, Node, WeightedNode, WeightedNodeBuilder } from "../base.js";

const DEFAULT_WEIGHT = 100;

export class DirectNode implements WeightedNode {
  private lastPickNs = 0n;

  constructor(private readonly node: Node) {}

  get scheme(): string {
    return this.node.scheme;
  }

  get address(): string {
    return this.node.address;
  }

  get serviceName(): string {
    return this.node.serviceName;
  }

  get initialWeight(): number | null {
    return this.node.initialWeight;
  }

  get version(): string {
    return this.node.version;
  }

  get metadata(): Record<string, string> {
    return this.node.metadata;
  }

  raw(): Node {
    return this.node;
  }

  weight(): number {
    return this.node.initialWeight !== null ? this.node.initialWeight : DEFAULT_WEIGHT;
  }

  pick(): DoneFunc {
    this.lastPickNs = process.hrtime.bigint();
    return () => {};
  }

  pickElapsedNs(): bigint {
    return process.hrtime.bigint() - this.lastPickNs;
  }
}

export class DirectNodeBuilder implements WeightedNodeBuilder {
  build(node: Node): WeightedNode {
    return new DirectNode(node);
  }
}
