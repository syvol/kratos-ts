import {
  DefaultBuilder,
  ERR_NO_AVAILABLE,
  type Balancer,
  type BalancerBuilder,
  type DoneFunc,
  type Selector,
  type SelectorBuilder,
  type WeightedNode,
} from "./base.js";
import { DirectNodeBuilder } from "./node/direct.js";

export const NAME = "wrr";

function equalNodes(a: WeightedNode[], b: WeightedNode[]): boolean {
  if (a.length !== b.length) {
    return false;
  }
  const setA = new Set(a.map((n) => n.address));
  return b.every((n) => setA.has(n.address));
}

/**
 * Nginx smooth weighted round-robin balancer matching go-kratos/selector/wrr.
 */
export class WRRBalancer implements Balancer {
  private readonly currentWeight = new Map<string, number>();
  private lastNodes: WeightedNode[] = [];

  pick(nodes: WeightedNode[]): [WeightedNode, DoneFunc] {
    if (nodes.length === 0) {
      throw ERR_NO_AVAILABLE;
    }

    if (!equalNodes(this.lastNodes, nodes)) {
      this.lastNodes = [...nodes];
      const activeAddrs = new Set(nodes.map((n) => n.address));
      for (const addr of [...this.currentWeight.keys()]) {
        if (!activeAddrs.has(addr)) {
          this.currentWeight.delete(addr);
        }
      }
    }

    let totalWeight = 0;
    let selected: WeightedNode | null = null;
    let selectWeight = 0;

    for (const node of nodes) {
      const w = node.weight();
      totalWeight += w;
      const cwt = (this.currentWeight.get(node.address) ?? 0) + w;
      this.currentWeight.set(node.address, cwt);
      if (selected === null || selectWeight < cwt) {
        selectWeight = cwt;
        selected = node;
      }
    }

    this.currentWeight.set(selected!.address, selectWeight - totalWeight);
    return [selected!, selected!.pick()];
  }
}

export class WRRBalancerBuilder implements BalancerBuilder {
  build(): Balancer {
    return new WRRBalancer();
  }
}

export function newBuilder(): SelectorBuilder {
  return new DefaultBuilder(new DirectNodeBuilder(), new WRRBalancerBuilder());
}

export function create(): Selector {
  return newBuilder().build();
}
