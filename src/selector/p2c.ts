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
import { EWMANodeBuilder, type ErrHandler } from "./node/ewma.js";

export const NAME = "p2c";
export const FORCE_PICK_NS = 3_000_000_000n; // 3 seconds

/**
 * Power-of-Two-Choices balancer with periodic forced probing of cold nodes.
 */
export class P2CBalancer implements Balancer {
  private readonly rng: () => number;
  private forcing = false;

  constructor(options?: { rng?: () => number }) {
    this.rng = options?.rng ?? Math.random;
  }

  private prePick(nodes: WeightedNode[]): [WeightedNode, WeightedNode] {
    const a = Math.floor(this.rng() * nodes.length);
    let b = Math.floor(this.rng() * (nodes.length - 1));
    if (b >= a) {
      b += 1;
    }
    return [nodes[a], nodes[b]];
  }

  pick(nodes: WeightedNode[]): [WeightedNode, DoneFunc] {
    if (nodes.length === 0) {
      throw ERR_NO_AVAILABLE;
    }
    if (nodes.length === 1) {
      return [nodes[0], nodes[0].pick()];
    }

    const [nodeA, nodeB] = this.prePick(nodes);
    let pc: WeightedNode;
    let upc: WeightedNode;
    if (nodeB.weight() > nodeA.weight()) {
      pc = nodeB;
      upc = nodeA;
    } else {
      pc = nodeA;
      upc = nodeB;
    }

    if (upc.pickElapsedNs() > FORCE_PICK_NS && !this.forcing) {
      this.forcing = true;
      try {
        pc = upc;
        return [pc, pc.pick()];
      } finally {
        this.forcing = false;
      }
    }

    return [pc, pc.pick()];
  }
}

export class P2CBalancerBuilder implements BalancerBuilder {
  constructor(private readonly rng?: () => number) {}

  build(): Balancer {
    return new P2CBalancer({ rng: this.rng });
  }
}

export function newBuilder(options?: { errHandler?: ErrHandler; rng?: () => number }): SelectorBuilder {
  return new DefaultBuilder(
    new EWMANodeBuilder(options?.errHandler),
    new P2CBalancerBuilder(options?.rng),
  );
}

export function create(options?: { errHandler?: ErrHandler; rng?: () => number }): Selector {
  return newBuilder(options).build();
}
