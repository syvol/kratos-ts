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

export const NAME = "random";

/**
 * Uniform random node picker matching go-kratos/selector/random.
 */
export class RandomBalancer implements Balancer {
  private readonly rng: () => number;

  constructor(options?: { rng?: () => number }) {
    this.rng = options?.rng ?? Math.random;
  }

  pick(nodes: WeightedNode[]): [WeightedNode, DoneFunc] {
    if (nodes.length === 0) {
      throw ERR_NO_AVAILABLE;
    }
    const idx = Math.floor(this.rng() * nodes.length);
    const selected = nodes[idx];
    return [selected, selected.pick()];
  }
}

export class RandomBalancerBuilder implements BalancerBuilder {
  constructor(private readonly rng?: () => number) {}

  build(): Balancer {
    return new RandomBalancer({ rng: this.rng });
  }
}

export function newBuilder(options?: { rng?: () => number }): SelectorBuilder {
  return new DefaultBuilder(new DirectNodeBuilder(), new RandomBalancerBuilder(options?.rng));
}

export function create(options?: { rng?: () => number }): Selector {
  return newBuilder(options).build();
}
