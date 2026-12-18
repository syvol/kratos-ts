import {
  getGlobalSelector,
  setGlobalSelector,
  type SelectorBuilder,
} from "./base.js";
import * as filter from "./filter.js";
import * as p2c from "./p2c.js";
import * as random from "./random.js";
import * as wrr from "./wrr.js";

/**
 * Return the global default SelectorBuilder (defaults to WRR).
 */
export function globalSelector(): SelectorBuilder {
  let builder = getGlobalSelector();
  if (builder === null) {
    builder = wrr.newBuilder();
    setGlobalSelector(builder);
  }
  return builder;
}

export {
  ERR_NO_AVAILABLE,
  type ReplyMD,
  type DoneInfo,
  type DoneFunc,
  type Node,
  type WeightedNode,
  type WeightedNodeBuilder,
  type NodeFilter,
  type Balancer,
  type BalancerBuilder,
  type Rebalancer,
  type Selector,
  type SelectorBuilder,
  DefaultNode,
  newNode,
  Peer,
  PEER_KEY,
  fromPeerContext,
  withPeerContext,
  endpointScheme,
  parseEndpoint,
  DefaultSelector,
  DefaultBuilder,
  setGlobalSelector,
} from "./base.js";

export { fnv1a32, subset } from "./subset.js";
export { Resolver, type ResolverOptions } from "./resolver.js";
export { DirectNode, DirectNodeBuilder } from "./node/direct.js";
export { EWMANode, EWMANodeBuilder, type ErrHandler } from "./node/ewma.js";
export { filter, wrr, p2c, random };
