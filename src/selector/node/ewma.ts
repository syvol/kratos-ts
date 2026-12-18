import * as errors from "../../errors/index.js";
import type { DoneFunc, DoneInfo, Node, WeightedNode, WeightedNodeBuilder } from "../base.js";

const TAU_NS = 600_000_000; // 600ms
const PENALTY_NS = 100_000; // 100us
const ZONE_OFFSET_NS = 5_000_000; // 5ms
const WEIGHT_CACHE_TTL_NS = 5_000_000n; // 5ms
const INFLIGHT_SLOTS = 200;

export type ErrHandler = (err: unknown) => boolean;

function isPenalizedError(err: unknown, errHandler?: ErrHandler): boolean {
  if (errHandler && errHandler(err)) {
    return true;
  }
  if (err instanceof globalThis.Error) {
    if (err.name === "TimeoutError" || err.name === "AbortError") {
      return true;
    }
    const sysCode = (err as { code?: unknown }).code;
    if (
      sysCode === "ECONNREFUSED" ||
      sysCode === "ECONNRESET" ||
      sysCode === "ETIMEDOUT" ||
      sysCode === "EHOSTUNREACH" ||
      sysCode === "ENOTFOUND"
    ) {
      return true;
    }
  }
  if (errors.isServiceUnavailable(err) || errors.isGatewayTimeout(err)) {
    return true;
  }
  return false;
}

/**
 * EWMA weighted node matching go-kratos/selector/node/ewma/node.go.
 */
export class EWMANode implements WeightedNode {
  private lag = 0;
  private success = 1000;
  private inflight = 1;
  private readonly inflights: bigint[] = new Array<bigint>(INFLIGHT_SLOTS).fill(0n);
  private stamp = 0n;
  private reqs = 0;
  private lastPickNs = 0n;
  private cachedWeight: number | null = null;
  private cachedAtNs = 0n;

  constructor(
    private readonly node: Node,
    private readonly errHandler?: ErrHandler,
  ) {}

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

  private predict(avgLag: number, now: bigint): number {
    let total = 0;
    let slowNum = 0;
    let totalNum = 0;
    for (let i = 0; i < INFLIGHT_SLOTS; i++) {
      const start = this.inflights[i];
      if (start !== 0n) {
        totalNum += 1;
        const lag = Number(now - start);
        if (lag > avgLag) {
          slowNum += 1;
          total += lag;
        }
      }
    }
    if (totalNum > 0 && slowNum >= Math.floor(totalNum / 2) + 1) {
      return Math.trunc(total / slowNum);
    }
    return 0;
  }

  private load(now: bigint): number {
    let avgLag = this.lag;
    const predicted = this.predict(avgLag, now);
    if (avgLag === 0) {
      return PENALTY_NS * Math.max(1, this.inflight);
    }
    if (predicted > avgLag) {
      avgLag = predicted;
    }
    avgLag += ZONE_OFFSET_NS;
    avgLag = Math.trunc(Math.sqrt(avgLag));
    return Math.max(1, avgLag) * Math.max(1, this.inflight);
  }

  pick(): DoneFunc {
    const start = process.hrtime.bigint();
    this.lastPickNs = start;
    this.inflight += 1;
    this.reqs += 1;
    const slot = this.reqs % INFLIGHT_SLOTS;
    let swapped = false;
    if (this.inflights[slot] === 0n) {
      this.inflights[slot] = start;
      swapped = true;
    }

    let finished = false;
    return (di: DoneInfo): void => {
      if (finished) {
        return;
      }
      finished = true;

      if (swapped && this.inflights[slot] === start) {
        this.inflights[slot] = 0n;
      }
      this.inflight = Math.max(1, this.inflight - 1);

      const now = process.hrtime.bigint();
      const prevStamp = this.stamp;
      this.stamp = now;
      const td = Math.max(0, Number(now - prevStamp));
      let w = Math.exp(-td / TAU_NS);

      const lag = Math.max(1, Number(now - start));
      const oldLag = this.lag;
      if (oldLag === 0) {
        w = 0;
      }
      this.lag = Math.trunc(oldLag * w + lag * (1 - w));

      const s = di.err != null && isPenalizedError(di.err, this.errHandler) ? 0 : 1000;
      this.success = Math.trunc(this.success * w + s * (1 - w));
    };
  }

  weight(): number {
    const now = process.hrtime.bigint();
    if (this.cachedWeight === null || now - this.cachedAtNs > WEIGHT_CACHE_TTL_NS) {
      const health = this.success;
      const load = this.load(now);
      const w = (health * 10_000) / Math.max(1, load);
      this.cachedWeight = w;
      this.cachedAtNs = now;
      return w;
    }
    return this.cachedWeight;
  }

  pickElapsedNs(): bigint {
    return process.hrtime.bigint() - this.lastPickNs;
  }
}

export class EWMANodeBuilder implements WeightedNodeBuilder {
  constructor(readonly errHandler?: ErrHandler) {}

  build(node: Node): WeightedNode {
    return new EWMANode(node, this.errHandler);
  }
}
