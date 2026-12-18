import * as errors from "../errors/index.js";
import * as transport from "../transport/index.js";
import type { Handler, Middleware } from "./base.js";

export const ERR_NOT_ALLOWED = errors.newError(
  503,
  "CIRCUITBREAKER",
  "request failed due to circuit breaker triggered",
);

export const STATE_OPEN = 0;
export const STATE_CLOSED = 1;

export interface CircuitBreaker {
  allow(): boolean;
  markSuccess(): void;
  markFailed(): void;
}

interface CounterBucket {
  slot: bigint;
  success: number;
  total: number;
}

class RollingCounter {
  private readonly buckets: CounterBucket[];
  private readonly bucketDurationNs: bigint;

  constructor(size: number, bucketDurationNs: bigint) {
    this.buckets = Array.from({ length: size }, () => ({ slot: 0n, success: 0, total: 0 }));
    this.bucketDurationNs = bucketDurationNs > 0n ? bucketDurationNs : 1n;
  }

  private currentSlot(): bigint {
    return process.hrtime.bigint() / this.bucketDurationNs;
  }

  add(success: number): void {
    const slot = this.currentSlot();
    const idx = Number(slot % BigInt(this.buckets.length));
    const bucket = this.buckets[idx];
    if (bucket.slot !== slot) {
      bucket.slot = slot;
      bucket.success = 0;
      bucket.total = 0;
    }
    bucket.success += success;
    bucket.total += 1;
  }

  summary(): [number, number] {
    const slot = this.currentSlot();
    const size = BigInt(this.buckets.length);
    let totalSuccess = 0;
    let totalCount = 0;
    for (const bucket of this.buckets) {
      if (bucket.total === 0 || slot - bucket.slot >= size || bucket.slot > slot) {
        continue;
      }
      totalSuccess += bucket.success;
      totalCount += bucket.total;
    }
    return [totalSuccess, totalCount];
  }
}

export interface SREBreakerOptions {
  failureRatio?: number;
  request?: number;
  bucket?: number;
  windowMs?: number;
  rng?: () => number;
}

/**
 * Google SRE adaptive circuit breaker matching go-kratos/internal/circuitbreaker/sre.go.
 */
export class SREBreaker implements CircuitBreaker {
  private readonly stat: RollingCounter;
  private readonly k: number;
  private readonly request: number;
  private readonly rng: () => number;
  state: number = STATE_CLOSED;

  constructor(options?: SREBreakerOptions) {
    let failureRatio = options?.failureRatio ?? 0.5;
    if (failureRatio < 0 || failureRatio >= 1) {
      failureRatio = 0.5;
    }
    const request = Math.max(1, options?.request ?? 20);
    const bucket = Math.max(1, options?.bucket ?? 10);
    const windowMs = options?.windowMs && options.windowMs > 0 ? options.windowMs : 3000;

    const windowNs = BigInt(Math.round(windowMs * 1_000_000));
    const bucketDurationNs = windowNs / BigInt(bucket);
    this.stat = new RollingCounter(bucket, bucketDurationNs > 0n ? bucketDurationNs : 1n);
    this.k = 1 / (1 - failureRatio);
    this.request = request;
    this.rng = options?.rng ?? Math.random;
  }

  allow(): boolean {
    const [successes, total] = this.stat.summary();
    const requests = this.k * successes;
    if (total < this.request || total < requests) {
      this.state = STATE_CLOSED;
      return true;
    }
    this.state = STATE_OPEN;
    const dropRatio = Math.max(0, (total - requests) / (total + 1));
    if (this.rng() < dropRatio) {
      return false;
    }
    return true;
  }

  markSuccess(): void {
    this.stat.add(1);
  }

  markFailed(): void {
    this.stat.add(0);
  }
}

export interface CircuitBreakerMiddlewareOptions {
  breakerFactory?: () => CircuitBreaker;
}

/**
 * Client circuit-breaker middleware maintaining one breaker per operation.
 */
export function client(options?: CircuitBreakerMiddlewareOptions): Middleware {
  const factory = options?.breakerFactory ?? (() => new SREBreaker());
  const group = new Map<string, CircuitBreaker>();

  const getBreaker = (operation: string): CircuitBreaker => {
    let b = group.get(operation);
    if (!b) {
      b = factory();
      group.set(operation, b);
    }
    return b;
  };

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const tr = transport.fromClientContext();
      const op = tr ? tr.operation : "";
      const breaker = getBreaker(op);
      if (!breaker.allow()) {
        breaker.markFailed();
        throw ERR_NOT_ALLOWED;
      }
      try {
        const reply = await handler(req);
        breaker.markSuccess();
        return reply;
      } catch (err) {
        if (
          errors.isInternalServer(err) ||
          errors.isServiceUnavailable(err) ||
          errors.isGatewayTimeout(err)
        ) {
          breaker.markFailed();
        } else {
          breaker.markSuccess();
        }
        throw err;
      }
    };
  };
}
