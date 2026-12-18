import * as errors from "../errors/index.js";
import type { Handler, Middleware } from "./base.js";

export const ERR_LIMIT_EXCEED = errors.newError(
  429,
  "RATELIMIT",
  "service unavailable due to rate limit exceeded",
);

export interface DoneInfo {
  err?: unknown;
}

export type DoneFunc = (info: DoneInfo) => void;

export interface Limiter {
  /** Return a DoneFunc if the request is allowed, or `null` if rejected. */
  allow(): DoneFunc | null;
}

const noopDone: DoneFunc = () => {};

export interface TokenBucketLimiterOptions {
  /** Refill rate in tokens per second (must be > 0). */
  rate: number;
  /** Maximum burst capacity (must be >= 1). */
  capacity: number;
}

/**
 * Simple monotonic token-bucket rate limiter.
 */
export class TokenBucketLimiter implements Limiter {
  private readonly rate: number;
  private readonly capacity: number;
  private tokens: number;
  private lastRefillNs: bigint;

  constructor(options: TokenBucketLimiterOptions) {
    if (options.rate <= 0) {
      throw new RangeError("rate must be positive");
    }
    if (options.capacity < 1) {
      throw new RangeError("capacity must be >= 1");
    }
    this.rate = options.rate;
    this.capacity = options.capacity;
    this.tokens = options.capacity;
    this.lastRefillNs = process.hrtime.bigint();
  }

  allow(): DoneFunc | null {
    const now = process.hrtime.bigint();
    const elapsedSec = Math.max(0, Number(now - this.lastRefillNs) / 1_000_000_000);
    this.lastRefillNs = now;
    this.tokens = Math.min(this.capacity, this.tokens + elapsedSec * this.rate);
    if (this.tokens < 1) {
      return null;
    }
    this.tokens -= 1;
    return noopDone;
  }
}

interface BBRBucket {
  slot: bigint;
  count: number;
  totalRtNs: number;
}

export interface BBRLimiterOptions {
  /** Rolling window duration in milliseconds (default: 1000). */
  windowMs?: number;
  /** Number of rolling buckets (default: 10). */
  bucket?: number;
  /** CPU threshold in [0..1000] scale (default: 800). */
  cpuThreshold?: number;
  /** Custom CPU sampler returning [0..1000] (defaults to conservative 0). */
  cpuGetter?: () => number;
}

/**
 * Adaptive BBR concurrency limiter matching go-kratos/internal/ratelimit/bbr.go
 * and kratos-py/src/kratos/middleware/ratelimit.py.
 */
export class BBRLimiter implements Limiter {
  private readonly windowSec: number;
  private readonly bucketCount: number;
  private readonly bucketNs: bigint;
  private readonly cpuThreshold: number;
  private readonly cpuGetter: () => number;
  private readonly buckets: BBRBucket[];
  private inFlight = 0;
  private dropUntilNs = 0n;

  constructor(options?: BBRLimiterOptions) {
    const windowMs = Math.max(100, options?.windowMs ?? 1000);
    this.windowSec = windowMs / 1000;
    this.bucketCount = Math.max(1, options?.bucket ?? 10);
    const totalNs = BigInt(Math.round(windowMs * 1_000_000));
    const perBucket = totalNs / BigInt(this.bucketCount);
    this.bucketNs = perBucket > 0n ? perBucket : 1n;
    this.cpuThreshold = options?.cpuThreshold ?? 800;
    this.cpuGetter = options?.cpuGetter ?? (() => 0);
    this.buckets = Array.from({ length: this.bucketCount }, () => ({
      slot: 0n,
      count: 0,
      totalRtNs: 0,
    }));
  }

  private currentSlot(): bigint {
    return process.hrtime.bigint() / this.bucketNs;
  }

  private recordPass(rtNs: number): void {
    const slot = this.currentSlot();
    const idx = Number(slot % BigInt(this.bucketCount));
    const b = this.buckets[idx];
    if (b.slot !== slot) {
      b.slot = slot;
      b.count = 0;
      b.totalRtNs = 0;
    }
    b.count += 1;
    b.totalRtNs += Math.max(1, rtNs);
  }

  private maxPassAndMinRtMs(): [number, number] {
    const slot = this.currentSlot();
    const countBig = BigInt(this.bucketCount);
    let maxPass = 1;
    let minRtMs = Number.POSITIVE_INFINITY;
    for (const b of this.buckets) {
      if (b.count === 0 || slot - b.slot >= countBig || b.slot > slot) {
        continue;
      }
      if (b.count > maxPass) {
        maxPass = b.count;
      }
      const avgRtMs = b.totalRtNs / b.count / 1_000_000;
      if (avgRtMs < minRtMs) {
        minRtMs = avgRtMs;
      }
    }
    if (!Number.isFinite(minRtMs)) {
      minRtMs = 1.0;
    }
    return [maxPass, Math.max(0.1, minRtMs)];
  }

  private maxFlight(): number {
    const [maxPass, minRtMs] = this.maxPassAndMinRtMs();
    const bucketsPerSec = this.bucketCount / this.windowSec;
    return Math.max(1, Math.floor(maxPass * minRtMs * (bucketsPerSec / 1000) + 0.5));
  }

  allow(): DoneFunc | null {
    const now = process.hrtime.bigint();
    if (this.cpuGetter() >= this.cpuThreshold || now < this.dropUntilNs) {
      if (this.inFlight > this.maxFlight()) {
        this.dropUntilNs = now + 1_000_000_000n;
        return null;
      }
    }

    this.inFlight += 1;
    const start = now;
    let finished = false;
    return (di: DoneInfo): void => {
      if (finished) {
        return;
      }
      finished = true;
      this.inFlight = Math.max(0, this.inFlight - 1);
      if (di.err == null) {
        this.recordPass(Number(process.hrtime.bigint() - start));
      }
    };
  }
}

export interface RateLimitMiddlewareOptions {
  limiter?: Limiter;
}

/**
 * Server rate-limiting middleware matching go-kratos/middleware/ratelimit.
 */
export function server(options?: RateLimitMiddlewareOptions): Middleware {
  const limiter = options?.limiter ?? new BBRLimiter();
  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const done = limiter.allow();
      if (done === null) {
        throw ERR_LIMIT_EXCEED;
      }
      let err: unknown = undefined;
      try {
        return await handler(req);
      } catch (exc) {
        err = exc;
        throw exc;
      } finally {
        done({ err });
      }
    };
  };
}
