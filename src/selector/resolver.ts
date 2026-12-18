import crypto from "node:crypto";
import type { Discovery, ServiceInstance, Watcher } from "../registry/base.js";
import { newNode, parseEndpoint, type Node, type Rebalancer } from "./base.js";
import { subset } from "./subset.js";

export interface ResolverOptions {
  insecure?: boolean;
  subsetSize?: number;
  deduplicateEndpoints?: boolean;
  onNodesUpdated?: (nodes: Node[]) => void;
}

/**
 * Shared async discovery Resolver used by HTTP and gRPC clients.
 */
export class Resolver {
  private readonly insecure: boolean;
  private readonly subsetSize: number;
  private readonly deduplicateEndpoints: boolean;
  private readonly onNodesUpdated?: (nodes: Node[]) => void;
  private readonly selectorKey: string;
  private watcher: Watcher | null = null;
  private loopPromise: Promise<void> | null = null;
  private closed = false;

  constructor(
    private readonly discovery: Discovery,
    private readonly serviceName: string,
    private readonly scheme: string,
    private readonly rebalancer: Rebalancer,
    options?: ResolverOptions,
  ) {
    this.insecure = options?.insecure ?? true;
    this.subsetSize = options?.subsetSize ?? 25;
    this.deduplicateEndpoints = options?.deduplicateEndpoints ?? false;
    this.onNodesUpdated = options?.onNodesUpdated;
    this.selectorKey = crypto.randomUUID();
  }

  /**
   * Start watching the discovery backend.
   */
  async start(options?: { block?: boolean; timeoutMs?: number }): Promise<void> {
    if (this.watcher !== null) {
      return;
    }
    this.closed = false;
    this.watcher = await this.discovery.watch(this.serviceName);

    if (options?.block) {
      await this.waitInitial(options.timeoutMs);
    }

    this.loopPromise = this.watchLoop();
  }

  private async waitInitial(timeoutMs?: number): Promise<void> {
    const pullUntilNonEmpty = async (): Promise<void> => {
      while (!this.closed && this.watcher !== null) {
        const services = await this.watcher.next();
        if (this.update(services)) {
          return;
        }
      }
    };

    try {
      if (timeoutMs !== undefined && timeoutMs > 0) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          await Promise.race([
            pullUntilNonEmpty(),
            new Promise<never>((_, reject) => {
              timer = setTimeout(() => {
                const err = new Error(
                  `[${this.scheme} resolver] timed out waiting for initial endpoints for ${this.serviceName}`,
                );
                err.name = "TimeoutError";
                reject(err);
              }, timeoutMs);
            }),
          ]);
        } finally {
          if (timer !== undefined) {
            clearTimeout(timer);
          }
        }
      } else {
        await pullUntilNonEmpty();
      }
    } catch (err) {
      await this.close();
      throw err;
    }
  }

  private async watchLoop(): Promise<void> {
    while (!this.closed && this.watcher !== null) {
      try {
        const services = await this.watcher.next();
        if (this.closed) {
          return;
        }
        this.update(services);
      } catch {
        if (this.closed) {
          return;
        }
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
  }

  /**
   * Filter, subset, and apply discovered ServiceInstances.
   * Returns `false` (and refuses to overwrite existing healthy nodes) if 0 valid nodes are found.
   */
  update(services: readonly ServiceInstance[]): boolean {
    let filtered: Array<[ServiceInstance, string]> = [];
    const seenEndpoints = new Set<string>();

    for (const ins of services) {
      const addr = parseEndpoint(ins.endpoints, this.scheme, { isSecure: !this.insecure });
      if (!addr) {
        continue;
      }
      if (this.deduplicateEndpoints) {
        if (seenEndpoints.has(addr)) {
          continue;
        }
        seenEndpoints.add(addr);
      }
      filtered.push([ins, addr]);
    }

    const instancesOnly = filtered.map(([ins]) => ins);
    if (this.subsetSize > 0 && instancesOnly.length > this.subsetSize) {
      const selectedInstances = subset(this.selectorKey, instancesOnly, this.subsetSize);
      const selectedIds = new Set(selectedInstances.map((ins) => String(ins)));
      filtered = filtered.filter(([ins]) => selectedIds.has(String(ins)));
    }

    const nodes: Node[] = filtered.map(([ins, addr]) => newNode(this.scheme, addr, ins));
    if (nodes.length === 0) {
      return false;
    }

    this.rebalancer.apply(nodes);
    this.onNodesUpdated?.(nodes);
    return true;
  }

  /**
   * Stop watching and clean up background loop.
   */
  async close(): Promise<void> {
    this.closed = true;
    const w = this.watcher;
    this.watcher = null;
    if (w !== null) {
      try {
        await w.stop();
      } catch {
        // Ignore watcher stop errors during shutdown
      }
    }
    const loop = this.loopPromise;
    this.loopPromise = null;
    if (loop !== null) {
      try {
        await loop;
      } catch {
        // Ignore loop errors during shutdown
      }
    }
  }
}
