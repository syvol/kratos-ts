import {
  ServiceInstance,
  type Discovery,
  type Registrar,
  type ServiceInstanceInit,
  type Watcher,
} from "./base.js";

export class WatcherStoppedError extends globalThis.Error {
  constructor() {
    super("watcher stopped");
    this.name = "WatcherStoppedError";
  }
}

class MemoryWatcher implements Watcher {
  private readonly queue: Array<ServiceInstance[] | null> = [];
  private readonly waiters: Array<{
    resolve: (value: ServiceInstance[]) => void;
    reject: (reason: unknown) => void;
  }> = [];
  private stopped = false;

  constructor(
    private readonly discovery: MemoryDiscovery,
    private readonly serviceName: string,
    initial: ServiceInstance[],
  ) {
    if (initial.length > 0) {
      this.queue.push([...initial]);
    }
  }

  push(instances: ServiceInstance[]): void {
    if (this.stopped) {
      return;
    }
    const copy = [...instances];
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter.resolve(copy);
    } else {
      this.queue.push(copy);
    }
  }

  async next(): Promise<ServiceInstance[]> {
    if (this.stopped) {
      throw new WatcherStoppedError();
    }
    if (this.queue.length > 0) {
      const item = this.queue.shift()!;
      if (item === null || this.stopped) {
        throw new WatcherStoppedError();
      }
      return item;
    }
    return new Promise<ServiceInstance[]>((resolve, reject) => {
      if (this.stopped) {
        reject(new WatcherStoppedError());
        return;
      }
      this.waiters.push({ resolve, reject });
    });
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.discovery._removeWatcher(this.serviceName, this);
    this.queue.push(null);
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()!;
      waiter.reject(new WatcherStoppedError());
    }
  }
}

function toServiceInstance(ins: ServiceInstance | ServiceInstanceInit): ServiceInstance {
  return ins instanceof ServiceInstance ? ins : new ServiceInstance(ins);
}

/**
 * In-memory Discovery + Registrar implementation supporting live Watcher push notifications.
 */
export class MemoryDiscovery implements Discovery, Registrar {
  private readonly services = new Map<string, ServiceInstance[]>();
  private readonly watchers = new Map<string, Set<MemoryWatcher>>();

  constructor(services?: Record<string, Iterable<ServiceInstance | ServiceInstanceInit>>) {
    if (services) {
      for (const [name, list] of Object.entries(services)) {
        this.services.set(name, Array.from(list, toServiceInstance));
      }
    }
  }

  async getService(serviceName: string): Promise<ServiceInstance[]> {
    return [...(this.services.get(serviceName) ?? [])];
  }

  async watch(serviceName: string): Promise<Watcher> {
    const current = [...(this.services.get(serviceName) ?? [])];
    const watcher = new MemoryWatcher(this, serviceName, current);
    let set = this.watchers.get(serviceName);
    if (!set) {
      set = new Set();
      this.watchers.set(serviceName, set);
    }
    set.add(watcher);
    return watcher;
  }

  /**
   * Replace all instances for `serviceName` and notify active watchers.
   */
  setService(serviceName: string, instances: Iterable<ServiceInstance | ServiceInstanceInit>): void {
    const newList = Array.from(instances, toServiceInstance);
    this.services.set(serviceName, newList);
    const set = this.watchers.get(serviceName);
    if (set) {
      for (const watcher of [...set]) {
        watcher.push(newList);
      }
    }
  }

  async register(service: ServiceInstance): Promise<void> {
    const current = (this.services.get(service.name) ?? []).filter((ins) => ins.id !== service.id);
    current.push(service);
    this.setService(service.name, current);
  }

  async deregister(service: ServiceInstance): Promise<void> {
    const current = (this.services.get(service.name) ?? []).filter((ins) => ins.id !== service.id);
    this.setService(service.name, current);
  }

  /** @internal */
  _removeWatcher(serviceName: string, watcher: MemoryWatcher): void {
    const set = this.watchers.get(serviceName);
    if (set) {
      set.delete(watcher);
    }
  }
}
