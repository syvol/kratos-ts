/**
 * Service discovery and registration interfaces matching go-kratos/registry.
 */

export interface ServiceInstanceInit {
  id: string;
  name: string;
  version?: string;
  metadata?: Record<string, string>;
  endpoints?: string[];
}

/**
 * An instance of a service in a discovery system.
 */
export class ServiceInstance {
  readonly id: string;
  readonly name: string;
  readonly version: string;
  readonly metadata: Record<string, string>;
  readonly endpoints: string[];

  constructor(init: ServiceInstanceInit) {
    this.id = init.id;
    this.name = init.name;
    this.version = init.version ?? "";
    this.metadata = init.metadata ? { ...init.metadata } : {};
    this.endpoints = init.endpoints ? [...init.endpoints] : [];
  }

  toString(): string {
    return `${this.name}-${this.id}`;
  }

  equals(other: unknown): boolean {
    if (!(other instanceof ServiceInstance)) {
      return false;
    }
    if (this.id !== other.id || this.name !== other.name || this.version !== other.version) {
      return false;
    }
    const keysA = Object.keys(this.metadata);
    const keysB = Object.keys(other.metadata);
    if (keysA.length !== keysB.length) {
      return false;
    }
    for (const k of keysA) {
      if (this.metadata[k] !== other.metadata[k]) {
        return false;
      }
    }
    const epA = [...this.endpoints].sort();
    const epB = [...other.endpoints].sort();
    if (epA.length !== epB.length) {
      return false;
    }
    for (let i = 0; i < epA.length; i++) {
      if (epA[i] !== epB[i]) {
        return false;
      }
    }
    return true;
  }
}

export interface Watcher {
  /** Return instances on first non-empty watch or whenever service instances change. */
  next(): Promise<ServiceInstance[]>;
  /** Close the watcher and unblock any pending next() call. */
  stop(): Promise<void>;
}

export interface Discovery {
  /** Return currently known service instances for serviceName. */
  getService(serviceName: string): Promise<ServiceInstance[]>;
  /** Create a Watcher for serviceName. */
  watch(serviceName: string): Promise<Watcher>;
}

export interface Registrar {
  register(service: ServiceInstance): Promise<void>;
  deregister(service: ServiceInstance): Promise<void>;
}
