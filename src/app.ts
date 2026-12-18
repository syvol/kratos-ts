import crypto from "node:crypto";
import { createContextKey, type Context } from "./context/index.js";
import * as registry from "./registry/index.js";
import type * as transport from "./transport/index.js";

export type LifecycleHook = () => void | Promise<void>;

/**
 * Application metadata accessible from AsyncLocalStorage context.
 */
export interface AppInfo {
  readonly id: string;
  readonly name: string;
  readonly version: string;
  readonly metadata: Record<string, string>;
  readonly endpoint: string[];
}

export const APP_INFO_KEY = createContextKey<AppInfo>("kratos_app_info");

/**
 * Return the active `AppInfo` from the current async context, if any.
 */
export function fromAppContext(ctx?: Context): AppInfo | undefined {
  return APP_INFO_KEY.get(ctx);
}

/**
 * Bind `AppInfo` to the current async context and run `fn`.
 */
export function withAppContext<R>(app: AppInfo, fn: () => R): R {
  return APP_INFO_KEY.run(app, fn);
}

export interface AppOptions {
  id?: string;
  name?: string;
  version?: string;
  metadata?: Record<string, string>;
  endpoints?: readonly string[];
  servers?: readonly transport.Server[];
  registrar?: registry.Registrar;
  /** Registration/deregistration timeout in milliseconds (default: 10000). */
  registrarTimeoutMs?: number;
  /** Graceful server stop timeout in milliseconds (default: 5000). */
  stopTimeoutMs?: number;
  /** OS signals triggering graceful stop (default: ["SIGINT", "SIGTERM"]). Pass `[]` to disable. */
  signals?: readonly NodeJS.Signals[];
  beforeStart?: readonly LifecycleHook[];
  afterStart?: readonly LifecycleHook[];
  beforeStop?: readonly LifecycleHook[];
  afterStop?: readonly LifecycleHook[];
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  if (timeoutMs <= 0) {
    return promise;
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    promise.finally(() => {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }),
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const err = new Error(`${label} timed out after ${timeoutMs}ms`);
        err.name = "TimeoutError";
        reject(err);
      }, timeoutMs);
    }),
  ]);
}

function isEndpointer(srv: transport.Server): srv is transport.Server & transport.Endpointer {
  return typeof (srv as unknown as { endpoint?: unknown }).endpoint === "function";
}

/**
 * Application component lifecycle manager coordinating servers, registrar, signals, and hooks,
 * matching go-kratos/app.go and kratos-py/src/kratos/app.py.
 */
export class App implements AppInfo {
  readonly id: string;
  readonly name: string;
  readonly version: string;
  readonly metadata: Record<string, string>;

  private readonly explicitEndpoints: string[];
  private readonly servers: transport.Server[];
  private readonly registrar?: registry.Registrar;
  private readonly registrarTimeoutMs: number;
  private readonly stopTimeoutMs: number;
  private readonly signals: NodeJS.Signals[];
  private readonly beforeStartHooks: LifecycleHook[];
  private readonly afterStartHooks: LifecycleHook[];
  private readonly beforeStopHooks: LifecycleHook[];
  private readonly afterStopHooks: LifecycleHook[];

  private instance: registry.ServiceInstance | null = null;
  private registered = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  private startedResolved = false;
  private startedPromise: Promise<void>;
  private resolveStarted!: () => void;

  private stopSignalled = false;
  private stopSignalPromise: Promise<void>;
  private resolveStopSignal!: () => void;

  constructor(options?: AppOptions) {
    this.id = options?.id ?? crypto.randomUUID();
    this.name = options?.name ?? "";
    this.version = options?.version ?? "";
    this.metadata = options?.metadata ? { ...options.metadata } : {};
    this.explicitEndpoints = options?.endpoints ? [...options.endpoints] : [];
    this.servers = options?.servers ? [...options.servers] : [];
    this.registrar = options?.registrar;
    this.registrarTimeoutMs = options?.registrarTimeoutMs ?? 10_000;
    this.stopTimeoutMs = options?.stopTimeoutMs ?? 5_000;
    this.signals = options?.signals !== undefined ? [...options.signals] : ["SIGINT", "SIGTERM"];
    this.beforeStartHooks = options?.beforeStart ? [...options.beforeStart] : [];
    this.afterStartHooks = options?.afterStart ? [...options.afterStart] : [];
    this.beforeStopHooks = options?.beforeStop ? [...options.beforeStop] : [];
    this.afterStopHooks = options?.afterStop ? [...options.afterStop] : [];

    this.startedPromise = new Promise<void>((resolve) => {
      this.resolveStarted = resolve;
    });
    this.stopSignalPromise = new Promise<void>((resolve) => {
      this.resolveStopSignal = resolve;
    });
  }

  get endpoint(): string[] {
    if (this.instance !== null) {
      return [...this.instance.endpoints];
    }
    return [...this.explicitEndpoints];
  }

  private async buildInstance(): Promise<registry.ServiceInstance> {
    const endpoints = [...this.explicitEndpoints];
    if (endpoints.length === 0) {
      for (const srv of this.servers) {
        if (isEndpointer(srv)) {
          const ep = await srv.endpoint();
          if (ep) {
            endpoints.push(String(ep));
          }
        }
      }
    }
    return new registry.ServiceInstance({
      id: this.id,
      name: this.name,
      version: this.version,
      metadata: { ...this.metadata },
      endpoints,
    });
  }

  /**
   * Await until all servers have started, registered, and `afterStart` hooks have completed.
   */
  async waitStarted(): Promise<void> {
    if (this.startedResolved) {
      return;
    }
    await this.startedPromise;
  }

  private resetLifecycleEvents(): void {
    this.stopping = false;
    this.stopPromise = null;
    this.startedResolved = false;
    this.startedPromise = new Promise<void>((resolve) => {
      this.resolveStarted = resolve;
    });
    this.stopSignalled = false;
    this.stopSignalPromise = new Promise<void>((resolve) => {
      this.resolveStopSignal = resolve;
    });
  }

  /**
   * Start all servers, register service instance, wait for stop/signal, and shut down gracefully.
   */
  async run(): Promise<void> {
    this.resetLifecycleEvents();

    const installedSignals: Array<[NodeJS.Signals, () => void]> = [];
    let serverError: unknown = undefined;

    await withAppContext(this, async () => {
      for (const hook of this.beforeStartHooks) {
        await hook();
      }

      const serverPromises: Array<Promise<{ index: number; error?: unknown }>> = [];
      for (let i = 0; i < this.servers.length; i++) {
        const srv = this.servers[i];
        const p = srv
          .start()
          .then(() => ({ index: i }))
          .catch((err: unknown) => ({ index: i, error: err }));
        serverPromises.push(p);
      }

      // Wait until every server reports ready (racing against early start failure)
      for (let i = 0; i < this.servers.length; i++) {
        const srv = this.servers[i];
        if (typeof srv.waitStarted === "function") {
          const outcome = await Promise.race([
            srv.waitStarted().then(() => ({ ready: true as const })),
            serverPromises[i].then((res) => ({ ready: false as const, res })),
          ]);
          if (!outcome.ready && outcome.res.error !== undefined) {
            await this.stop();
            throw outcome.res.error;
          }
        }
      }

      const instance = await this.buildInstance();
      this.instance = instance;

      if (this.registrar) {
        try {
          await withTimeout(
            this.registrar.register(instance),
            this.registrarTimeoutMs,
            "registrar.register",
          );
          this.registered = true;
        } catch (err) {
          await this.stop();
          throw err;
        }
      }

      for (const hook of this.afterStartHooks) {
        try {
          await hook();
        } catch (err) {
          await this.stop();
          throw err;
        }
      }

      this.startedResolved = true;
      this.resolveStarted();

      for (const sig of this.signals) {
        const listener = () => {
          void this.stop();
        };
        process.on(sig, listener);
        installedSignals.push([sig, listener]);
      }

      try {
        const firstDone = await Promise.race([
          this.stopSignalPromise.then(() => ({ kind: "stop" as const })),
          ...serverPromises.map((p) => p.then((res) => ({ kind: "server" as const, res }))),
        ]);

        if (firstDone.kind === "server" && firstDone.res.error !== undefined) {
          serverError = firstDone.res.error;
        }

        if (!this.stopping) {
          await this.stop();
        }

        if (serverPromises.length > 0) {
          const results = await Promise.all(serverPromises);
          if (serverError === undefined) {
            for (const r of results) {
              if (r.error !== undefined) {
                serverError = r.error;
                break;
              }
            }
          }
        }
      } finally {
        for (const [sig, listener] of installedSignals) {
          process.off(sig, listener);
        }
      }

      for (const hook of this.afterStopHooks) {
        await hook();
      }
    });

    if (serverError !== undefined) {
      throw serverError;
    }
  }

  /**
   * Gracefully deregister and stop all servers (idempotent).
   */
  async stop(): Promise<void> {
    if (this.stopPromise !== null) {
      return this.stopPromise;
    }
    this.stopping = true;
    this.stopPromise = withAppContext(this, async () => {
      for (const hook of this.beforeStopHooks) {
        try {
          await hook();
        } catch {
          // Do not abort graceful shutdown when a beforeStop hook throws
        }
      }

      if (this.registrar && this.registered && this.instance !== null) {
        this.registered = false;
        try {
          await withTimeout(
            this.registrar.deregister(this.instance),
            this.registrarTimeoutMs,
            "registrar.deregister",
          );
        } catch {
          // Continue stopping servers even if deregistration fails
        }
      }

      if (this.servers.length > 0) {
        await Promise.all(
          this.servers.map(async (srv) => {
            try {
              await withTimeout(srv.stop(), this.stopTimeoutMs, "server.stop");
            } catch {
              // Ensure all servers get a chance to stop
            }
          }),
        );
      }

      if (!this.stopSignalled) {
        this.stopSignalled = true;
        this.resolveStopSignal();
      }
      if (!this.startedResolved) {
        this.startedResolved = true;
        this.resolveStarted();
      }
    });
    return this.stopPromise;
  }
}

/**
 * Convenience factory creating a new Kratos `App`.
 */
export function newApp(options?: AppOptions): App {
  return new App(options);
}
