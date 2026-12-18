import fs from "node:fs";
import nodeHttp from "node:http";
import nodeHttps from "node:https";
import { ServiceInstance, type Discovery, type Watcher } from "../../../registry/base.js";

export const SA_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token";
export const SA_CA_CERT_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
export const SA_NAMESPACE_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

export type ResourceKind = "endpoints" | "endpointslices";

export interface KubeTarget {
  readonly service: string;
  readonly namespace: string;
  readonly portHint: number | string | null;
}

export class KubeApiError extends Error {
  readonly statusCode: number;
  readonly body: string;

  constructor(statusCode: number, message: string, body = "") {
    super(message);
    this.name = "KubeApiError";
    this.statusCode = statusCode;
    this.body = body;
  }
}

export interface EndpointsConvertOptions {
  /** Fallback schemes emitted for unnamed ports without `appProtocol` (default: `["grpc", "http"]`). */
  defaultSchemes?: readonly string[];
  /** Optional port filter (numeric port or case-insensitive port name). */
  portHint?: number | string | null;
}

export interface EndpointSlicesConvertOptions extends EndpointsConvertOptions {
  /** Explicit Kubernetes Service name override. */
  serviceName?: string;
}

export interface KubeDiscoveryOptions {
  /**
   * Kubernetes API Server base URL (e.g. `"http://127.0.0.1:8001"` with `kubectl proxy`).
   * Defaults to `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` inside a Pod.
   */
  apiServer?: string;
  /** Default namespace when target omits namespace (defaults to ServiceAccount namespace or `"default"`). */
  namespace?: string;
  /** Static Bearer token. Overrides `tokenFile` / in-cluster ServiceAccount token. */
  token?: string;
  /** Path to a ServiceAccount token file, dynamically re-read on every request to support token rotation. */
  tokenFile?: string;
  /** Inline PEM CA certificate for verifying the Kubernetes API Server TLS certificate. */
  caCert?: string | Uint8Array;
  /** Path to CA certificate PEM file (defaults to `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` if present). */
  caCertPath?: string;
  /** Whether to verify Kubernetes API Server TLS certificates (default: `true`). */
  tlsVerify?: boolean;
  /** Kubernetes resource kind to query and watch: `"endpoints"` (default) or `"endpointslices"`. */
  resource?: ResourceKind;
  /** Schemes emitted when a port has neither `appProtocol` nor a recognized `name` (default: `["grpc", "http"]`). */
  defaultSchemes?: readonly string[];
  /** Backoff delay in milliseconds before retrying after watch errors or empty watch streams (default: `1000`). */
  resyncBackoffMs?: number;
  /** Timeout in milliseconds for GET/LIST requests and Watch connection/response-header establishment (default: `10000`). */
  requestTimeoutMs?: number;
  /** Optional server-side `timeoutSeconds` parameter passed to Kubernetes Watch requests. */
  watchTimeoutSeconds?: number;
  /** Optional custom Fetch API implementation (useful for unit tests, custom dispatchers, or edge runtimes). */
  fetch?: typeof globalThis.fetch;
  /** Optional error callback invoked on recoverable watch loop errors. */
  onError?: (err: unknown) => void;
}

const DEFAULT_SCHEMES: readonly string[] = ["grpc", "http"];

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function cmpStr(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function formatHostPort(ip: string, port: number): string {
  const trimmed = ip.trim();
  if (trimmed.includes(":") && !(trimmed.startsWith("[") && trimmed.endsWith("]"))) {
    return `[${trimmed}]:${port}`;
  }
  return `${trimmed}:${port}`;
}

function schemeFromToken(token: string | null | undefined): string | undefined {
  if (!token) {
    return undefined;
  }
  const t = token.trim().toLowerCase();
  if (!t) {
    return undefined;
  }
  if (t === "grpcs" || t === "grpc-tls" || t === "grpc-ssl" || t.startsWith("grpcs-")) {
    return "grpcs";
  }
  if (
    t === "grpc" ||
    t === "kubernetes.io/h2c" ||
    t === "h2c" ||
    t === "http2" ||
    t === "h2" ||
    t.startsWith("grpc-")
  ) {
    return "grpc";
  }
  if (t === "https" || t === "http-tls" || t === "http-ssl" || t.startsWith("https-")) {
    return "https";
  }
  if (t === "http" || t.startsWith("http-")) {
    return "http";
  }
  return undefined;
}

function inferPortSchemes(
  portName: string | undefined,
  appProtocol: string | undefined,
  defaultSchemes: readonly string[],
): readonly string[] {
  const scheme = schemeFromToken(appProtocol) ?? schemeFromToken(portName);
  if (scheme !== undefined) {
    return [scheme];
  }
  return defaultSchemes;
}

function portMatchesHint(
  portNum: number,
  portName: string,
  portHint: number | string | null | undefined,
): boolean {
  if (portHint === null || portHint === undefined) {
    return true;
  }
  if (typeof portHint === "number") {
    return portNum === portHint;
  }
  return portName.toLowerCase() === portHint.toLowerCase();
}

function appendUnique(items: string[], value: string): void {
  if (!items.includes(value)) {
    items.push(value);
  }
}

function instancesEqual(a: readonly ServiceInstance[], b: readonly ServiceInstance[]): boolean {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i++) {
    if (!a[i].equals(b[i])) {
      return false;
    }
  }
  return true;
}

/**
 * Parse a Kratos `kubernetes://` target into a {@link KubeTarget}.
 *
 * Supported forms:
 * - `"kubernetes://my-svc"` / `"my-svc"`
 * - `"kubernetes://my-svc:9000"` / `"my-svc:9000"`
 * - `"kubernetes://my-svc:grpc"` / `"my-svc:grpc"`
 * - `"kubernetes://my-svc.prod:9000"` / `"my-svc.prod:9000"`
 * - `"kubernetes://my-svc.prod.svc.cluster.local:grpc"`
 * - `"kubernetes://prod/my-svc:9000"` / `"prod/my-svc:9000"`
 */
export function parseKubeTarget(target: string, defaultNamespace = "default"): KubeTarget {
  let raw = target.trim();
  if (raw.startsWith("kubernetes://")) {
    raw = raw.slice("kubernetes://".length).trim();
    if (raw.startsWith("/")) {
      throw new Error(
        `Invalid Kubernetes discovery target ${JSON.stringify(target)}: expected 'kubernetes://<target>'`,
      );
    }
  } else if (raw.includes("://")) {
    throw new Error(
      `Invalid Kubernetes discovery target ${JSON.stringify(target)}: expected 'kubernetes://<target>'`,
    );
  }
  if (!raw) {
    throw new Error("Kubernetes discovery target cannot be empty");
  }

  let portHint: number | string | null = null;
  let hostPart = raw;
  const colonIdx = raw.lastIndexOf(":");
  if (colonIdx >= 0) {
    hostPart = raw.slice(0, colonIdx);
    const rawPort = raw.slice(colonIdx + 1).trim();
    if (rawPort) {
      if (/^\d+$/.test(rawPort)) {
        const parsedPort = Number.parseInt(rawPort, 10);
        if (!Number.isSafeInteger(parsedPort) || parsedPort <= 0) {
          throw new Error(`Invalid port in Kubernetes discovery target ${JSON.stringify(target)}`);
        }
        portHint = parsedPort;
      } else {
        portHint = rawPort;
      }
    }
  }

  hostPart = hostPart.trim();
  if (!hostPart) {
    throw new Error(
      `Invalid Kubernetes discovery target ${JSON.stringify(target)}: missing service name`,
    );
  }

  if (hostPart.includes("/")) {
    const slashParts = hostPart.split("/");
    if (slashParts.length !== 2) {
      throw new Error(`Invalid Kubernetes discovery target ${JSON.stringify(target)}`);
    }
    const ns = slashParts[0].trim();
    const svc = slashParts[1].trim();
    if (!ns || !svc) {
      throw new Error(`Invalid Kubernetes discovery target ${JSON.stringify(target)}`);
    }
    return { service: svc, namespace: ns, portHint };
  }

  if (hostPart.includes(".")) {
    const parts = hostPart.split(".").map((p) => p.trim());
    const svc = parts[0] ?? "";
    const ns = parts.length > 1 && parts[1] ? parts[1] : defaultNamespace;
    if (!svc) {
      throw new Error(`Invalid Kubernetes discovery target ${JSON.stringify(target)}`);
    }
    return { service: svc, namespace: ns, portHint };
  }

  return { service: hostPart, namespace: defaultNamespace, portHint };
}

interface MutableInstanceBuilder {
  id: string;
  name: string;
  metadata: Record<string, string>;
  endpoints: string[];
}

function finalizeInstances(byId: Map<string, MutableInstanceBuilder>): ServiceInstance[] {
  const result: ServiceInstance[] = [];
  for (const builder of byId.values()) {
    if (builder.endpoints.length > 0) {
      result.push(
        new ServiceInstance({
          id: builder.id,
          name: builder.name,
          metadata: builder.metadata,
          endpoints: builder.endpoints,
        }),
      );
    }
  }
  result.sort((a, b) => cmpStr(a.id, b.id) || cmpStr(a.endpoints[0] ?? "", b.endpoints[0] ?? ""));
  return result;
}

/**
 * Convert a Kubernetes `v1/Endpoints` object into Kratos {@link ServiceInstance} list.
 *
 * Only ready `subsets[*].addresses` are included; `notReadyAddresses` are ignored.
 */
export function endpointsToInstances(
  epObj: Record<string, unknown>,
  options?: EndpointsConvertOptions,
): ServiceInstance[] {
  const defaultSchemes = options?.defaultSchemes ?? DEFAULT_SCHEMES;
  const portHint = options?.portHint ?? null;

  const meta = isRecord(epObj.metadata) ? epObj.metadata : {};
  const svcName = typeof meta.name === "string" ? meta.name : "";
  const namespace = typeof meta.namespace === "string" ? meta.namespace : "";
  const subsets = Array.isArray(epObj.subsets) ? epObj.subsets : [];

  const byId = new Map<string, MutableInstanceBuilder>();

  for (const subset of subsets) {
    if (!isRecord(subset)) {
      continue;
    }
    const addresses = Array.isArray(subset.addresses) ? subset.addresses : [];
    const ports = Array.isArray(subset.ports) ? subset.ports : [];
    if (addresses.length === 0) {
      continue;
    }

    const matchedPorts: Array<[number, readonly string[]]> = [];
    if (ports.length > 0) {
      for (const p of ports) {
        if (!isRecord(p)) {
          continue;
        }
        const proto = String(p.protocol ?? "TCP").toUpperCase();
        if (proto !== "TCP") {
          continue;
        }
        const rawPort = p.port;
        if (typeof rawPort !== "number" || !Number.isInteger(rawPort) || rawPort <= 0) {
          continue;
        }
        const portName = typeof p.name === "string" ? p.name : "";
        const appProtocol =
          p.appProtocol !== undefined && p.appProtocol !== null
            ? String(p.appProtocol)
            : undefined;
        if (!portMatchesHint(rawPort, portName, portHint)) {
          continue;
        }
        const schemes = inferPortSchemes(portName, appProtocol, defaultSchemes);
        matchedPorts.push([rawPort, schemes]);
      }
    } else if (typeof portHint === "number" && portHint > 0) {
      matchedPorts.push([portHint, defaultSchemes]);
    }

    if (matchedPorts.length === 0) {
      continue;
    }

    for (const addr of addresses) {
      if (!isRecord(addr)) {
        continue;
      }
      const ip = typeof addr.ip === "string" ? addr.ip.trim() : "";
      if (!ip) {
        continue;
      }

      const targetRef = isRecord(addr.targetRef) ? addr.targetRef : {};
      const uid = typeof targetRef.uid === "string" ? targetRef.uid : "";
      const podName = typeof targetRef.name === "string" ? targetRef.name : "";
      const nodeName = typeof addr.nodeName === "string" ? addr.nodeName : "";
      const hostname = typeof addr.hostname === "string" ? addr.hostname : "";

      const instId = uid || podName || ip;
      let inst = byId.get(instId);
      if (!inst) {
        const md: Record<string, string> = {};
        if (namespace) md.namespace = namespace;
        if (nodeName) md.node = nodeName;
        if (podName) md.pod = podName;
        if (hostname) md.hostname = hostname;
        inst = {
          id: instId,
          name: svcName,
          metadata: md,
          endpoints: [],
        };
        byId.set(instId, inst);
      }

      for (const [portNum, schemes] of matchedPorts) {
        const hostPort = formatHostPort(ip, portNum);
        for (const scheme of schemes) {
          appendUnique(inst.endpoints, `${scheme}://${hostPort}`);
        }
      }
    }
  }

  return finalizeInstances(byId);
}

/**
 * Convert Kubernetes `discovery.k8s.io/v1/EndpointSlice` objects into Kratos {@link ServiceInstance} list.
 *
 * Excludes endpoints with `conditions.ready === false` or `conditions.terminating === true`.
 * Extracts `zone`, `node`, `pod`, `hostname`, and `namespace` into `ServiceInstance.metadata`.
 */
export function endpointSlicesToInstances(
  slices: readonly Record<string, unknown>[],
  options?: EndpointSlicesConvertOptions,
): ServiceInstance[] {
  const defaultSchemes = options?.defaultSchemes ?? DEFAULT_SCHEMES;
  const portHint = options?.portHint ?? null;
  const explicitServiceName = options?.serviceName ?? "";

  const byId = new Map<string, MutableInstanceBuilder>();

  for (const sliceObj of slices) {
    if (!isRecord(sliceObj)) {
      continue;
    }
    const meta = isRecord(sliceObj.metadata) ? sliceObj.metadata : {};
    const labels = isRecord(meta.labels) ? meta.labels : {};
    const namespace = typeof meta.namespace === "string" ? meta.namespace : "";
    const labelSvcName =
      typeof labels["kubernetes.io/service-name"] === "string"
        ? labels["kubernetes.io/service-name"]
        : "";
    const metaName = typeof meta.name === "string" ? meta.name : "";
    const resolvedSvc = explicitServiceName || labelSvcName || metaName;

    const ports = Array.isArray(sliceObj.ports) ? sliceObj.ports : [];
    const endpoints = Array.isArray(sliceObj.endpoints) ? sliceObj.endpoints : [];
    if (endpoints.length === 0) {
      continue;
    }

    const matchedPorts: Array<[number, readonly string[]]> = [];
    if (ports.length > 0) {
      for (const p of ports) {
        if (!isRecord(p)) {
          continue;
        }
        const proto = String(p.protocol ?? "TCP").toUpperCase();
        if (proto !== "TCP") {
          continue;
        }
        const rawPort = p.port;
        if (typeof rawPort !== "number" || !Number.isInteger(rawPort) || rawPort <= 0) {
          continue;
        }
        const portName = typeof p.name === "string" ? p.name : "";
        const appProtocol =
          p.appProtocol !== undefined && p.appProtocol !== null
            ? String(p.appProtocol)
            : undefined;
        if (!portMatchesHint(rawPort, portName, portHint)) {
          continue;
        }
        const schemes = inferPortSchemes(portName, appProtocol, defaultSchemes);
        matchedPorts.push([rawPort, schemes]);
      }
    } else if (typeof portHint === "number" && portHint > 0) {
      matchedPorts.push([portHint, defaultSchemes]);
    }

    if (matchedPorts.length === 0) {
      continue;
    }

    for (const ep of endpoints) {
      if (!isRecord(ep)) {
        continue;
      }
      const conditions = isRecord(ep.conditions) ? ep.conditions : {};
      if (conditions.ready === false || conditions.terminating === true) {
        continue;
      }

      const addresses = Array.isArray(ep.addresses) ? ep.addresses : [];
      if (addresses.length === 0) {
        continue;
      }

      const targetRef = isRecord(ep.targetRef) ? ep.targetRef : {};
      const uid = typeof targetRef.uid === "string" ? targetRef.uid : "";
      const podName = typeof targetRef.name === "string" ? targetRef.name : "";
      const topology = isRecord(ep.deprecatedTopology)
        ? ep.deprecatedTopology
        : isRecord(ep.topology)
          ? ep.topology
          : {};
      const nodeName =
        (typeof ep.nodeName === "string" && ep.nodeName) ||
        (typeof topology["kubernetes.io/hostname"] === "string"
          ? topology["kubernetes.io/hostname"]
          : "") ||
        "";
      const zone =
        (typeof ep.zone === "string" && ep.zone) ||
        (typeof topology["topology.kubernetes.io/zone"] === "string"
          ? topology["topology.kubernetes.io/zone"]
          : "") ||
        "";
      const hostname = typeof ep.hostname === "string" ? ep.hostname : "";

      for (const rawIp of addresses) {
        const ip = typeof rawIp === "string" ? rawIp.trim() : "";
        if (!ip) {
          continue;
        }

        const instId = uid || podName || ip;
        let inst = byId.get(instId);
        if (!inst) {
          const md: Record<string, string> = {};
          if (namespace) md.namespace = namespace;
          if (zone) md.zone = zone;
          if (nodeName) md.node = nodeName;
          if (podName) md.pod = podName;
          if (hostname) md.hostname = hostname;
          inst = {
            id: instId,
            name: resolvedSvc,
            metadata: md,
            endpoints: [],
          };
          byId.set(instId, inst);
        } else {
          if (zone && !inst.metadata.zone) inst.metadata.zone = zone;
          if (nodeName && !inst.metadata.node) inst.metadata.node = nodeName;
          if (podName && !inst.metadata.pod) inst.metadata.pod = podName;
        }

        for (const [portNum, schemes] of matchedPorts) {
          const hostPort = formatHostPort(ip, portNum);
          for (const scheme of schemes) {
            appendUnique(inst.endpoints, `${scheme}://${hostPort}`);
          }
        }
      }
    }
  }

  return finalizeInstances(byId);
}

interface KubeHttpResponse {
  readonly statusCode: number;
  readText(): Promise<string>;
  readJson(): Promise<unknown>;
  lines(): AsyncIterable<string>;
  close(): void;
}

function buildKubeUrl(baseUrl: string, path: string, params?: Record<string, string>): URL {
  const trimmedBase = baseUrl.replace(/\/+$/, "");
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  const url = new URL(`${trimmedBase}${normalizedPath}`);
  if (params) {
    for (const [k, v] of Object.entries(params)) {
      url.searchParams.set(k, v);
    }
  }
  return url;
}

function makeAbortError(reason?: unknown): Error {
  if (reason instanceof Error) {
    return reason;
  }
  const err = new Error(typeof reason === "string" && reason ? reason : "The operation was aborted");
  err.name = "AbortError";
  return err;
}

function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }
  if (signal?.aborted) {
    return Promise.reject(makeAbortError(signal.reason));
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(makeAbortError(signal?.reason));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function* splitUtf8Lines(
  chunks: AsyncIterable<Uint8Array | string>,
): AsyncGenerator<string, void, undefined> {
  const decoder = new TextDecoder("utf-8");
  let buffer = "";

  for await (const chunk of chunks) {
    const text = typeof chunk === "string" ? chunk : decoder.decode(chunk, { stream: true });
    buffer += text;

    let newlineIdx = buffer.indexOf("\n");
    while (newlineIdx >= 0) {
      let line = buffer.slice(0, newlineIdx);
      buffer = buffer.slice(newlineIdx + 1);
      if (line.endsWith("\r")) {
        line = line.slice(0, -1);
      }
      const trimmed = line.trim();
      if (trimmed) {
        yield trimmed;
      }
      newlineIdx = buffer.indexOf("\n");
    }
  }

  buffer += decoder.decode();
  const tail = buffer.trim();
  if (tail) {
    yield tail;
  }
}

async function* readableStreamChunks(
  body: ReadableStream<Uint8Array>,
  signal?: AbortSignal,
): AsyncGenerator<Uint8Array, void, undefined> {
  const reader = body.getReader();
  const onAbort = (): void => {
    void reader.cancel(signal?.reason).catch(() => {});
  };
  if (signal) {
    if (signal.aborted) {
      onAbort();
      throw makeAbortError(signal.reason);
    }
    signal.addEventListener("abort", onAbort, { once: true });
  }
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        return;
      }
      if (value && value.byteLength > 0) {
        yield value;
      }
    }
  } finally {
    signal?.removeEventListener("abort", onAbort);
    try {
      await reader.cancel();
    } catch {
      // Ignore cancel errors on closed stream
    }
    reader.releaseLock();
  }
}

function requestViaFetch(
  fetchImpl: typeof globalThis.fetch,
  url: URL,
  headers: Record<string, string>,
  options: { stream: boolean; timeoutMs: number; signal?: AbortSignal },
): Promise<KubeHttpResponse> {
  return (async () => {
    const reqController = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;

    const onCallerAbort = (): void => {
      reqController.abort(options.signal?.reason ?? makeAbortError());
    };
    if (options.signal) {
      if (options.signal.aborted) {
        throw makeAbortError(options.signal.reason);
      }
      options.signal.addEventListener("abort", onCallerAbort, { once: true });
    }

    if (options.timeoutMs > 0) {
      timer = setTimeout(() => {
        const err = new Error(`Kubernetes API request timed out after ${options.timeoutMs}ms`);
        err.name = "TimeoutError";
        reqController.abort(err);
      }, options.timeoutMs);
    }

    const clearTimer = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
    };

    const cleanupAll = (): void => {
      clearTimer();
      options.signal?.removeEventListener("abort", onCallerAbort);
    };

    let resp: Response;
    try {
      resp = await fetchImpl(url.toString(), {
        method: "GET",
        headers,
        signal: reqController.signal,
      });
    } catch (err) {
      cleanupAll();
      throw err;
    }

    // For Watch streams, timeout applies only to establishing the HTTP response headers.
    if (options.stream) {
      clearTimer();
    }

    const close = (): void => {
      cleanupAll();
      if (!reqController.signal.aborted) {
        reqController.abort();
      }
      void resp.body?.cancel().catch(() => {});
    };

    return {
      statusCode: resp.status,
      async readText(): Promise<string> {
        try {
          return await resp.text();
        } finally {
          cleanupAll();
        }
      },
      async readJson(): Promise<unknown> {
        try {
          const text = await resp.text();
          return JSON.parse(text);
        } finally {
          cleanupAll();
        }
      },
      lines(): AsyncIterable<string> {
        if (!resp.body) {
          cleanupAll();
          return {
            async *[Symbol.asyncIterator]() {
              // Empty stream
            },
          };
        }
        const body = resp.body;
        return {
          async *[Symbol.asyncIterator]() {
            try {
              for await (const line of splitUtf8Lines(
                readableStreamChunks(body, reqController.signal),
              )) {
                yield line;
              }
            } finally {
              cleanupAll();
            }
          },
        };
      },
      close,
    };
  })();
}

function requestViaNodeHttp(
  url: URL,
  headers: Record<string, string>,
  options: {
    stream: boolean;
    timeoutMs: number;
    signal?: AbortSignal;
    ca?: string | Buffer;
    tlsVerify: boolean;
  },
): Promise<KubeHttpResponse> {
  return new Promise<KubeHttpResponse>((resolve, reject) => {
    if (options.signal?.aborted) {
      reject(makeAbortError(options.signal.reason));
      return;
    }

    const isHttps = url.protocol === "https:";
    let settled = false;
    let activeRes: nodeHttp.IncomingMessage | null = null;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const clearTimer = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
    };

    const cleanupSignal = (): void => {
      options.signal?.removeEventListener("abort", onAbort);
    };

    const reqOptions: nodeHttps.RequestOptions = {
      method: "GET",
      headers,
      // Use a dedicated unpooled socket for long-lived Watch streams so they never pin global agents.
      agent: options.stream ? false : undefined,
    };
    if (isHttps) {
      reqOptions.rejectUnauthorized = options.tlsVerify;
      if (options.ca !== undefined) {
        reqOptions.ca = options.ca;
      }
    }

    const req = isHttps
      ? nodeHttps.request(url, reqOptions)
      : nodeHttp.request(url, reqOptions);

    const onAbort = (): void => {
      clearTimer();
      cleanupSignal();
      const abortErr = makeAbortError(options.signal?.reason);
      req.destroy(abortErr);
      if (activeRes) {
        activeRes.destroy(abortErr);
      }
      if (!settled) {
        settled = true;
        reject(abortErr);
      }
    };

    options.signal?.addEventListener("abort", onAbort, { once: true });

    if (options.timeoutMs > 0) {
      timer = setTimeout(() => {
        const timeoutErr = new Error(
          `Kubernetes API request timed out after ${options.timeoutMs}ms`,
        );
        timeoutErr.name = "TimeoutError";
        cleanupSignal();
        req.destroy(timeoutErr);
        if (activeRes) {
          activeRes.destroy(timeoutErr);
        }
        if (!settled) {
          settled = true;
          reject(timeoutErr);
        }
      }, options.timeoutMs);
    }

    req.once("error", (err) => {
      clearTimer();
      cleanupSignal();
      if (!settled) {
        settled = true;
        reject(err);
      }
    });

    req.once("response", (res) => {
      activeRes = res;
      // For Watch streams, timeout applies only to establishing response headers.
      if (options.stream) {
        clearTimer();
      }
      if (settled) {
        res.destroy();
        return;
      }
      settled = true;

      const statusCode = res.statusCode ?? 0;

      const close = (): void => {
        clearTimer();
        cleanupSignal();
        req.destroy();
        res.destroy();
      };

      const readText = async (): Promise<string> => {
        try {
          const chunks: Buffer[] = [];
          for await (const chunk of res) {
            chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : Buffer.from(chunk));
          }
          return Buffer.concat(chunks).toString("utf-8");
        } finally {
          clearTimer();
          cleanupSignal();
        }
      };

      resolve({
        statusCode,
        readText,
        async readJson(): Promise<unknown> {
          const text = await readText();
          return JSON.parse(text);
        },
        lines(): AsyncIterable<string> {
          return {
            async *[Symbol.asyncIterator]() {
              try {
                for await (const line of splitUtf8Lines(res as AsyncIterable<Buffer | string>)) {
                  yield line;
                }
              } finally {
                clearTimer();
                cleanupSignal();
                res.destroy();
                req.destroy();
              }
            },
          };
        },
        close,
      });
    });

    req.end();
  });
}

function detectDefaultApiServer(): string {
  const host = (process.env.KUBERNETES_SERVICE_HOST ?? "").trim();
  if (!host) {
    throw new Error(
      "Kubernetes API server address not provided and KUBERNETES_SERVICE_HOST is not set. " +
        "Pass apiServer (e.g. 'http://127.0.0.1:8001' with kubectl proxy) when running outside a cluster.",
    );
  }
  const port = (process.env.KUBERNETES_SERVICE_PORT ?? "443").trim() || "443";
  const formattedHost =
    host.includes(":") && !(host.startsWith("[") && host.endsWith("]")) ? `[${host}]` : host;
  return `https://${formattedHost}:${port}`;
}

function detectDefaultNamespace(): string {
  try {
    if (fs.existsSync(SA_NAMESPACE_PATH) && fs.statSync(SA_NAMESPACE_PATH).isFile()) {
      const content = fs.readFileSync(SA_NAMESPACE_PATH, "utf-8").trim();
      if (content) {
        return content;
      }
    }
  } catch {
    // Fallback to default namespace
  }
  return "default";
}

function fileExists(filePath: string): boolean {
  try {
    return fs.existsSync(filePath) && fs.statSync(filePath).isFile();
  } catch {
    return false;
  }
}

class KubeWatcher implements Watcher {
  private readonly target: KubeTarget;
  private readonly abortController = new AbortController();
  private readonly queue: Array<ServiceInstance[] | null> = [];
  private readonly waiters: Array<{
    resolve: (value: ServiceInstance[]) => void;
    reject: (err: Error) => void;
  }> = [];

  private stopped = false;
  private hasEmitted = false;
  private lastInstances: ServiceInstance[] = [];
  private readonly loopPromise: Promise<void>;

  constructor(
    private readonly discovery: KubeDiscovery,
    serviceName: string,
  ) {
    this.target = parseKubeTarget(serviceName, discovery.defaultNamespace);
    this.loopPromise = this.runLoop();
  }

  private enqueue(batch: ServiceInstance[] | null): void {
    const waiter = this.waiters.shift();
    if (waiter) {
      if (batch === null || this.stopped) {
        waiter.reject(new Error("watcher stopped"));
      } else {
        waiter.resolve(batch);
      }
      return;
    }
    this.queue.push(batch);
  }

  private emitIfChanged(instances: ServiceInstance[], allowEmptyInitial = false): void {
    if (this.stopped) {
      return;
    }
    if (!this.hasEmitted) {
      if (instances.length === 0 && !allowEmptyInitial) {
        return;
      }
      this.hasEmitted = true;
      this.lastInstances = [...instances];
      this.enqueue([...instances]);
      return;
    }

    if (!instancesEqual(instances, this.lastInstances)) {
      this.lastInstances = [...instances];
      this.enqueue([...instances]);
    }
  }

  private async listInitial(): Promise<{
    rv: string;
    slicesByName: Map<string, Record<string, unknown>>;
  }> {
    const { namespace, service, portHint } = this.target;
    const slicesByName = new Map<string, Record<string, unknown>>();
    const signal = this.abortController.signal;

    if (this.discovery.resource === "endpoints") {
      const resp = await this.discovery._request(
        `/api/v1/namespaces/${encodeURIComponent(namespace)}/endpoints`,
        { fieldSelector: `metadata.name=${service}` },
        { stream: false, signal },
      );
      if (resp.statusCode < 200 || resp.statusCode >= 300) {
        const body = await resp.readText();
        throw new KubeApiError(
          resp.statusCode,
          `Kubernetes Endpoints LIST failed with HTTP ${resp.statusCode}`,
          body,
        );
      }
      const data = await resp.readJson();
      const record = isRecord(data) ? data : {};
      const meta = isRecord(record.metadata) ? record.metadata : {};
      const rv = typeof meta.resourceVersion === "string" ? meta.resourceVersion : "";
      let instances: ServiceInstance[];
      if (Array.isArray(record.items)) {
        if (record.items.length > 0 && isRecord(record.items[0])) {
          instances = endpointsToInstances(record.items[0], {
            defaultSchemes: this.discovery._defaultSchemes,
            portHint,
          });
        } else {
          instances = [];
        }
      } else {
        instances = endpointsToInstances(record, {
          defaultSchemes: this.discovery._defaultSchemes,
          portHint,
        });
      }
      this.emitIfChanged(instances);
      return { rv, slicesByName };
    }

    // endpointslices
    const resp = await this.discovery._request(
      `/apis/discovery.k8s.io/v1/namespaces/${encodeURIComponent(namespace)}/endpointslices`,
      { labelSelector: `kubernetes.io/service-name=${service}` },
      { stream: false, signal },
    );
    if (resp.statusCode < 200 || resp.statusCode >= 300) {
      const body = await resp.readText();
      throw new KubeApiError(
        resp.statusCode,
        `Kubernetes EndpointSlices LIST failed with HTTP ${resp.statusCode}`,
        body,
      );
    }
    const data = await resp.readJson();
    const record = isRecord(data) ? data : {};
    const meta = isRecord(record.metadata) ? record.metadata : {};
    const rv = typeof meta.resourceVersion === "string" ? meta.resourceVersion : "";
    const items = Array.isArray(record.items) ? record.items : [];
    for (const item of items) {
      if (isRecord(item)) {
        const itemMeta = isRecord(item.metadata) ? item.metadata : {};
        const name = typeof itemMeta.name === "string" ? itemMeta.name : "";
        if (name) {
          slicesByName.set(name, item);
        }
      }
    }
    const instances = endpointSlicesToInstances([...slicesByName.values()], {
      serviceName: service,
      defaultSchemes: this.discovery._defaultSchemes,
      portHint,
    });
    this.emitIfChanged(instances);
    return { rv, slicesByName };
  }

  private async watchOnce(
    resourceVersion: string,
    slicesByName: Map<string, Record<string, unknown>>,
  ): Promise<{
    action: "continue" | "relist" | "retry" | "stop";
    latestRv: string;
    eventCount: number;
  }> {
    const { namespace, service, portHint } = this.target;
    const signal = this.abortController.signal;

    const isEndpoints = this.discovery.resource === "endpoints";
    const path = isEndpoints
      ? `/api/v1/namespaces/${encodeURIComponent(namespace)}/endpoints`
      : `/apis/discovery.k8s.io/v1/namespaces/${encodeURIComponent(namespace)}/endpointslices`;
    const params: Record<string, string> = isEndpoints
      ? {
          fieldSelector: `metadata.name=${service}`,
          watch: "true",
          allowWatchBookmarks: "true",
        }
      : {
          labelSelector: `kubernetes.io/service-name=${service}`,
          watch: "true",
          allowWatchBookmarks: "true",
        };

    if (resourceVersion) {
      params.resourceVersion = resourceVersion;
    }
    if (this.discovery._watchTimeoutSeconds !== undefined) {
      params.timeoutSeconds = String(this.discovery._watchTimeoutSeconds);
    }

    let latestRv = resourceVersion;
    let eventCount = 0;

    const resp = await this.discovery._request(path, params, { stream: true, signal });
    if (resp.statusCode === 410) {
      resp.close();
      return { action: "relist", latestRv: "", eventCount };
    }
    if (resp.statusCode < 200 || resp.statusCode >= 300) {
      const body = await resp.readText();
      throw new KubeApiError(
        resp.statusCode,
        `Kubernetes Watch failed with HTTP ${resp.statusCode}`,
        body,
      );
    }

    try {
      for await (const line of resp.lines()) {
        if (this.stopped) {
          return { action: "stop", latestRv, eventCount };
        }
        const parsed = JSON.parse(line);
        if (!isRecord(parsed)) {
          continue;
        }
        eventCount += 1;
        const evType = typeof parsed.type === "string" ? parsed.type.toUpperCase() : "";
        const obj = isRecord(parsed.object) ? parsed.object : {};

        if (evType === "ERROR") {
          const code = typeof obj.code === "number" ? obj.code : undefined;
          const reason = typeof obj.reason === "string" ? obj.reason : "";
          if (code === 410 || reason === "Expired") {
            return { action: "relist", latestRv: "", eventCount };
          }
          this.discovery._onError?.(
            new KubeApiError(
              code ?? 500,
              `Kubernetes watch ERROR event for ${namespace}/${service}: ${reason || JSON.stringify(obj)}`,
            ),
          );
          return { action: "retry", latestRv: "", eventCount };
        }

        const objMeta = isRecord(obj.metadata) ? obj.metadata : {};
        if (typeof objMeta.resourceVersion === "string" && objMeta.resourceVersion) {
          latestRv = objMeta.resourceVersion;
        }

        if (evType === "BOOKMARK") {
          continue;
        }

        if (isEndpoints) {
          if (evType === "ADDED" || evType === "MODIFIED") {
            const instances = endpointsToInstances(obj, {
              defaultSchemes: this.discovery._defaultSchemes,
              portHint,
            });
            this.emitIfChanged(instances);
          } else if (evType === "DELETED") {
            this.emitIfChanged([]);
          }
        } else {
          const sliceName = typeof objMeta.name === "string" ? objMeta.name : "";
          if ((evType === "ADDED" || evType === "MODIFIED") && sliceName) {
            slicesByName.set(sliceName, obj);
          } else if (evType === "DELETED" && sliceName) {
            slicesByName.delete(sliceName);
          }
          const instances = endpointSlicesToInstances([...slicesByName.values()], {
            serviceName: service,
            defaultSchemes: this.discovery._defaultSchemes,
            portHint,
          });
          this.emitIfChanged(instances);
        }
      }
    } finally {
      resp.close();
    }

    return { action: "continue", latestRv, eventCount };
  }

  private async runLoop(): Promise<void> {
    let resourceVersion = "";
    let slicesByName = new Map<string, Record<string, unknown>>();
    let needList = true;
    const signal = this.abortController.signal;

    while (!this.stopped) {
      try {
        if (needList) {
          const res = await this.listInitial();
          resourceVersion = res.rv;
          slicesByName = res.slicesByName;
          needList = false;
        }

        const { action, latestRv, eventCount } = await this.watchOnce(
          resourceVersion,
          slicesByName,
        );
        resourceVersion = latestRv;

        if (action === "stop" || this.stopped) {
          return;
        }
        if (action === "relist") {
          needList = true;
          continue;
        }
        if (action === "retry") {
          needList = true;
          await abortableSleep(this.discovery._resyncBackoffMs, signal);
          continue;
        }
        // action === "continue": watch stream closed cleanly (e.g. server timeout)
        if (eventCount === 0) {
          await abortableSleep(this.discovery._resyncBackoffMs, signal);
        }
      } catch (err) {
        if (this.stopped || signal.aborted) {
          return;
        }
        this.discovery._onError?.(err);
        needList = true;
        resourceVersion = "";
        try {
          await abortableSleep(this.discovery._resyncBackoffMs, signal);
        } catch {
          return;
        }
      }
    }
  }

  async next(): Promise<ServiceInstance[]> {
    if (this.stopped) {
      throw new Error("watcher stopped");
    }
    if (this.queue.length > 0) {
      const nextItem = this.queue.shift()!;
      if (nextItem === null || this.stopped) {
        throw new Error("watcher stopped");
      }
      return nextItem;
    }
    return new Promise<ServiceInstance[]>((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }

  async stop(): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.discovery._removeWatcher(this);
    this.abortController.abort(new Error("watcher stopped"));
    while (this.waiters.length > 0) {
      const w = this.waiters.shift()!;
      w.reject(new Error("watcher stopped"));
    }
    this.queue.length = 0;
    try {
      await this.loopPromise;
    } catch {
      // Ignore cancellation errors on shutdown
    }
  }
}

/**
 * Zero-extra-dependency Kubernetes `Discovery` for Kratos HTTP and gRPC clients.
 *
 * Directly queries and watches the Kubernetes API Server (`v1/Endpoints` or
 * `discovery.k8s.io/v1/EndpointSlices`) using built-in `node:http` / `node:https`
 * (or an optional custom `fetch`), analogous to `sercand/kuberesolver` in Go.
 *
 * Works out-of-the-box inside a Kubernetes Pod using the mounted ServiceAccount
 * token (re-read dynamically on every request for projected token rotation) and
 * cluster CA certificate, or outside a cluster via `apiServer` + `token`.
 */
export class KubeDiscovery implements Discovery, AsyncDisposable {
  readonly apiServer: string;
  readonly defaultNamespace: string;
  readonly resource: ResourceKind;

  /** @internal */
  readonly _defaultSchemes: readonly string[];
  /** @internal */
  readonly _resyncBackoffMs: number;
  /** @internal */
  readonly _requestTimeoutMs: number;
  /** @internal */
  readonly _watchTimeoutSeconds?: number;
  /** @internal */
  readonly _onError?: (err: unknown) => void;

  private readonly staticToken?: string;
  private readonly tokenFile?: string;
  private readonly caCert?: string | Buffer;
  private readonly tlsVerify: boolean;
  private readonly fetchImpl?: typeof globalThis.fetch;
  private readonly watchers = new Set<KubeWatcher>();
  private closed = false;

  constructor(options?: KubeDiscoveryOptions) {
    const resource = options?.resource ?? "endpoints";
    if (resource !== "endpoints" && resource !== "endpointslices") {
      throw new Error(
        `Unsupported Kubernetes discovery resource ${JSON.stringify(resource)}; expected 'endpoints' or 'endpointslices'`,
      );
    }
    this.resource = resource;

    this.apiServer = options?.apiServer
      ? options.apiServer.replace(/\/+$/, "")
      : detectDefaultApiServer();
    this.defaultNamespace = options?.namespace ? options.namespace : detectDefaultNamespace();

    if (options?.token !== undefined) {
      this.staticToken = options.token;
    } else if (options?.tokenFile !== undefined) {
      this.tokenFile = options.tokenFile;
    } else if (fileExists(SA_TOKEN_PATH)) {
      this.tokenFile = SA_TOKEN_PATH;
    }

    this._defaultSchemes = options?.defaultSchemes ? [...options.defaultSchemes] : DEFAULT_SCHEMES;
    this._resyncBackoffMs = options?.resyncBackoffMs ?? 1000;
    this._requestTimeoutMs = options?.requestTimeoutMs ?? 10000;
    this._watchTimeoutSeconds = options?.watchTimeoutSeconds;
    this._onError = options?.onError;
    this.tlsVerify = options?.tlsVerify ?? true;
    this.fetchImpl = options?.fetch;

    if (options?.caCert !== undefined) {
      this.caCert =
        typeof options.caCert === "string" ? options.caCert : Buffer.from(options.caCert);
    } else if (options?.caCertPath !== undefined) {
      this.caCert = fs.readFileSync(options.caCertPath);
    } else if (this.apiServer.startsWith("https://") && fileExists(SA_CA_CERT_PATH)) {
      this.caCert = fs.readFileSync(SA_CA_CERT_PATH);
    }
  }

  private readToken(): string {
    if (this.staticToken !== undefined) {
      return this.staticToken;
    }
    if (this.tokenFile !== undefined) {
      try {
        return fs.readFileSync(this.tokenFile, "utf-8").trim();
      } catch (err) {
        this._onError?.(err);
        return "";
      }
    }
    return "";
  }

  private authHeaders(): Record<string, string> {
    const headers: Record<string, string> = {
      Accept: "application/json",
    };
    const tok = this.readToken();
    if (tok) {
      headers.Authorization = `Bearer ${tok}`;
    }
    return headers;
  }

  /** @internal */
  _request(
    path: string,
    params: Record<string, string> | undefined,
    options: { stream: boolean; signal?: AbortSignal },
  ): Promise<KubeHttpResponse> {
    const url = buildKubeUrl(this.apiServer, path, params);
    const headers = this.authHeaders();
    if (this.fetchImpl) {
      return requestViaFetch(this.fetchImpl, url, headers, {
        stream: options.stream,
        timeoutMs: this._requestTimeoutMs,
        signal: options.signal,
      });
    }
    return requestViaNodeHttp(url, headers, {
      stream: options.stream,
      timeoutMs: this._requestTimeoutMs,
      signal: options.signal,
      ca: this.caCert,
      tlsVerify: this.tlsVerify,
    });
  }

  /**
   * Fetch current ready Pod endpoints for `serviceName`.
   */
  async getService(serviceName: string): Promise<ServiceInstance[]> {
    const target = parseKubeTarget(serviceName, this.defaultNamespace);

    if (this.resource === "endpoints") {
      const resp = await this._request(
        `/api/v1/namespaces/${encodeURIComponent(target.namespace)}/endpoints/${encodeURIComponent(target.service)}`,
        undefined,
        { stream: false },
      );
      if (resp.statusCode === 404) {
        resp.close();
        return [];
      }
      if (resp.statusCode < 200 || resp.statusCode >= 300) {
        const body = await resp.readText();
        throw new KubeApiError(
          resp.statusCode,
          `Kubernetes Endpoints GET failed with HTTP ${resp.statusCode}`,
          body,
        );
      }
      const data = await resp.readJson();
      return endpointsToInstances(isRecord(data) ? data : {}, {
        defaultSchemes: this._defaultSchemes,
        portHint: target.portHint,
      });
    }

    const resp = await this._request(
      `/apis/discovery.k8s.io/v1/namespaces/${encodeURIComponent(target.namespace)}/endpointslices`,
      { labelSelector: `kubernetes.io/service-name=${target.service}` },
      { stream: false },
    );
    if (resp.statusCode === 404) {
      resp.close();
      return [];
    }
    if (resp.statusCode < 200 || resp.statusCode >= 300) {
      const body = await resp.readText();
      throw new KubeApiError(
        resp.statusCode,
        `Kubernetes EndpointSlices LIST failed with HTTP ${resp.statusCode}`,
        body,
      );
    }
    const data = await resp.readJson();
    const record = isRecord(data) ? data : {};
    const items = Array.isArray(record.items) ? record.items.filter(isRecord) : [];
    return endpointSlicesToInstances(items, {
      serviceName: target.service,
      defaultSchemes: this._defaultSchemes,
      portHint: target.portHint,
    });
  }

  /**
   * Start watching Kubernetes endpoint changes for `serviceName`.
   */
  async watch(serviceName: string): Promise<Watcher> {
    if (this.closed) {
      throw new Error("KubeDiscovery is already closed");
    }
    const watcher = new KubeWatcher(this, serviceName);
    this.watchers.add(watcher);
    return watcher;
  }

  /** @internal */
  _removeWatcher(watcher: KubeWatcher): void {
    this.watchers.delete(watcher);
  }

  /**
   * Stop all active watchers and release resources.
   */
  async close(): Promise<void> {
    if (this.closed) {
      return;
    }
    this.closed = true;
    await Promise.all([...this.watchers].map((w) => w.stop()));
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

export const KubeResolverDiscovery = KubeDiscovery;
