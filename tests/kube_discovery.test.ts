import fs from "node:fs";
import nodeHttp from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import {
  KubeDiscovery,
  KubeResolverDiscovery,
  endpointSlicesToInstances,
  endpointsToInstances,
  parseKubeTarget,
} from "kratos-ts/contrib/registry";
import * as selector from "kratos-ts/selector";
import * as kgrpc from "kratos-ts/transport/grpc";
import * as http from "kratos-ts/transport/http";
import {
  TestServiceHTTPClient,
  registerTestServiceHTTPServer,
} from "./gen/testservice/v1/testservice_http_pb.js";
import { TestService, type GetItemRequest } from "./gen/testservice/v1/testservice_pb.js";

const encoder = new TextEncoder();

function ndjsonLine(obj: Record<string, unknown>): Uint8Array {
  return encoder.encode(`${JSON.stringify(obj)}\n`);
}

function createDeferred<T = void>(): {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
} {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

function makeStreamingResponse(
  producer: (
    enqueue: (chunk: Uint8Array) => void,
    signal: AbortSignal | undefined,
  ) => Promise<void>,
  signal?: AbortSignal,
): Response {
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      let closed = false;
      const safeClose = (): void => {
        if (!closed) {
          closed = true;
          try {
            controller.close();
          } catch {
            // Already closed/errored
          }
        }
      };
      const onAbort = (): void => {
        safeClose();
      };
      signal?.addEventListener("abort", onAbort, { once: true });

      void producer((chunk) => {
        if (!closed) {
          controller.enqueue(chunk);
        }
      }, signal)
        .then(() => {
          signal?.removeEventListener("abort", onAbort);
          safeClose();
        })
        .catch(() => {
          signal?.removeEventListener("abort", onAbort);
          safeClose();
        });
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

describe("Kubernetes native discovery (KubeDiscovery)", () => {
  it("parses sercand/kuberesolver and Kubernetes DNS target formats", () => {
    expect(parseKubeTarget("my-svc", "default")).toEqual({
      service: "my-svc",
      namespace: "default",
      portHint: null,
    });
    expect(parseKubeTarget("my-svc:9000", "default")).toEqual({
      service: "my-svc",
      namespace: "default",
      portHint: 9000,
    });
    expect(parseKubeTarget("my-svc:grpc", "default")).toEqual({
      service: "my-svc",
      namespace: "default",
      portHint: "grpc",
    });
    expect(parseKubeTarget("my-svc.prod:9000", "default")).toEqual({
      service: "my-svc",
      namespace: "prod",
      portHint: 9000,
    });
    expect(parseKubeTarget("my-svc.prod.svc.cluster.local:grpc", "default")).toEqual({
      service: "my-svc",
      namespace: "prod",
      portHint: "grpc",
    });
    expect(parseKubeTarget("prod/my-svc:9000", "default")).toEqual({
      service: "my-svc",
      namespace: "prod",
      portHint: 9000,
    });
    expect(parseKubeTarget("kubernetes://my-svc.prod:grpc", "default")).toEqual({
      service: "my-svc",
      namespace: "prod",
      portHint: "grpc",
    });

    // Two-slash kubernetes:// with named port (:grpc / :http) and ns/svc must not throw in parseTarget
    expect(http.parseTarget("kubernetes://my-svc.prod:http", { insecure: true })).toEqual({
      scheme: "kubernetes",
      authority: "",
      endpoint: "my-svc.prod:http",
    });
    expect(http.parseTarget("kubernetes://prod/my-svc:9000", { insecure: true })).toEqual({
      scheme: "kubernetes",
      authority: "",
      endpoint: "prod/my-svc:9000",
    });

    // Strictly reject three-slash kubernetes:/// and non-kubernetes schemes
    expect(() => parseKubeTarget("kubernetes:///my-svc.prod:grpc")).toThrow();
    expect(() => parseKubeTarget("discovery:///prod/my-svc:9000")).toThrow();
    expect(() => http.parseTarget("kubernetes:///my-svc.prod:grpc", { insecure: true })).toThrow();
    expect(() => new kgrpc.ClientChannel("kubernetes:///my-svc.prod:grpc")).toThrow();

    expect(() => parseKubeTarget("")).toThrow();
    expect(() => parseKubeTarget("prod/")).toThrow();
    expect(() => parseKubeTarget("/my-svc")).toThrow();
    expect(() => parseKubeTarget(":9000")).toThrow();
    expect(() => parseKubeTarget("a/b/c")).toThrow();
    expect(() => http.parseTarget("kubernetes://", { insecure: true })).toThrow();
    expect(() => http.parseTarget("kubernetes:///", { insecure: true })).toThrow();
  });

  it("auto-instantiates KubeDiscovery for kubernetes:// when discovery option is omitted", async () => {
    const prevHost = process.env.KUBERNETES_SERVICE_HOST;
    const prevPort = process.env.KUBERNETES_SERVICE_PORT;
    delete process.env.KUBERNETES_SERVICE_HOST;
    delete process.env.KUBERNETES_SERVICE_PORT;
    try {
      // Outside a cluster, omitting discovery on kubernetes:// delegates to KubeDiscovery()
      expect(() => new kgrpc.ClientChannel("kubernetes://order-service.prod:grpc")).toThrow(
        /KUBERNETES_SERVICE_HOST/,
      );
      expect(() => new http.Client("kubernetes://order-service.prod:http")).toThrow(
        /KUBERNETES_SERVICE_HOST/,
      );
      // Generic discovery:/// still requires an explicit discovery instance
      expect(() => new kgrpc.ClientChannel("discovery:///order-service")).toThrow(
        /requires a discovery instance/,
      );
      expect(() => new http.Client("discovery:///order-service")).toThrow(
        /requires a discovery instance/,
      );

      // KubeDiscovery must be paired with kubernetes://, not discovery:///
      await using kubeDisc = new KubeDiscovery({ apiServer: "http://127.0.0.1:8001" });
      expect(
        () => new kgrpc.ClientChannel("discovery:///order-service", { discovery: kubeDisc }),
      ).toThrow(/kubernetes:\/\//);
      expect(
        () => new http.Client("discovery:///order-service", { discovery: kubeDisc }),
      ).toThrow(/kubernetes:\/\//);

      // When KUBERNETES_SERVICE_HOST is set, both clients construct an owned KubeDiscovery and close cleanly
      process.env.KUBERNETES_SERVICE_HOST = "127.0.0.1";
      process.env.KUBERNETES_SERVICE_PORT = "6443";
      const ch = new kgrpc.ClientChannel("kubernetes://order-service.prod:grpc");
      await ch.close();
      const cli = new http.Client("kubernetes://order-service.prod:http");
      await cli.close();
    } finally {
      if (prevHost !== undefined) {
        process.env.KUBERNETES_SERVICE_HOST = prevHost;
      } else {
        delete process.env.KUBERNETES_SERVICE_HOST;
      }
      if (prevPort !== undefined) {
        process.env.KUBERNETES_SERVICE_PORT = prevPort;
      } else {
        delete process.env.KUBERNETES_SERVICE_PORT;
      }
    }
  });

  it("handles Endpoints getService, watch, BOOKMARK, 410 Gone re-LIST, and dynamic token rotation", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "kratos-kube-test-"));
    const tokenFile = path.join(tmpDir, "token");
    fs.writeFileSync(tokenFile, "token-v1\n", "utf-8");

    const seenAuthHeaders = new Map<string, string>();
    let watchCalls = 0;
    let listCalls = 0;
    const watch2Started = createDeferred<void>();
    const releaseWatch2 = createDeferred<void>();

    const makeEndpoints = (rv: string, ips: Array<[string, string, string]>) => ({
      kind: "Endpoints",
      metadata: { name: "order-service", namespace: "prod", resourceVersion: rv },
      subsets: [
        {
          addresses: ips.map(([ip, pod, node]) => ({
            ip,
            nodeName: node,
            targetRef: { kind: "Pod", name: pod, uid: `uid-${pod}` },
          })),
          notReadyAddresses: [
            {
              ip: "10.0.0.99",
              nodeName: "node-bad",
              targetRef: { kind: "Pod", name: "order-not-ready", uid: "uid-bad" },
            },
          ],
          ports: [
            { name: "grpc", port: 9000, protocol: "TCP" },
            { name: "http", port: 8000, protocol: "TCP" },
            { name: "metrics", port: 9100, protocol: "UDP" },
          ],
        },
      ],
    });

    const mockFetch: typeof globalThis.fetch = async (input, init) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
      const headers = new Headers(init?.headers);
      const auth = headers.get("Authorization") ?? "";
      const pathname = url.pathname;

      if (pathname === "/api/v1/namespaces/prod/endpoints/missing-svc") {
        return new Response(JSON.stringify({ kind: "Status", code: 404 }), { status: 404 });
      }

      if (pathname === "/api/v1/namespaces/prod/endpoints/order-service") {
        seenAuthHeaders.set("get", auth);
        const ep = makeEndpoints("10", [
          ["10.0.0.1", "pod-1", "node-1"],
          ["fd00::1", "pod-v6", "node-2"],
        ]);
        return new Response(JSON.stringify(ep), { status: 200 });
      }

      if (pathname === "/api/v1/namespaces/prod/endpoints") {
        expect(url.searchParams.get("fieldSelector")).toBe("metadata.name=order-service");
        if (url.searchParams.get("watch") !== "true") {
          listCalls += 1;
          seenAuthHeaders.set(`list-${listCalls}`, auth);
          if (listCalls === 1) {
            const ep1 = makeEndpoints("10", [["10.0.0.1", "pod-1", "node-1"]]);
            return new Response(
              JSON.stringify({ metadata: { resourceVersion: "10" }, items: [ep1] }),
              { status: 200 },
            );
          }
          const ep3 = makeEndpoints("20", [
            ["10.0.0.1", "pod-1", "node-1"],
            ["fd00::2", "pod-2", "node-2"],
            ["10.0.0.3", "pod-3", "node-3"],
          ]);
          return new Response(
            JSON.stringify({ metadata: { resourceVersion: "20" }, items: [ep3] }),
            { status: 200 },
          );
        }

        watchCalls += 1;
        seenAuthHeaders.set(`watch-${watchCalls}`, auth);
        expect(url.searchParams.get("allowWatchBookmarks")).toBe("true");

        if (watchCalls === 1) {
          expect(url.searchParams.get("resourceVersion")).toBe("10");
          return makeStreamingResponse(async (enqueue) => {
            const ep2 = makeEndpoints("11", [
              ["10.0.0.1", "pod-1", "node-1"],
              ["fd00::2", "pod-2", "node-2"],
            ]);
            enqueue(ndjsonLine({ type: "MODIFIED", object: ep2 }));
            enqueue(
              ndjsonLine({
                type: "BOOKMARK",
                object: { metadata: { name: "order-service", resourceVersion: "12" } },
              }),
            );
            // Rotate projected ServiceAccount token before triggering 410 Expired
            fs.writeFileSync(tokenFile, "token-v2\n", "utf-8");
            enqueue(
              ndjsonLine({
                type: "ERROR",
                object: {
                  kind: "Status",
                  status: "Failure",
                  reason: "Expired",
                  code: 410,
                },
              }),
            );
          }, init?.signal ?? undefined);
        }

        expect(url.searchParams.get("resourceVersion")).toBe("20");
        watch2Started.resolve();
        return makeStreamingResponse(async (_enqueue, signal) => {
          await Promise.race([
            releaseWatch2.promise,
            new Promise<void>((resolve) => {
              if (signal?.aborted) {
                resolve();
                return;
              }
              signal?.addEventListener("abort", () => resolve(), { once: true });
            }),
          ]);
        }, init?.signal ?? undefined);
      }

      throw new Error(`Unexpected request: ${url.toString()}`);
    };

    expect(KubeResolverDiscovery).toBe(KubeDiscovery);

    try {
      await using disc = new KubeDiscovery({
        apiServer: "https://kube-api.test",
        namespace: "prod",
        tokenFile,
        resource: "endpoints",
        resyncBackoffMs: 25,
        fetch: mockFetch,
      });

      // 404 returns empty array
      expect(await disc.getService("missing-svc")).toEqual([]);

      // getService parses named grpc/http ports, IPv6 brackets, metadata, ignores notReady & UDP
      const got = await disc.getService("order-service");
      expect(got).toHaveLength(2);
      const byId = new Map(got.map((ins) => [ins.id, ins]));
      expect(byId.get("uid-pod-1")?.endpoints).toEqual([
        "grpc://10.0.0.1:9000",
        "http://10.0.0.1:8000",
      ]);
      expect(byId.get("uid-pod-1")?.metadata).toEqual({
        namespace: "prod",
        node: "node-1",
        pod: "pod-1",
      });
      expect(byId.get("uid-pod-v6")?.endpoints).toEqual([
        "grpc://[fd00::1]:9000",
        "http://[fd00::1]:8000",
      ]);

      // Watch lifecycle: LIST -> MODIFIED -> BOOKMARK -> ERROR(410) -> re-LIST(token-v2) -> watch-2
      const watcher = await disc.watch("order-service.prod");

      const batch1 = await watcher.next();
      expect(batch1.map((ins) => ins.id)).toEqual(["uid-pod-1"]);

      const batch2 = await watcher.next();
      expect(batch2.map((ins) => ins.id)).toEqual(["uid-pod-1", "uid-pod-2"]);
      expect(batch2[1].endpoints).toEqual(["grpc://[fd00::2]:9000", "http://[fd00::2]:8000"]);

      const batch3 = await watcher.next();
      expect(batch3.map((ins) => ins.id)).toEqual(["uid-pod-1", "uid-pod-2", "uid-pod-3"]);

      await watch2Started.promise;
      releaseWatch2.resolve();
      await watcher.stop();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }

    // Verify projected token rotation was dynamically picked up between LIST/WATCH #1 and #2
    expect(seenAuthHeaders.get("list-1")).toBe("Bearer token-v1");
    expect(seenAuthHeaders.get("watch-1")).toBe("Bearer token-v1");
    expect(seenAuthHeaders.get("list-2")).toBe("Bearer token-v2");
    expect(seenAuthHeaders.get("watch-2")).toBe("Bearer token-v2");
  });

  it("aggregates multiple EndpointSlices, filters ready/terminating, routes by zone metadata, and handles DELETED slices", async () => {
    const sliceA = {
      metadata: {
        name: "payment-slice-a",
        namespace: "prod",
        resourceVersion: "100",
        labels: { "kubernetes.io/service-name": "payment" },
      },
      addressType: "IPv4",
      endpoints: [
        {
          addresses: ["10.1.0.1"],
          conditions: { ready: true, serving: true, terminating: false },
          nodeName: "node-a1",
          zone: "zone-a",
          targetRef: { kind: "Pod", name: "payment-a1", uid: "uid-a1" },
        },
        {
          addresses: ["10.1.0.2"],
          conditions: { ready: false, terminating: false },
          nodeName: "node-a2",
          zone: "zone-a",
          targetRef: { kind: "Pod", name: "payment-unready", uid: "uid-unready" },
        },
        {
          addresses: ["10.1.0.3"],
          conditions: { ready: true, terminating: true },
          nodeName: "node-a3",
          zone: "zone-a",
          targetRef: { kind: "Pod", name: "payment-term", uid: "uid-term" },
        },
      ],
      ports: [
        { name: "rpc", port: 9000, protocol: "TCP", appProtocol: "kubernetes.io/h2c" },
        { name: "web", port: 8080, protocol: "TCP", appProtocol: "http" },
      ],
    };

    const sliceB = {
      metadata: {
        name: "payment-slice-b",
        namespace: "prod",
        resourceVersion: "101",
        labels: { "kubernetes.io/service-name": "payment" },
      },
      addressType: "IPv4",
      endpoints: [
        {
          addresses: ["10.2.0.1"],
          conditions: { ready: true },
          nodeName: "node-b1",
          zone: "zone-b",
          targetRef: { kind: "Pod", name: "payment-b1", uid: "uid-b1" },
        },
      ],
      ports: [
        { name: "rpc", port: 9000, protocol: "TCP", appProtocol: "kubernetes.io/h2c" },
        { name: "web", port: 8080, protocol: "TCP", appProtocol: "http" },
      ],
    };

    const deleteTrigger = createDeferred<void>();

    const mockFetch: typeof globalThis.fetch = async (input, init) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url);
      expect(url.pathname).toBe("/apis/discovery.k8s.io/v1/namespaces/prod/endpointslices");
      expect(url.searchParams.get("labelSelector")).toBe("kubernetes.io/service-name=payment");

      if (url.searchParams.get("watch") !== "true") {
        return new Response(
          JSON.stringify({ metadata: { resourceVersion: "101" }, items: [sliceA, sliceB] }),
          { status: 200 },
        );
      }

      return makeStreamingResponse(async (enqueue, signal) => {
        await Promise.race([
          deleteTrigger.promise,
          new Promise<void>((resolve) => {
            if (signal?.aborted) {
              resolve();
              return;
            }
            signal?.addEventListener("abort", () => resolve(), { once: true });
          }),
        ]);
        if (signal?.aborted) {
          return;
        }
        enqueue(
          ndjsonLine({
            type: "DELETED",
            object: {
              metadata: {
                name: "payment-slice-b",
                namespace: "prod",
                resourceVersion: "102",
              },
            },
          }),
        );
        await new Promise<void>((resolve) => {
          if (signal?.aborted) {
            resolve();
            return;
          }
          signal?.addEventListener("abort", () => resolve(), { once: true });
        });
      }, init?.signal ?? undefined);
    };

    await using disc = new KubeDiscovery({
      apiServer: "https://kube-api.test",
      namespace: "prod",
      token: "static-tok",
      resource: "endpointslices",
      resyncBackoffMs: 25,
      fetch: mockFetch,
    });

    // 1. getService aggregates both slices and drops ready=false & terminating=true
    const direct = await disc.getService("payment");
    expect(direct.map((ins) => ins.id)).toEqual(["uid-a1", "uid-b1"]);
    expect(direct[0].endpoints).toEqual(["grpc://10.1.0.1:9000", "http://10.1.0.1:8080"]);
    expect(direct[0].metadata.zone).toBe("zone-a");
    expect(direct[1].metadata.zone).toBe("zone-b");

    // 2. Verify selector.filter.metadata("zone", "zone-a") routes strictly to zone-a
    const sel = selector.wrr.newBuilder().build();
    const resolver = new selector.Resolver(disc, "payment.prod", "grpc", sel, { insecure: true });
    await resolver.start({ block: true, timeoutMs: 2000 });
    try {
      const pickedAddrs = new Set<string>();
      for (let i = 0; i < 10; i++) {
        const [node, done] = sel.select({
          nodeFilters: [selector.filter.metadata("zone", "zone-a")],
        });
        pickedAddrs.add(node.address);
        done({});
      }
      expect([...pickedAddrs]).toEqual(["10.1.0.1:9000"]);
    } finally {
      await resolver.close();
    }

    // 3. Watch DELETED of slice-b preserves slice-a
    const watcher = await disc.watch("payment");
    const initial = await watcher.next();
    expect(initial.map((ins) => ins.id)).toEqual(["uid-a1", "uid-b1"]);

    deleteTrigger.resolve();
    const afterDelete = await watcher.next();
    expect(afterDelete.map((ins) => ins.id)).toEqual(["uid-a1"]);
    expect(afterDelete[0].metadata.zone).toBe("zone-a");
    await watcher.stop();

    // 4. Unnamed ports emit defaultSchemes ("grpc", "http")
    const unnamedEp = endpointsToInstances({
      metadata: { name: "generic-svc", namespace: "default" },
      subsets: [
        {
          addresses: [{ ip: "10.0.0.5", targetRef: { uid: "u1", name: "p1" } }],
          ports: [{ port: 7000, protocol: "TCP" }],
        },
      ],
    });
    expect(unnamedEp).toHaveLength(1);
    expect(unnamedEp[0].endpoints).toEqual(["grpc://10.0.0.5:7000", "http://10.0.0.5:7000"]);

    const unnamedSlice = endpointSlicesToInstances([
      {
        metadata: {
          name: "generic-svc-1",
          namespace: "default",
          labels: { "kubernetes.io/service-name": "generic-svc" },
        },
        endpoints: [{ addresses: ["10.0.0.5"], conditions: { ready: true } }],
        ports: [{ port: 7000 }],
      },
    ]);
    expect(unnamedSlice).toHaveLength(1);
    expect(unnamedSlice[0].endpoints).toEqual(["grpc://10.0.0.5:7000", "http://10.0.0.5:7000"]);
  });

  it("load-balances real gRPC and HTTP clients via kubernetes:// over real TCP K8s API server", async () => {
    const makeSvc = (podLabel: string) => ({
      async getItem(req: GetItemRequest) {
        return { item: { id: req.id, name: podLabel } };
      },
    });

    const grpcSrv1 = new kgrpc.Server({ address: "127.0.0.1:0" });
    const grpcSrv2 = new kgrpc.Server({ address: "127.0.0.1:0" });
    grpcSrv1.registerService(TestService, makeSvc("pod-1"));
    grpcSrv2.registerService(TestService, makeSvc("pod-2"));

    const httpSrv1 = new http.Server({ address: "127.0.0.1:0" });
    const httpSrv2 = new http.Server({ address: "127.0.0.1:0" });
    registerTestServiceHTTPServer(httpSrv1, makeSvc("pod-1"));
    registerTestServiceHTTPServer(httpSrv2, makeSvc("pod-2"));

    const grpcPort1 = Number(new URL(await grpcSrv1.endpoint()).port);
    const grpcPort2 = Number(new URL(await grpcSrv2.endpoint()).port);
    const httpPort1 = Number(new URL(await httpSrv1.endpoint()).port);
    const httpPort2 = Number(new URL(await httpSrv2.endpoint()).port);

    const srvPromises = [grpcSrv1.start(), grpcSrv2.start(), httpSrv1.start(), httpSrv2.start()];
    await Promise.all([
      grpcSrv1.waitStarted(),
      grpcSrv2.waitStarted(),
      httpSrv1.waitStarted(),
      httpSrv2.waitStarted(),
    ]);

    // Real TCP node:http mock Kubernetes API server exercising KubeDiscovery's default node:http transport
    const activeWatchResponses = new Set<nodeHttp.ServerResponse>();
    const kubeApiServer = nodeHttp.createServer((req, res) => {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      if (url.pathname !== "/api/v1/namespaces/prod/endpoints") {
        res.writeHead(404, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ code: 404 }));
        return;
      }

      const epObj = {
        kind: "Endpoints",
        metadata: { name: "testservice", namespace: "prod", resourceVersion: "50" },
        subsets: [
          {
            addresses: [
              { ip: "127.0.0.1", targetRef: { kind: "Pod", name: "ts-pod-1", uid: "uid-1" } },
            ],
            ports: [
              { name: "grpc", port: grpcPort1, protocol: "TCP" },
              { name: "http", port: httpPort1, protocol: "TCP" },
            ],
          },
          {
            addresses: [
              { ip: "127.0.0.1", targetRef: { kind: "Pod", name: "ts-pod-2", uid: "uid-2" } },
            ],
            ports: [
              { name: "grpc", port: grpcPort2, protocol: "TCP" },
              { name: "http", port: httpPort2, protocol: "TCP" },
            ],
          },
        ],
      };

      if (url.searchParams.get("watch") !== "true") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ metadata: { resourceVersion: "50" }, items: [epObj] }));
        return;
      }

      res.writeHead(200, { "Content-Type": "application/json", "Transfer-Encoding": "chunked" });
      res.flushHeaders();
      activeWatchResponses.add(res);
      res.on("close", () => activeWatchResponses.delete(res));
    });

    await new Promise<void>((resolve) => kubeApiServer.listen(0, "127.0.0.1", resolve));
    const kubePort = (kubeApiServer.address() as AddressInfo).port;

    try {
      await using kubeDisc = new KubeDiscovery({
        apiServer: `http://127.0.0.1:${kubePort}`,
        token: "test-token",
        resource: "endpoints",
      });

      // 1. gRPC client using two-slash `kubernetes://` URI (with named port :grpc)
      await using ch = await kgrpc.newChannel("kubernetes://testservice.prod:grpc", {
        discovery: kubeDisc,
        selectorBuilder: selector.wrr.newBuilder(),
        block: true,
        timeoutMs: 3000,
      });
      const grpcStub = kgrpc.createClient(TestService, ch);
      const grpcHits: Record<string, number> = { "pod-1": 0, "pod-2": 0 };
      for (let i = 0; i < 6; i++) {
        const rep = await grpcStub.getItem({ id: String(i) });
        grpcHits[rep.item?.name ?? ""] = (grpcHits[rep.item?.name ?? ""] ?? 0) + 1;
      }
      expect(grpcHits).toEqual({ "pod-1": 3, "pod-2": 3 });

      // 2. HTTP client sharing the exact same KubeDiscovery via two-slash `kubernetes://`
      await using httpClient = await http.newClient("kubernetes://testservice.prod:http", {
        discovery: kubeDisc,
        selectorBuilder: selector.wrr.newBuilder(),
        block: true,
        timeoutMs: 3000,
      });
      const httpStub = new TestServiceHTTPClient(httpClient);
      const httpHits: Record<string, number> = { "pod-1": 0, "pod-2": 0 };
      for (let i = 0; i < 6; i++) {
        const rep = await httpStub.getItem({ id: String(i) });
        httpHits[rep.item?.name ?? ""] = (httpHits[rep.item?.name ?? ""] ?? 0) + 1;
      }
      expect(httpHits).toEqual({ "pod-1": 3, "pod-2": 3 });
    } finally {
      for (const res of activeWatchResponses) {
        res.end();
      }
      kubeApiServer.closeAllConnections?.();
      await new Promise<void>((resolve) => kubeApiServer.close(() => resolve()));
      await Promise.all([grpcSrv1.stop(), grpcSrv2.stop(), httpSrv1.stop(), httpSrv2.stop()]);
      await Promise.all(srvPromises);
    }
  });
});
