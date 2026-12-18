# kratos-ts

TypeScript microservice framework (Client + Server + `App` + `protoc` plugins) 100% wire-compatible with [go-kratos v3](https://github.com/go-kratos/kratos) and [kratos-py](../kratos-py), built on `@bufbuild/protobuf` v2 for **Node.js (>=20)** and **Bun**.

## Core Features

- **Async Context Propagation (`kratos-ts/context`, `kratos-ts/metadata`)**: Powered by `node:async_hooks` `AsyncLocalStorage`, automatically propagating `Transport`, `Metadata`, `Peer`, and `AppInfo` with Go `net/url.PathEscape` parity (UTF-8 / Chinese / `%` safe).
- **HTTP Client & Server (`kratos-ts/transport/http`)**:
  - Client supports Unary (`invoke`), Raw (`do`), **SSE** (`SSEClientStream`), and **WebSocket** (`WebSocketClientStream` & `LazyWebSocketClientStream`).
  - Server runs natively on `node:http` / `node:https` + `ws` AND exposes a zero-port Web Fetch handler (`server.fetch`) for instant in-memory testing (`http.newClient("http://testserver", { fetch: srv.fetch })`).
  - Full `google.api.http` path template routing (`{id}`, `{user.id}`, `{name=publishers/*/books/*}`, `additional_bindings`), `body` / `response_body` / `google.api.HttpBody`, SSE (`stream.send` & `async *` generator styles), and WebSocket (`\x1eend` / `\x1eerror:` control frames).
- **gRPC Client & Server (`kratos-ts/transport/grpc`)**:
  - `ClientChannel` backed by `@grpc/grpc-js` with `Discovery` + `Selector` `SubChannelPool` and zero-codegen `grpc.createClient(Service, channel)`.
  - `Server` backed by `@grpc/grpc-js` with typed `server.registerService(Service, impl)` (the **same service class** can be registered on both `http.Server` and `grpc.Server`!), automatic `KratosError` <-> `google.rpc.Status` (`ErrorInfo`), built-in `grpc.health.v1.Health` (`Check` / `Watch`), and built-in `grpc.reflection.v1` + `v1alpha`.
- **`App` Lifecycle (`kratos-ts`)**: Coordinates multi-protocol Servers, graceful OS signal handling (`SIGINT` / `SIGTERM`), `Registrar` register/deregister, `fromAppContext()`, and `beforeStart` / `afterStart` / `beforeStop` / `afterStop` hooks.
- **Governance & Observability**:
  - `errors`: HTTP <-> gRPC status mapping, immutable `KratosError`, `errors.Status` & `google.rpc.Status` round-trip.
  - `selector` & `registry`: `WRR` (default), `P2C` + `EWMA`, `Random`, 32-bit FNV-1a `Subset(25)`, `NodeFilter` (`version`, `metadata`), `Resolver`, `MemoryDiscovery`, plus zero-dependency Kubernetes `Endpoints` / `EndpointSlices` discovery (`kratos-ts/contrib/registry/kubernetes`).
  - `middleware` & `contrib/otel`: `chain`, `Matcher`, `selector`, `metadata`, `recovery`, `logging` (`Redacter`), `circuitbreaker` (`SREBreaker`), `ratelimit` (`BBRLimiter` / `TokenBucketLimiter`), and OpenTelemetry W3C TraceContext.
- **Bundled `protoc` Plugins**:
  - `protoc-gen-ts-kratos-http` (generates operation constants, `<Svc>HTTPServer` + `register<Svc>HTTPServer`, and `<Svc>HTTPClient`)
  - `protoc-gen-ts-kratos-errors` (generates `is<Reason>` / `error<Reason>` helpers)

## Installation

```bash
pnpm add kratos-ts @bufbuild/protobuf
# Optional peers for gRPC & OpenTelemetry tracing
pnpm add @grpc/grpc-js @opentelemetry/api
# Codegen dev dependency
pnpm add -D @bufbuild/protoc-gen-es
```

## Code Generation (`protoc` / `buf`)

```bash
protoc \
  -I ./api \
  -I ./third_party \
  --plugin=protoc-gen-es=./node_modules/.bin/protoc-gen-es \
  --plugin=protoc-gen-ts-kratos-http=./node_modules/.bin/protoc-gen-ts-kratos-http \
  --plugin=protoc-gen-ts-kratos-errors=./node_modules/.bin/protoc-gen-ts-kratos-errors \
  --es_out=./src/gen --es_opt=target=ts,import_extension=.js \
  --ts-kratos-http_out=./src/gen --ts-kratos-http_opt=target=ts,import_extension=.js \
  --ts-kratos-errors_out=./src/gen --ts-kratos-errors_opt=target=ts,import_extension=.js \
  api/helloworld/v1/greeter.proto \
  api/helloworld/v1/error_reason.proto
```

## Quick Start

### 1. Dual-Protocol Server (HTTP + gRPC + `App`)

```ts
import { App, fromAppContext, metadata, middleware } from "kratos-ts";
import * as grpc from "kratos-ts/transport/grpc";
import * as http from "kratos-ts/transport/http";
import { TestService, type GetItemRequest } from "./gen/testservice/v1/testservice_pb.js";
import { registerTestServiceHTTPServer } from "./gen/testservice/v1/testservice_http_pb.js";
import { errorUserNotFound } from "./gen/testservice/v1/error_reason_errors_pb.js";

class UnifiedTestService {
  async getItem(req: GetItemRequest) {
    if (req.id === "404") {
      throw errorUserNotFound("item %s missing", req.id);
    }
    const app = fromAppContext();
    const user = metadata.fromServerContext()?.get("x-md-global-user") ?? "";
    return {
      item: { id: req.id, name: `${app?.name ?? ""}:${user}` },
    };
  }

  async *streamEvents(req: { topic: string; count: number }) {
    for (let i = 1; i <= req.count; i++) {
      yield { seq: i, payload: `${req.topic}:${i}` };
    }
  }
}

const svc = new UnifiedTestService();

const httpSrv = new http.Server({
  address: "0.0.0.0:8000",
  middlewares: [
    middleware.recovery.server(),
    middleware.logging.server(),
    middleware.metadata.server(),
    middleware.ratelimit.server(),
  ],
});
registerTestServiceHTTPServer(httpSrv, svc);

const grpcSrv = new grpc.Server({
  address: "0.0.0.0:9000",
  middlewares: [
    middleware.recovery.server(),
    middleware.logging.server(),
    middleware.metadata.server(),
  ],
  streamMiddlewares: [middleware.recovery.server(), middleware.metadata.server()],
});
grpcSrv.registerService(TestService, svc);

const app = new App({
  name: "helloworld",
  version: "v1.0.0",
  servers: [httpSrv, grpcSrv],
});
await app.run();
```

### 2. HTTP & gRPC Clients

```ts
import { metadata, middleware } from "kratos-ts";
import * as grpc from "kratos-ts/transport/grpc";
import * as http from "kratos-ts/transport/http";
import { TestService } from "./gen/testservice/v1/testservice_pb.js";
import { TestServiceHTTPClient } from "./gen/testservice/v1/testservice_http_pb.js";

await using httpClient = await http.newClient("http://127.0.0.1:8000", {
  middlewares: [middleware.metadata.client(), middleware.circuitbreaker.client()],
});
const httpStub = new TestServiceHTTPClient(httpClient);

await using grpcChannel = await grpc.newClient("127.0.0.1:9000", {
  middlewares: [middleware.metadata.client()],
});
const grpcStub = grpc.createClient(TestService, grpcChannel);

await metadata.appendToClientContext("x-md-global-user", "张三", async () => {
  console.log("HTTP:", (await httpStub.getItem({ id: "1" })).item?.name);
  console.log("gRPC:", (await grpcStub.getItem({ id: "1" })).item?.name);
});
```

### 3. Kubernetes Native Discovery (`kubernetes://` — `kuberesolver` Equivalent)

`kratos-ts/contrib/registry/kubernetes` watches Kubernetes `v1/Endpoints` or `discovery.k8s.io/v1/EndpointSlices` directly over built-in `node:http` / `node:https` with **zero third-party dependencies** (automatically reading in-cluster ServiceAccount Token with rotation support, CA cert, and Namespace). Use `kubernetes://<service>[.<namespace>][:<port>]` (or `kubernetes://<namespace>/<service>[:<port>]`) across both HTTP and gRPC clients:

```ts
import { selector } from "kratos-ts";
import { KubeDiscovery } from "kratos-ts/contrib/registry/kubernetes";
import * as grpc from "kratos-ts/transport/grpc";
import * as http from "kratos-ts/transport/http";
import { TestService } from "./gen/testservice/v1/testservice_pb.js";

// Inside a Pod, omitting `discovery` automatically creates an in-cluster KubeDiscovery():
// await using ch = await grpc.newChannel("kubernetes://order-service.prod:grpc", { block: true });

// Or share a customized KubeDiscovery (e.g. EndpointSlices + zone routing) across HTTP & gRPC:
await using kube = new KubeDiscovery({ resource: "endpointslices" });

// gRPC client with SubChannelPool + P2C(EWMA) + same-zone routing
await using ch = await grpc.newChannel("kubernetes://order-service.prod:grpc", {
  discovery: kube,
  selectorBuilder: selector.p2c.newBuilder(),
  nodeFilters: process.env.POD_ZONE
    ? [selector.filter.metadata("zone", process.env.POD_ZONE)]
    : [],
  block: true,
});
const grpcStub = grpc.createClient(TestService, ch);

// HTTP client sharing the exact same KubeDiscovery
await using cli = await http.newClient("kubernetes://order-service.prod:http", {
  discovery: kube,
  block: true,
});
```

## Development & Testing

```bash
pnpm install
pnpm run build
pnpm run gen:test-proto
pnpm run typecheck
pnpm test
bun tests/bun_smoke.ts
```
