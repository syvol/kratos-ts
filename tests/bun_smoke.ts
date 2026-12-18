/**
 * Bun runtime smoke test verifying dual-protocol kratos.App + kratos http.Server + kratos grpc.Server
 * + HTTP Client (Unary, SSE, WebSocket) + gRPC ClientChannel + AsyncLocalStorage AppInfo & Metadata under Bun.
 */
import assert from "node:assert/strict";
import { App, fromAppContext, metadata, middleware, registry } from "../src/index.js";
import * as errors from "../src/errors/index.js";
import * as kgrpc from "../src/transport/grpc/index.js";
import * as http from "../src/transport/http/index.js";
import {
  TestServiceHTTPClient,
  registerTestServiceHTTPServer,
} from "./gen/testservice/v1/testservice_http_pb.js";
import {
  TestService,
  type ChatMessage,
  type GetItemRequest,
  type StreamEventsRequest,
} from "./gen/testservice/v1/testservice_pb.js";

async function main(): Promise<void> {
  // Single unified service mounted on BOTH kratos http.Server AND kratos grpc.Server
  class UnifiedBunService {
    async getItem(req: GetItemRequest) {
      const appInfo = fromAppContext();
      const user = metadata.fromServerContext()?.get("x-md-global-user") ?? "";
      return {
        item: { id: req.id, name: `${appInfo?.name ?? ""}:${user}` },
      };
    }

    async *streamEvents(req: StreamEventsRequest) {
      for (let i = 1; i <= req.count; i++) {
        yield { seq: i, payload: `bun-sse:${req.topic}:${i}` };
      }
    }

    async chat(stream: AsyncIterable<ChatMessage> & { send(msg: { room: string; text: string }): Promise<void> }) {
      for await (const msg of stream) {
        await stream.send({ room: msg.room, text: `bun-ws:${msg.text}` });
      }
    }
  }

  const svcImpl = new UnifiedBunService();

  const httpSrv = new http.Server({
    address: "127.0.0.1:0",
    middlewares: [middleware.recovery.server(), middleware.metadata.server()],
  });
  registerTestServiceHTTPServer(httpSrv, svcImpl);

  const grpcSrv = new kgrpc.Server({
    address: "127.0.0.1:0",
    middlewares: [middleware.recovery.server(), middleware.metadata.server()],
    streamMiddlewares: [middleware.metadata.server()],
  });
  grpcSrv.registerService(TestService, svcImpl);

  const disc = new registry.MemoryDiscovery();
  const app = new App({
    id: "bun-1",
    name: "bun-app",
    version: "v1.0.0",
    servers: [httpSrv, grpcSrv],
    registrar: disc,
    signals: [],
  });

  const runPromise = app.run();
  await app.waitStarted();

  try {
    // 1. HTTP Client (Unary + SSE + WebSocket) via discovery:///bun-app
    const httpClient = await http.newClient("discovery:///bun-app", {
      discovery: disc,
      block: true,
      middlewares: [middleware.metadata.client()],
    });
    try {
      const svc = new TestServiceHTTPClient(httpClient);
      await metadata.appendToClientContext("x-md-global-user", "张三", async () => {
        const item = await svc.getItem({ id: "bun-1" });
        assert.equal(item.item?.name, "bun-app:张三");
      });

      const sse = await svc.streamEvents({ topic: "bun", count: 1 });
      const ev = await sse.recv();
      assert.equal(ev?.payload, "bun-sse:bun:1");
      assert.equal(await sse.recv(), undefined);

      const ws = svc.chat();
      await ws.send({ room: "bun", text: "hello" });
      const reply = await ws.recv();
      assert.equal(reply?.text, "bun-ws:hello");
      await ws.closeSend();
      assert.equal(await ws.recv(), undefined);
    } finally {
      await httpClient.close();
    }

    // 2. gRPC Client + Health check via discovery:///bun-app
    const ch = await kgrpc.newChannel("discovery:///bun-app", {
      discovery: disc,
      block: true,
      middlewares: [middleware.metadata.client()],
    });
    try {
      const stub = kgrpc.createClient(TestService, ch);
      await metadata.appendToClientContext("x-md-global-user", "李雷", async () => {
        const rep = await stub.getItem({ id: "g1" });
        assert.equal(rep.item?.name, "bun-app:李雷");
      });

      const health = kgrpc.createClient(kgrpc.Health, ch);
      const hRep = await health.check({ service: "" });
      assert.equal(hRep.status, kgrpc.ServingStatus.SERVING);
    } finally {
      await ch.close();
    }

    assert.equal(errors.isNotFound(errors.notFound("NF", "missing")), true);
  } finally {
    await app.stop();
    await runPromise;
  }

  assert.equal((await disc.getService("bun-app")).length, 0);
  console.log("BUN_SMOKE_OK");
}

await main();
process.exit(0);
