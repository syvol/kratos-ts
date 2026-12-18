import { describe, expect, it } from "vitest";
import { App, fromAppContext, metadata, middleware, registry } from "kratos-ts";
import * as kgrpc from "kratos-ts/transport/grpc";
import * as http from "kratos-ts/transport/http";
import {
  TestServiceHTTPClient,
  registerTestServiceHTTPServer,
} from "./gen/testservice/v1/testservice_http_pb.js";
import { TestService, type GetItemRequest } from "./gen/testservice/v1/testservice_pb.js";

describe("kratos.App lifecycle", () => {
  it("coordinates dual HTTP + gRPC servers sharing one unified service class, Registrar, hooks, and AppInfo context", async () => {
    // A single unified service class serves BOTH HTTP and gRPC!
    class UnifiedService {
      async getItem(req: GetItemRequest) {
        const appInfo = fromAppContext();
        const md = metadata.fromServerContext();
        const user = md?.get("x-md-global-user") ?? "";
        return {
          item: {
            id: req.id,
            name: `${appInfo?.name ?? ""}:${user}`,
          },
        };
      }
    }

    const svcImpl = new UnifiedService();

    const httpSrv = new http.Server({
      address: "127.0.0.1:0",
      middlewares: [middleware.metadata.server()],
    });
    registerTestServiceHTTPServer(httpSrv, svcImpl);

    const grpcSrv = new kgrpc.Server({
      address: "127.0.0.1:0",
      middlewares: [middleware.metadata.server()],
    });
    grpcSrv.registerService(TestService, svcImpl);

    const disc = new registry.MemoryDiscovery();
    const events: string[] = [];

    const app = new App({
      id: "inst-1",
      name: "demo-service",
      version: "v1.2.3",
      metadata: { region: "cn-east" },
      servers: [httpSrv, grpcSrv],
      registrar: disc,
      signals: [],
      beforeStart: [
        () => {
          const info = fromAppContext();
          expect(info?.name).toBe("demo-service");
          events.push("before_start");
        },
      ],
      afterStart: [
        async () => {
          events.push("after_start");
        },
      ],
      beforeStop: [
        async () => {
          events.push("before_stop");
        },
      ],
      afterStop: [
        () => {
          events.push("after_stop");
        },
      ],
    });

    const runPromise = app.run();
    await app.waitStarted();

    try {
      expect(events).toEqual(["before_start", "after_start"]);

      const instances = await disc.getService("demo-service");
      expect(instances).toHaveLength(1);
      expect(instances[0].id).toBe("inst-1");
      expect(instances[0].version).toBe("v1.2.3");
      expect(instances[0].endpoints).toHaveLength(2);
      expect(instances[0].endpoints.some((ep) => ep.startsWith("http://127.0.0.1:"))).toBe(true);
      expect(instances[0].endpoints.some((ep) => ep.startsWith("grpc://127.0.0.1:"))).toBe(true);

      // Call HTTP server via discovery:///demo-service
      await using httpCli = await http.newClient("discovery:///demo-service", {
        discovery: disc,
        block: true,
        middlewares: [middleware.metadata.client()],
      });
      const httpStub = new TestServiceHTTPClient(httpCli);
      const hRep = await metadata.appendToClientContext("x-md-global-user", "小明", () =>
        httpStub.getItem({ id: "h1" }),
      );
      expect(hRep.item?.id).toBe("h1");
      expect(hRep.item?.name).toBe("demo-service:小明");

      // Call gRPC server via discovery:///demo-service
      await using grpcCh = await kgrpc.newChannel("discovery:///demo-service", {
        discovery: disc,
        block: true,
        middlewares: [middleware.metadata.client()],
      });
      const grpcStub = kgrpc.createClient(TestService, grpcCh);
      const gRep = await metadata.appendToClientContext("x-md-global-user", "小红", () =>
        grpcStub.getItem({ id: "g1" }),
      );
      expect(gRep.item?.id).toBe("g1");
      expect(gRep.item?.name).toBe("demo-service:小红");
    } finally {
      await app.stop();
      await runPromise;
    }

    expect(events).toEqual(["before_start", "after_start", "before_stop", "after_stop"]);
    // Deregistered cleanly on stop
    expect(await disc.getService("demo-service")).toEqual([]);
  });
});
