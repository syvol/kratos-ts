import { create, fromBinary, toBinary, type DescMessage, type MessageShape } from "@bufbuild/protobuf";
import * as grpc from "@grpc/grpc-js";
import { describe, expect, it } from "vitest";
import * as errors from "kratos-ts/errors";
import * as metadata from "kratos-ts/metadata";
import * as middleware from "kratos-ts/middleware";
import * as registry from "kratos-ts/registry";
import * as selector from "kratos-ts/selector";
import * as kgrpc from "kratos-ts/transport/grpc";
import { errorUserNotFound, isUserNotFound } from "./gen/testservice/v1/error_reason_errors_pb.js";
import {
  ChatMessageSchema,
  CollectMetricsReplySchema,
  CollectMetricsRequestSchema,
  EventReplySchema,
  GetItemReplySchema,
  GetItemRequestSchema,
  StreamEventsRequestSchema,
  TestService,
  type ChatMessage,
  type CollectMetricsReply,
  type CollectMetricsRequest,
  type EventReply,
  type GetItemReply,
  type GetItemRequest,
  type StreamEventsRequest,
} from "./gen/testservice/v1/testservice_pb.js";

function ser<D extends DescMessage>(schema: D) {
  return (val: MessageShape<D>): Buffer => Buffer.from(toBinary(schema, val));
}

function deser<D extends DescMessage>(schema: D) {
  return (buf: Buffer) => fromBinary(schema, new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength));
}

function buildTestGrpcServiceDefinition(): grpc.ServiceDefinition {
  const pkg = `/${TestService.typeName}`;
  return {
    getItem: {
      path: `${pkg}/GetItem`,
      requestStream: false,
      responseStream: false,
      requestSerialize: ser(GetItemRequestSchema),
      requestDeserialize: deser(GetItemRequestSchema),
      responseSerialize: ser(GetItemReplySchema),
      responseDeserialize: deser(GetItemReplySchema),
    },
    streamEvents: {
      path: `${pkg}/StreamEvents`,
      requestStream: false,
      responseStream: true,
      requestSerialize: ser(StreamEventsRequestSchema),
      requestDeserialize: deser(StreamEventsRequestSchema),
      responseSerialize: ser(EventReplySchema),
      responseDeserialize: deser(EventReplySchema),
    },
    collectMetrics: {
      path: `${pkg}/CollectMetrics`,
      requestStream: true,
      responseStream: false,
      requestSerialize: ser(CollectMetricsRequestSchema),
      requestDeserialize: deser(CollectMetricsRequestSchema),
      responseSerialize: ser(CollectMetricsReplySchema),
      responseDeserialize: deser(CollectMetricsReplySchema),
    },
    chat: {
      path: `${pkg}/Chat`,
      requestStream: true,
      responseStream: true,
      requestSerialize: ser(ChatMessageSchema),
      requestDeserialize: deser(ChatMessageSchema),
      responseSerialize: ser(ChatMessageSchema),
      responseDeserialize: deser(ChatMessageSchema),
    },
  };
}

async function startRealGrpcServer(nodeLabel: string): Promise<{ server: grpc.Server; port: number }> {
  const server = new grpc.Server();
  const def = buildTestGrpcServiceDefinition();

  const impl: grpc.UntypedServiceImplementation = {
    getItem(
      call: grpc.ServerUnaryCall<GetItemRequest, GetItemReply>,
      callback: grpc.sendUnaryData<GetItemReply>,
    ) {
      const req = call.request;
      if (req.id === "404") {
        const kerr = errorUserNotFound("item %s missing", req.id).withMetadata({ node: nodeLabel });
        const trailing = new grpc.Metadata();
        trailing.add("grpc-status-details-bin", Buffer.from(kerr.toGrpcStatusBytes()));
        callback({
          code: errors.toGrpcCode(kerr.code),
          details: kerr.message,
          metadata: trailing,
        });
        return;
      }

      const rawUserVals = call.metadata.get("x-md-global-user");
      const rawUser = rawUserVals.length > 0 ? String(rawUserVals[0]) : "";
      const user = middleware.metadata.decodeValue(rawUser);

      const initialMd = new grpc.Metadata();
      initialMd.set("x-server-node", nodeLabel);
      call.sendMetadata(initialMd);

      callback(
        null,
        create(GetItemReplySchema, {
          item: { id: req.id, name: `${nodeLabel}:${user}` },
        }),
      );
    },

    streamEvents(call: grpc.ServerWritableStream<StreamEventsRequest, EventReply>) {
      const req = call.request;
      for (let i = 1; i <= req.count; i++) {
        call.write(
          create(EventReplySchema, {
            seq: i,
            payload: `${nodeLabel}:${req.topic}:${i}`,
          }),
        );
      }
      call.end();
    },

    collectMetrics(
      call: grpc.ServerReadableStream<CollectMetricsRequest, CollectMetricsReply>,
      callback: grpc.sendUnaryData<CollectMetricsReply>,
    ) {
      let count = 0;
      let total = 0;
      let source = "";
      call.on("data", (req: CollectMetricsRequest) => {
        count += 1;
        total += req.point?.value ?? 0;
        source = req.source;
      });
      call.on("end", () => {
        callback(
          null,
          create(CollectMetricsReplySchema, {
            received: count,
            total,
            source,
          }),
        );
      });
    },

    chat(call: grpc.ServerDuplexStream<ChatMessage, ChatMessage>) {
      call.on("data", (req: ChatMessage) => {
        call.write(
          create(ChatMessageSchema, {
            room: req.room,
            text: `${nodeLabel}:${req.text}`,
          }),
        );
      });
      call.on("end", () => {
        call.end();
      });
    },
  };

  server.addService(def, impl);
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync("127.0.0.1:0", grpc.ServerCredentials.createInsecure(), (err, boundPort) => {
      if (err) {
        reject(err);
      } else {
        resolve(boundPort);
      }
    });
  });

  return { server, port };
}

function stopGrpcServer(server: grpc.Server): Promise<void> {
  return new Promise<void>((resolve) => {
    server.tryShutdown(() => resolve());
  });
}

describe("gRPC client", () => {
  it("supports all 4 streaming modes, Chinese metadata, ErrorInfo decoding, Discovery WRR, NodeFilter, and direct endpoints", async () => {
    const s1 = await startRealGrpcServer("node1");
    const s2 = await startRealGrpcServer("node2");

    const disc = new registry.MemoryDiscovery({
      testservice: [
        new registry.ServiceInstance({
          id: "1",
          name: "testservice",
          version: "v1",
          endpoints: [`grpc://127.0.0.1:${s1.port}`],
        }),
        new registry.ServiceInstance({
          id: "2",
          name: "testservice",
          version: "v2",
          endpoints: [`grpc://127.0.0.1:${s2.port}`],
        }),
      ],
    });

    try {
      await using channel = await kgrpc.newClient("discovery:///testservice", {
        discovery: disc,
        block: true,
        middlewares: [middleware.metadata.client()],
        streamMiddlewares: [middleware.metadata.client()],
      });
      const stub = kgrpc.createClient(TestService, channel);

      // 1. Unary + Chinese metadata + WRR across 2 real gRPC servers
      const seenNodes = new Set<string>();
      await metadata.appendToClientContext("x-md-global-user", "李雷", async () => {
        for (let i = 0; i < 4; i++) {
          const call = stub.getItem({ id: "10" });
          const rep = await call;
          const initMd = await call.initialMetadata();
          const [nodeName, userName] = (rep.item?.name ?? "").split(":", 2);
          seenNodes.add(nodeName);
          expect(userName).toBe("李雷");
          expect(initMd.get("x-server-node")).toBe(nodeName);
        }
      });
      expect(seenNodes).toEqual(new Set(["node1", "node2"]));

      // 2. Structured google.rpc.ErrorInfo -> KratosError -> generated isUserNotFound()
      let caught: unknown;
      try {
        await stub.GetItem({ id: "404" });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(errors.KratosError);
      expect(isUserNotFound(caught)).toBe(true);
      expect((caught as errors.KratosError).code).toBe(404);
      expect(["node1", "node2"]).toContain((caught as errors.KratosError).metadata["node"]);

      // 3. Server-streaming
      const events: EventReply[] = [];
      for await (const ev of stub.streamEvents({ topic: "ai", count: 3 })) {
        events.push(ev);
      }
      expect(events.map((e) => e.seq)).toEqual([1, 2, 3]);
      expect(events.every((e) => e.payload.includes(":ai:"))).toBe(true);

      // 4a. Client-streaming via AsyncIterable
      async function* reqGen() {
        yield { source: "s1", point: { name: "a", value: 1.5 } };
        yield { source: "s1", point: { name: "b", value: 2.5 } };
      }
      const metricsRep = await stub.collectMetrics(reqGen());
      expect(metricsRep.received).toBe(2);
      expect(metricsRep.total).toBe(4.0);
      expect(metricsRep.source).toBe("s1");

      // 4b. Client-streaming via imperative write() / doneWriting()
      const impClientCall = stub.collectMetrics();
      await impClientCall.write({ source: "s2", point: { name: "c", value: 10 } });
      await impClientCall.write({ source: "s2", point: { name: "d", value: 5 } });
      await impClientCall.doneWriting();
      const impRep = await impClientCall;
      expect(impRep.received).toBe(2);
      expect(impRep.total).toBe(15);
      expect(impRep.source).toBe("s2");

      // 5. Bidirectional-streaming via write() / read() / doneWriting()
      await using bidi = stub.chat();
      await bidi.write({ room: "r1", text: "ping" });
      const r1 = await bidi.read();
      expect(r1?.room).toBe("r1");
      expect(r1?.text.endsWith(":ping")).toBe(true);
      await bidi.doneWriting();
      expect(await bidi.read()).toBeUndefined();

      // 6. Version NodeFilter pins all calls to v2 (node2)
      await using v2Ch = await kgrpc.newChannel("discovery:///testservice", {
        discovery: disc,
        block: true,
        nodeFilters: [selector.filter.version("v2")],
      });
      const v2Stub = kgrpc.createClient(TestService, v2Ch);
      for (let i = 0; i < 3; i++) {
        const rep = await v2Stub.getItem({ id: "1" });
        expect(rep.item?.name.startsWith("node2:")).toBe(true);
      }

      // 7. Direct endpoint connection without discovery
      await using directCh = await kgrpc.newChannel(`127.0.0.1:${s1.port}`);
      const directStub = kgrpc.createClient(TestService, directCh);
      const directRep = await directStub.getItem({ id: "99" });
      expect(directRep.item?.name.startsWith("node1:")).toBe(true);
    } finally {
      await stopGrpcServer(s1.server);
      await stopGrpcServer(s2.server);
    }
  });
});
