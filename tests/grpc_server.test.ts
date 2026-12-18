import { fromBinary } from "@bufbuild/protobuf";
import { FileDescriptorProtoSchema } from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";
import * as errors from "kratos-ts/errors";
import * as metadata from "kratos-ts/metadata";
import * as middleware from "kratos-ts/middleware";
import * as transport from "kratos-ts/transport";
import * as kgrpc from "kratos-ts/transport/grpc";
import {
  errorInvalidToken,
  errorUserNotFound,
  isInvalidToken,
  isUserNotFound,
} from "./gen/testservice/v1/error_reason_errors_pb.js";
import { TestService } from "./gen/testservice/v1/testservice_pb.js";

describe("gRPC server", () => {
  it("supports Unary, all streaming modes, KratosError ErrorInfo, Chinese metadata, Health, and Reflection", async () => {
    const srv = new kgrpc.Server({
      address: "127.0.0.1:0",
      timeoutMs: 2000,
      middlewares: [middleware.recovery.server(), middleware.metadata.server()],
      streamMiddlewares: [middleware.recovery.server(), middleware.metadata.server()],
    });

    srv.registerService(TestService, {
      async getItem(req) {
        if (req.id === "404") {
          throw errorUserNotFound("item %s missing", req.id).withMetadata({
            via: "kratos-grpc-server",
          });
        }
        const md = metadata.fromServerContext();
        const user = md?.get("x-md-global-user") ?? "";
        const tr = transport.fromServerContext();
        if (tr) {
          tr.replyHeader.set("x-grpc-op", tr.operation);
        }
        return { item: { id: req.id, name: `grpc:${user}` } };
      },

      async *streamEvents(req) {
        const md = metadata.fromServerContext();
        const user = md?.get("x-md-global-user") ?? "";
        if (req.topic === "err") {
          throw errorInvalidToken("bad stream token");
        }
        for (let i = 1; i <= req.count; i++) {
          yield { seq: i, payload: `${user}:${req.topic}:${i}` };
        }
      },

      async collectMetrics(stream) {
        let count = 0;
        let total = 0;
        let source = "";
        for await (const req of stream) {
          count += 1;
          total += req.point?.value ?? 0;
          source = req.source;
        }
        return { received: count, total, source };
      },

      async *chat(stream) {
        for await (const req of stream) {
          if (req.text === "err") {
            throw errorInvalidToken("bad chat");
          }
          yield { room: req.room, text: `echo:${req.text}` };
        }
      },
    });

    const ep = await srv.endpoint();
    expect(ep.startsWith("grpc://127.0.0.1:")).toBe(true);

    const servePromise = srv.start();
    await srv.waitStarted();

    try {
      await using ch = await kgrpc.newChannel(ep, {
        middlewares: [middleware.metadata.client()],
        streamMiddlewares: [middleware.metadata.client()],
      });
      const stub = kgrpc.createClient(TestService, ch);

      // 1. Unary + Chinese metadata + replyHeader
      const unaryCall = metadata.appendToClientContext("x-md-global-user", "赵六", () =>
        stub.getItem({ id: "5" }),
      );
      const rep = await unaryCall;
      const initMd = await unaryCall.initialMetadata();
      expect(rep.item?.id).toBe("5");
      expect(rep.item?.name).toBe("grpc:赵六");
      expect(initMd.get("x-grpc-op")).toBe("/testservice.v1.TestService/GetItem");

      // 2. Directly thrown KratosError on server -> decoded cleanly on client
      await expect(stub.getItem({ id: "404" })).rejects.toSatisfy(
        (err: unknown) =>
          isUserNotFound(err) &&
          err instanceof errors.KratosError &&
          err.metadata["via"] === "kratos-grpc-server",
      );

      // 3. Server-streaming with active metadata across yields + error
      const evs: Array<[number, string]> = [];
      await metadata.appendToClientContext("x-md-global-user", "韩梅梅", async () => {
        for await (const ev of stub.streamEvents({ topic: "news", count: 2 })) {
          evs.push([ev.seq, ev.payload]);
        }
      });
      expect(evs).toEqual([
        [1, "韩梅梅:news:1"],
        [2, "韩梅梅:news:2"],
      ]);

      await expect(async () => {
        for await (const _ev of stub.streamEvents({ topic: "err", count: 1 })) {
          // should reject
        }
      }).rejects.toSatisfy((err: unknown) => isInvalidToken(err));

      // 4. Client-streaming
      async function* gen() {
        yield { source: "g1", point: { name: "a", value: 3 } };
        yield { source: "g1", point: { name: "b", value: 4 } };
      }
      const mRep = await stub.collectMetrics(gen());
      expect(mRep.received).toBe(2);
      expect(mRep.total).toBe(7);
      expect(mRep.source).toBe("g1");

      // 5. Bidi-streaming normal & error
      await using chat = stub.chat();
      await chat.write({ room: "r", text: "hi" });
      const msg = await chat.read();
      expect(msg?.text).toBe("echo:hi");
      await chat.doneWriting();
      expect(await chat.read()).toBeUndefined();

      await using errChat = stub.chat();
      await errChat.write({ room: "r", text: "err" });
      await expect(errChat.read()).rejects.toSatisfy((err: unknown) => isInvalidToken(err));

      // 6. Built-in gRPC Health check returns SERVING
      const healthStub = kgrpc.createClient(kgrpc.Health, ch);
      const hRep = await healthStub.check({ service: "" });
      expect(hRep.status).toBe(kgrpc.ServingStatus.SERVING);
      const svcHRep = await healthStub.check({ service: "testservice.v1.TestService" });
      expect(svcHRep.status).toBe(kgrpc.ServingStatus.SERVING);

      // 7. Built-in gRPC Reflection (v1alpha & v1) advertises testservice.v1.TestService & FileDescriptorProto
      const reflAlpha = kgrpc.createClient(kgrpc.ServerReflectionV1Alpha, ch);
      await using reflCall = reflAlpha.serverReflectionInfo();
      await reflCall.write({ messageRequest: { case: "listServices", value: "" } });
      const listResp = await reflCall.read();
      expect(listResp?.messageResponse.case).toBe("listServicesResponse");
      const names =
        listResp?.messageResponse.case === "listServicesResponse"
          ? listResp.messageResponse.value.service.map((s) => s.name)
          : [];
      expect(names).toContain("testservice.v1.TestService");

      await reflCall.write({
        messageRequest: { case: "fileContainingSymbol", value: "testservice.v1.TestService" },
      });
      const fdResp = await reflCall.read();
      expect(fdResp?.messageResponse.case).toBe("fileDescriptorResponse");
      if (fdResp?.messageResponse.case === "fileDescriptorResponse") {
        const bytesList = fdResp.messageResponse.value.fileDescriptorProto;
        expect(bytesList.length).toBeGreaterThanOrEqual(1);
        const parsedFd = fromBinary(FileDescriptorProtoSchema, bytesList[0]);
        expect(parsedFd.package).toBe("testservice.v1");
      }
      await reflCall.doneWriting();

      const reflV1 = kgrpc.createClient(kgrpc.ServerReflectionV1, ch);
      await using reflV1Call = reflV1.serverReflectionInfo();
      await reflV1Call.write({ messageRequest: { case: "listServices", value: "" } });
      const v1ListResp = await reflV1Call.read();
      expect(v1ListResp?.messageResponse.case).toBe("listServicesResponse");
      await reflV1Call.doneWriting();
    } finally {
      await srv.stop();
      await servePromise;
    }
  });
});
