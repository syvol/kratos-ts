import { create } from "@bufbuild/protobuf";
import { context as otelContext, type Span, type TextMapPropagator, type Tracer } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import * as otel from "kratos-ts/contrib/otel";
import * as errors from "kratos-ts/errors";
import * as metadata from "kratos-ts/metadata";
import * as middleware from "kratos-ts/middleware";
import * as transport from "kratos-ts/transport";
import * as http from "kratos-ts/transport/http";
import {
  errorInvalidToken,
  errorUserNotFound,
  isInvalidToken,
  isUserNotFound,
} from "./gen/testservice/v1/error_reason_errors_pb.js";
import {
  TestServiceHTTPClient,
  registerTestServiceHTTPServer,
  type TestServiceHTTPServer,
} from "./gen/testservice/v1/testservice_http_pb.js";
import {
  GetItemReplySchema,
  ItemKind,
  type ChatMessage,
  type CollectMetricsRequest,
  type DownloadBlobRequest,
  type GetItemRequest,
  type StreamEventsRequest,
  type UpdateItemRequest,
  type UploadBlobRequest,
} from "./gen/testservice/v1/testservice_pb.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8");

function makeTestService(options?: { useAsyncGenSSE?: boolean }): TestServiceHTTPServer {
  const base: TestServiceHTTPServer = {
    async getItem(req: GetItemRequest) {
      if (req.id === "404") {
        throw errorUserNotFound("item %s missing", req.id).withMetadata({ id: req.id });
      }
      if (req.id === "crash") {
        throw new Error("unexpected boom");
      }
      const md = metadata.fromServerContext();
      const user = md?.get("x-md-global-user") ?? "";
      const tr = transport.fromServerContext();
      if (tr) {
        tr.replyHeader.set("x-handled-op", tr.operation);
      }
      const tagStr = req.tags.join(",");
      return {
        item: {
          id: req.id,
          name: `${user}|${req.filter?.category ?? ""}|${tagStr}`,
          kind: req.kind,
        },
      };
    },

    async createItem(req) {
      return { item: req.item };
    },

    async updateItemBodyField(req: UpdateItemRequest) {
      const suffix = req.force ? ":forced" : "";
      return {
        item: {
          id: req.id,
          name: `${req.item?.name ?? ""}${suffix}`,
          kind: req.item?.kind ?? ItemKind.UNSPECIFIED,
        },
      };
    },

    async downloadBlob(req: DownloadBlobRequest) {
      return create(http.HttpBodySchema, {
        contentType: "image/png",
        data: encoder.encode(`blob:${req.id}`),
      });
    },

    async uploadBlob(req: UploadBlobRequest) {
      return {
        size: BigInt(req.body?.data.byteLength ?? 0),
        contentType: req.body?.contentType ?? "",
      };
    },

    async collectMetrics(stream: http.WebSocketServerStream<CollectMetricsRequest, unknown>) {
      let count = 0;
      let total = 0;
      let source = "";
      let dry = false;
      for await (const req of stream) {
        count += 1;
        total += req.point?.value ?? 0;
        source = req.source;
        dry = req.dryRun;
      }
      return {
        received: count,
        total,
        source: `${source}:dry=${String(dry)}`,
      };
    },

    async chat(stream) {
      for await (const msg of stream as AsyncIterable<ChatMessage>) {
        if (msg.text === "boom") {
          throw errorInvalidToken("bad chat token");
        }
        await stream.send({ room: msg.room, text: `echo:${msg.text}` });
      }
    },
  };

  if (options?.useAsyncGenSSE) {
    base.streamEvents = async function* (req: StreamEventsRequest) {
      if (req.topic === "fail-before-start") {
        throw errorInvalidToken("denied before sse");
      }
      for (let i = 1; i <= req.count; i++) {
        yield { seq: i, payload: `gen:${req.topic}:${i}` };
      }
      if (req.topic === "fail-mid-stream") {
        throw errorInvalidToken("expired mid sse");
      }
    };
  } else {
    base.streamEvents = async (req: StreamEventsRequest, stream) => {
      if (req.topic === "fail-before-start") {
        throw errorInvalidToken("denied before sse");
      }
      for (let i = 1; i <= req.count; i++) {
        await stream.send({ seq: i, payload: `srv:${req.topic}:${i}` });
      }
      if (req.topic === "fail-mid-stream") {
        throw errorInvalidToken("expired mid sse");
      }
    };
  }

  return base;
}

describe("HTTP server", () => {
  it("supports zero-port server.fetch, unary bindings, additional_bindings, HttpBody, middlewares, OTel, 404/405, and recovery", async () => {
    const traceEvents: string[] = [];
    const TRACE_KEY = Symbol("test-trace-id");
    const fakePropagator: TextMapPropagator = {
      inject(ctx, carrier, setter) {
        const tid =
          (ctx.getValue(TRACE_KEY) as string | undefined) ?? "4bf92f3577b34da6a3ce929d0e0e4736";
        setter.set(carrier, "traceparent", `00-${tid}-00f067aa0ba902b7-01`);
      },
      extract(ctx, carrier, getter) {
        const vals = getter.get(carrier, "traceparent");
        const tp = Array.isArray(vals) ? vals[0] : vals;
        if (tp) {
          return ctx.setValue(TRACE_KEY, tp.split("-")[1]);
        }
        return ctx;
      },
      fields: () => ["traceparent"],
    };

    const fakeSpan = {
      setAttribute() {
        return this;
      },
      recordException() {},
      setStatus() {
        return this;
      },
      end() {},
    } as unknown as Span;

    const fakeTracer = {
      startActiveSpan(name: string, _opts: unknown, ctxOrFn: unknown, maybeFn?: unknown) {
        const fn = (typeof ctxOrFn === "function" ? ctxOrFn : maybeFn) as (s: Span) => unknown;
        const parentCtx = typeof ctxOrFn === "function" ? otelContext.active() : (ctxOrFn as typeof otelContext extends { active(): infer C } ? C : never);
        const extracted = parentCtx.getValue(TRACE_KEY);
        traceEvents.push(`${name}:${String(extracted ?? "root")}`);
        return fn(fakeSpan);
      },
    } as unknown as Tracer;

    const opMwHits: string[] = [];
    const opMw: middleware.Middleware = (next) => async (req) => {
      const tr = transport.fromServerContext();
      expect(tr).toBeDefined();
      opMwHits.push(tr!.operation);
      return next(req);
    };

    const srv = new http.Server({
      middlewares: [
        middleware.recovery.server(),
        otel.server({ tracer: fakeTracer, propagator: fakePropagator }),
        middleware.metadata.server(),
      ],
    });
    srv.use("/testservice.v1.TestService/*", opMw);
    registerTestServiceHTTPServer(srv, makeTestService());

    // Zero-port in-memory fetch transport connecting http.Client directly to http.Server!
    await using client = await http.newClient("http://testserver", {
      fetch: srv.fetch,
      middlewares: [
        otel.client({ tracer: fakeTracer, propagator: fakePropagator }),
        middleware.metadata.client(),
      ],
    });
    const svc = new TestServiceHTTPClient(client);

    // 1. GET with path vars, nested query, tags, enum, Chinese metadata, replyHeader, and OTel linkage
    const replyHdr = new transport.Header();
    const rep = await metadata.appendToClientContext("x-md-global-user", "王五", () =>
      svc.getItem(
        {
          id: "12",
          filter: { category: "books" },
          tags: ["a", "b"],
          kind: ItemKind.BOOK,
        },
        http.headerOut(replyHdr),
      ),
    );
    expect(rep.item?.id).toBe("12");
    expect(rep.item?.name).toBe("王五|books|a,b");
    expect(rep.item?.kind).toBe(ItemKind.BOOK);
    expect(replyHdr.get("x-handled-op")).toBe("/testservice.v1.TestService/GetItem");
    expect(opMwHits).toEqual(["/testservice.v1.TestService/GetItem"]);
    expect(traceEvents).toContain(
      "/testservice.v1.TestService/GetItem:4bf92f3577b34da6a3ce929d0e0e4736",
    );

    // 2. additional_bindings route (/v1/legacy/items/{id})
    const legacyRep = await client.invoke<typeof rep>(
      "GET",
      "/v1/legacy/items/88?tags=old",
      null,
      GetItemReplySchema,
    );
    expect(legacyRep.item?.id).toBe("88");
    expect(legacyRep.item?.name).toBe("||old");

    // 3. POST body="*"
    const created = await svc.createItem({
      item: { id: "3", name: "hello", kind: ItemKind.MUSIC },
    });
    expect(created.item?.name).toBe("hello");

    // 4. PATCH body="item" + response_body="item" + query param force=true
    const patched = await svc.updateItemBodyField({
      id: "7",
      force: true,
      item: { id: "7", name: "v2", kind: ItemKind.BOOK },
    });
    expect(patched.item?.id).toBe("7");
    expect(patched.item?.name).toBe("v2:forced");
    expect(patched.item?.kind).toBe(ItemKind.BOOK);

    // 5. google.api.HttpBody download & upload
    const blob = await svc.downloadBlob({ id: "img9" });
    expect(blob.contentType).toBe("image/png");
    expect(decoder.decode(blob.data)).toBe("blob:img9");

    const up = await svc.uploadBlob({
      id: "img9",
      body: create(http.HttpBodySchema, {
        contentType: "application/pdf",
        data: encoder.encode("%PDF-1.7"),
      }),
    });
    expect(up.size).toBe(8n);
    expect(up.contentType).toBe("application/pdf");

    // 6. Business error round-trip
    await expect(svc.getItem({ id: "404" })).rejects.toSatisfy(
      (err: unknown) =>
        isUserNotFound(err) &&
        err instanceof errors.KratosError &&
        err.metadata["id"] === "404",
    );

    // 7. Recovery middleware converts unexpected Error into 500 RECOVERY
    await expect(svc.getItem({ id: "crash" })).rejects.toSatisfy(
      (err: unknown) =>
        err instanceof errors.KratosError && err.code === 500 && err.reason === "RECOVERY",
    );

    // 8. 404 Not Found & 405 Method Not Allowed
    await expect(
      client.invoke("GET", "/v1/does-not-exist", null, GetItemReplySchema),
    ).rejects.toSatisfy((err: unknown) => err instanceof errors.KratosError && err.code === 404);

    await expect(
      client.invoke("DELETE", "/v1/items/1", null, GetItemReplySchema),
    ).rejects.toSatisfy((err: unknown) => err instanceof errors.KratosError && err.code === 405);
  });

  it("enforces TokenBucketLimiter and BBRLimiter via middleware.ratelimit.server()", async () => {
    const srv = new http.Server({
      middlewares: [
        middleware.ratelimit.server({
          limiter: new middleware.ratelimit.TokenBucketLimiter({ rate: 0.001, capacity: 2 }),
        }),
      ],
    });
    registerTestServiceHTTPServer(srv, makeTestService());

    await using client = await http.newClient("http://testserver", { fetch: srv.fetch });
    const svc = new TestServiceHTTPClient(client);

    await svc.getItem({ id: "1" });
    await svc.getItem({ id: "2" });
    await expect(svc.getItem({ id: "3" })).rejects.toSatisfy(
      (err: unknown) =>
        err instanceof errors.KratosError && err.code === 429 && err.reason === "RATELIMIT",
    );

    // Verify BBRLimiter under synthetic high CPU rejects excess inflight concurrency
    const bbr = new middleware.ratelimit.BBRLimiter({ cpuThreshold: 800, cpuGetter: () => 950 });
    const d1 = bbr.allow();
    expect(d1).not.toBeNull();
    const d2 = bbr.allow();
    expect(d2).not.toBeNull();
    const d3 = bbr.allow();
    expect(d3).toBeNull();
    d1!({});
    d2!({});
  });

  it.each([false, true])(
    "serves real TCP HTTP + SSE (useAsyncGenSSE=%s) + WebSocket client & bidi streaming",
    async (useAsyncGenSSE) => {
      const srv = new http.Server({
        address: "127.0.0.1:0",
        timeoutMs: 1000,
        middlewares: [middleware.metadata.server()],
      });
      registerTestServiceHTTPServer(srv, makeTestService({ useAsyncGenSSE }));

      const ep = await srv.endpoint();
      expect(ep.startsWith("http://127.0.0.1:")).toBe(true);

      const servePromise = srv.start();
      await srv.waitStarted();

      try {
        await using client = await http.newClient(ep, { timeoutMs: 3000 });
        const svc = new TestServiceHTTPClient(client);

        // 1. SSE server-streaming normal
        await using stream = await svc.streamEvents({ topic: "llm", count: 3 });
        const events: Array<[number, string]> = [];
        for await (const ev of stream) {
          events.push([ev.seq, ev.payload]);
        }
        const prefix = useAsyncGenSSE ? "gen" : "srv";
        expect(events).toEqual([
          [1, `${prefix}:llm:1`],
          [2, `${prefix}:llm:2`],
          [3, `${prefix}:llm:3`],
        ]);

        // 2. SSE error BEFORE first send -> normal non-200 HTTP 401 error
        await expect(
          svc.streamEvents({ topic: "fail-before-start", count: 1 }),
        ).rejects.toSatisfy((err: unknown) => isInvalidToken(err));

        // 3. SSE error MID-STREAM -> delivered via SSE `event: error` -> KratosError
        await using midStream = await svc.streamEvents({ topic: "fail-mid-stream", count: 1 });
        const first = await midStream.recv();
        expect(first?.seq).toBe(1);
        await expect(midStream.recv()).rejects.toSatisfy((err: unknown) => isInvalidToken(err));

        // 4. WebSocket client-streaming with named body="point" + query & path vars
        await using mStream = svc.collectMetrics();
        await mStream.send({
          source: "edge-9",
          dryRun: true,
          point: { name: "cpu", value: 10.5 },
        });
        await mStream.send({
          source: "edge-9",
          dryRun: true,
          point: { name: "mem", value: 4.5 },
        });
        const mRep = await mStream.closeAndRecv();
        expect(mRep.received).toBe(2);
        expect(mRep.total).toBe(15);
        expect(mRep.source).toBe("edge-9:dry=true");

        // 5. WebSocket bidi-streaming normal & structured error
        await using chat = svc.chat();
        await chat.send({ room: "dev", text: "hello" });
        const r1 = await chat.recv();
        expect(r1?.room).toBe("dev");
        expect(r1?.text).toBe("echo:hello");
        await chat.closeSend();
        expect(await chat.recv()).toBeUndefined();

        await using errChat = svc.chat();
        await errChat.send({ room: "dev", text: "boom" });
        await expect(errChat.recv()).rejects.toSatisfy((err: unknown) => isInvalidToken(err));
      } finally {
        await srv.stop();
        await servePromise;
      }
    },
  );
});
