import { create } from "@bufbuild/protobuf";
import nodeHttp from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, it } from "vitest";
import { WebSocketServer } from "ws";
import * as errors from "kratos-ts/errors";
import * as metadata from "kratos-ts/metadata";
import * as middleware from "kratos-ts/middleware";
import * as registry from "kratos-ts/registry";
import * as selector from "kratos-ts/selector";
import * as transport from "kratos-ts/transport";
import * as http from "kratos-ts/transport/http";
import { isInvalidToken, isUserNotFound } from "./gen/testservice/v1/error_reason_errors_pb.js";
import { TestServiceHTTPClient } from "./gen/testservice/v1/testservice_http_pb.js";
import { ItemKind } from "./gen/testservice/v1/testservice_pb.js";

const encoder = new TextEncoder();

describe("HTTP client", () => {
  it("supports Unary, body=*, body=field + response_body, HttpBody, metadata, HeaderOut, and KratosError", async () => {
    const seenRequests: Request[] = [];

    const mockFetch: typeof globalThis.fetch = async (input) => {
      const req = input instanceof Request ? input : new Request(input);
      seenRequests.push(req);
      const url = new URL(req.url);

      if (req.method === "GET" && url.pathname === "/v1/items/404") {
        return new Response(
          JSON.stringify({
            code: 404,
            reason: "USER_NOT_FOUND",
            message: "item 404 missing",
            metadata: { id: "404" },
          }),
          { status: 404, headers: { "content-type": "application/json" } },
        );
      }

      if (req.method === "GET" && url.pathname === "/v1/items/1") {
        return new Response(
          JSON.stringify({ item: { id: "1", name: "kratos-book", kind: "ITEM_KIND_BOOK" } }),
          {
            status: 200,
            headers: { "content-type": "application/protojson", "x-reply-tag": "ok" },
          },
        );
      }

      if (req.method === "POST" && url.pathname === "/v1/items") {
        const payload = (await req.json()) as { item: unknown };
        return new Response(JSON.stringify({ item: payload.item }), {
          status: 200,
          headers: { "content-type": "application/protojson" },
        });
      }

      if (req.method === "PATCH" && url.pathname === "/v1/items/7") {
        expect(url.searchParams.get("force")).toBe("true");
        const payload = (await req.json()) as { name: string };
        expect(payload.name).toBe("patched");
        // response_body: "item" returns ONLY the Item JSON object directly
        return new Response(
          JSON.stringify({ id: "7", name: "patched", kind: "ITEM_KIND_MUSIC" }),
          { status: 200, headers: { "content-type": "application/protojson" } },
        );
      }

      if (req.method === "GET" && url.pathname === "/v1/blobs/b1") {
        return new Response(new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), {
          status: 200,
          headers: { "content-type": "image/png" },
        });
      }

      if (req.method === "POST" && url.pathname === "/v1/blobs/b2") {
        const ct = req.headers.get("content-type") ?? "";
        const buf = new Uint8Array(await req.arrayBuffer());
        return new Response(JSON.stringify({ size: buf.byteLength, contentType: ct }), {
          status: 200,
          headers: { "content-type": "application/protojson" },
        });
      }

      return new Response(JSON.stringify({ code: 404, reason: "NOT_FOUND", message: "unknown" }), {
        status: 404,
      });
    };

    await using client = await http.newClient("http://127.0.0.1:8000", {
      fetch: mockFetch,
      middlewares: [middleware.metadata.client()],
    });
    const svc = new TestServiceHTTPClient(client);

    // 1. GET with Chinese metadata propagation + HeaderOut capture
    const replyHdr = new transport.Header();
    const rep = await metadata.appendToClientContext("x-md-global-user", "小明", () =>
      svc.getItem({ id: "1", tags: ["t1", "t2"] }, http.headerOut(replyHdr)),
    );
    expect(rep.item?.id).toBe("1");
    expect(rep.item?.name).toBe("kratos-book");
    expect(rep.item?.kind).toBe(ItemKind.BOOK);
    expect(replyHdr.get("x-reply-tag")).toBe("ok");
    expect(seenRequests[0].headers.get("x-md-global-user")).toBe("%E5%B0%8F%E6%98%8E");

    // 2. PascalCase alias works identically
    const rep2 = await svc.GetItem({ id: "1" });
    expect(rep2.item?.id).toBe("1");

    // 3. POST body="*"
    const created = await svc.createItem({
      item: { id: "3", name: "created", kind: ItemKind.BOOK },
    });
    expect(created.item?.name).toBe("created");

    // 4. PATCH body="item" + response_body="item"
    const patched = await svc.updateItemBodyField({
      id: "7",
      force: true,
      item: { id: "7", name: "patched" },
    });
    expect(patched.item?.id).toBe("7");
    expect(patched.item?.name).toBe("patched");
    expect(patched.item?.kind).toBe(ItemKind.MUSIC);

    // 5. google.api.HttpBody download & upload
    const blob = await svc.downloadBlob({ id: "b1" });
    expect(blob.contentType).toBe("image/png");
    expect(Array.from(blob.data)).toEqual([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);

    const up = await svc.uploadBlob({
      id: "b2",
      body: create(http.HttpBodySchema, {
        contentType: "text/plain",
        data: encoder.encode("hello-blob"),
      }),
    });
    expect(up.size).toBe(10n);
    expect(up.contentType).toBe("text/plain");

    // 6. Error decoding + generated error helper predicate
    let caught: unknown;
    try {
      await svc.getItem({ id: "404" });
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(errors.KratosError);
    expect(isUserNotFound(caught)).toBe(true);
    expect((caught as errors.KratosError).metadata).toEqual({ id: "404" });
  });

  it("supports discovery:/// with WRR load balancing and per-call NodeFilters", async () => {
    const hostsHit: string[] = [];
    const mockFetch: typeof globalThis.fetch = async (input) => {
      const req = input instanceof Request ? input : new Request(input);
      const url = new URL(req.url);
      hostsHit.push(url.host);
      return new Response(JSON.stringify({ item: { id: "1", name: url.host } }), {
        status: 200,
        headers: { "content-type": "application/protojson" },
      });
    };

    const disc = new registry.MemoryDiscovery({
      testservice: [
        new registry.ServiceInstance({
          id: "n1",
          name: "testservice",
          version: "v1",
          endpoints: ["http://10.0.0.1:8000"],
        }),
        new registry.ServiceInstance({
          id: "n2",
          name: "testservice",
          version: "v2",
          endpoints: ["http://10.0.0.2:8000"],
        }),
      ],
    });

    await using client = await http.newClient("discovery:///testservice", {
      discovery: disc,
      block: true,
      fetch: mockFetch,
    });
    const svc = new TestServiceHTTPClient(client);

    await svc.getItem({ id: "1" });
    await svc.getItem({ id: "1" });
    expect(new Set(hostsHit)).toEqual(new Set(["10.0.0.1:8000", "10.0.0.2:8000"]));

    // Per-call NodeFilter pins traffic to v2 (both plain HTTPCallOptions & CallOption forms)
    const rep = await svc.getItem({ id: "1" }, { nodeFilters: [selector.filter.version("v2")] });
    expect(rep.item?.name).toBe("10.0.0.2:8000");

    const repOpt = await svc.getItem(
      { id: "1" },
      http.withCallNodeFilters(selector.filter.version("v1")),
    );
    expect(repOpt.item?.name).toBe("10.0.0.1:8000");
  });

  it("streams SSE events and decodes mid-stream event: error into KratosError", async () => {
    const chunkedStream = (chunks: string[]) =>
      new ReadableStream<Uint8Array>({
        start(controller) {
          for (const chunk of chunks) {
            controller.enqueue(encoder.encode(chunk));
          }
          controller.close();
        },
      });

    const mockFetch: typeof globalThis.fetch = async (input) => {
      const req = input instanceof Request ? input : new Request(input);
      const url = new URL(req.url);
      if (url.pathname === "/v1/events/news") {
        expect(req.headers.get("accept")).toBe("text/event-stream");
        return new Response(
          chunkedStream([
            'event: message\ndata: {"seq":1,"payload":"hello"}\n\n',
            'data: {"seq":2,"payload":"world"}\n\n',
          ]),
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      }
      if (url.pathname === "/v1/events/fail") {
        return new Response(
          chunkedStream([
            'event: message\ndata: {"seq":1,"payload":"first"}\n\n',
            'event: error\ndata: {"code":401,"reason":"INVALID_TOKEN","message":"expired"}\n\n',
          ]),
          { status: 200, headers: { "content-type": "text/event-stream" } },
        );
      }
      return new Response(null, { status: 404 });
    };

    await using client = await http.newClient("http://127.0.0.1:8000", { fetch: mockFetch });
    const svc = new TestServiceHTTPClient(client);

    await using stream = await svc.streamEvents({ topic: "news", count: 2 });
    const items: Array<[number, string]> = [];
    for await (const ev of stream) {
      items.push([ev.seq, ev.payload]);
    }
    expect(items).toEqual([
      [1, "hello"],
      [2, "world"],
    ]);

    await using errStream = await svc.streamEvents({ topic: "fail" });
    const first = await errStream.recv();
    expect(first?.seq).toBe(1);
    let caught: unknown;
    try {
      await errStream.recv();
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(errors.KratosError);
    expect(isInvalidToken(caught)).toBe(true);
  });

  it("supports real HTTP + WebSocket client-streaming (lazy open, named body) and bidi-streaming", async () => {
    const server = nodeHttp.createServer((req, res) => {
      if (req.url === "/v1/items/live") {
        res.writeHead(200, { "content-type": "application/protojson" });
        res.end(JSON.stringify({ item: { id: "live", name: "real-http" } }));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    const wss = new WebSocketServer({ server });
    wss.on("connection", (ws, req) => {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");

      if (url.pathname.startsWith("/v1/metrics/")) {
        const source = url.pathname.split("/").pop() ?? "";
        expect(url.searchParams.get("dryRun")).toBe("true");
        expect(url.searchParams.has("point")).toBe(false);
        expect(url.searchParams.has("point.name")).toBe(false);

        let count = 0;
        let total = 0;
        ws.on("message", (raw) => {
          const text = raw.toString("utf-8");
          if (text === http.WEBSOCKET_CONTROL_END) {
            ws.send(JSON.stringify({ received: count, total, source }));
            ws.send(http.WEBSOCKET_CONTROL_END);
            ws.close(1000);
            return;
          }
          const data = JSON.parse(text) as { value: number };
          count += 1;
          total += Number(data.value);
        });
        return;
      }

      if (url.pathname.startsWith("/v1/chat/")) {
        const room = url.pathname.split("/").pop() ?? "";
        ws.on("message", (raw) => {
          const text = raw.toString("utf-8");
          if (text === http.WEBSOCKET_CONTROL_END) {
            ws.send(http.WEBSOCKET_CONTROL_END);
            ws.close(1000);
            return;
          }
          const data = JSON.parse(text) as { text: string };
          if (data.text === "boom") {
            ws.send(http.WEBSOCKET_CONTROL_ERROR + "chat failed");
            ws.close(1011);
            return;
          }
          ws.send(JSON.stringify({ room, text: `echo:${data.text}` }));
        });
      }
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as AddressInfo;

    try {
      await using client = await http.newClient(`http://127.0.0.1:${port}`);
      const svc = new TestServiceHTTPClient(client);

      // Real HTTP Unary
      const liveItem = await svc.getItem({ id: "live" });
      expect(liveItem.item?.name).toBe("real-http");

      // 1. Client-streaming with named body="point" (lazy open on first send)
      await using mStream = svc.collectMetrics();
      await mStream.send({
        source: "edge-1",
        dryRun: true,
        point: { name: "cpu", value: 12.5 },
      });
      await mStream.send({
        source: "edge-1",
        dryRun: true,
        point: { name: "mem", value: 7.5 },
      });
      const reply = await mStream.closeAndRecv();
      expect(reply.received).toBe(2);
      expect(reply.total).toBe(20);
      expect(reply.source).toBe("edge-1");

      // 2. Bidirectional streaming over WebSocket
      await using chat = svc.chat();
      await chat.send({ room: "lobby", text: "hi" });
      const r1 = await chat.recv();
      expect(r1?.room).toBe("lobby");
      expect(r1?.text).toBe("echo:hi");

      await chat.send({ room: "lobby", text: "bye" });
      const r2 = await chat.recv();
      expect(r2?.text).toBe("echo:bye");

      await chat.closeSend();
      expect(await chat.recv()).toBeUndefined();

      // 3. WebSocket \x1eerror: control frame raises KratosError
      await using errChat = svc.chat();
      await errChat.send({ room: "lobby", text: "boom" });
      let wsErr: unknown;
      try {
        await errChat.recv();
      } catch (err) {
        wsErr = err;
      }
      expect(wsErr).toBeInstanceOf(errors.KratosError);
      expect((wsErr as errors.KratosError).message).toContain("chat failed");
    } finally {
      await new Promise<void>((resolve) => wss.close(() => server.close(() => resolve())));
    }
  });
});
