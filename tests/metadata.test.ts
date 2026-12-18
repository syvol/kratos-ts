import { describe, expect, it } from "vitest";
import * as metadata from "kratos-ts/metadata";
import * as middleware from "kratos-ts/middleware";
import * as transport from "kratos-ts/transport";
import { HTTPTransport } from "kratos-ts/transport/http";

describe("metadata & propagation", () => {
  it("handles case-insensitive multi-value metadata operations", () => {
    const md = new metadata.Metadata({ "X-MD-Global-User": ["alice", "bob"] });
    expect(md.get("x-md-global-user")).toBe("alice");
    expect(md.values("X-MD-GLOBAL-USER")).toEqual(["alice", "bob"]);
    md.add("x-md-global-user", "charlie");
    expect(md.values("x-md-global-user")).toEqual(["alice", "bob", "charlie"]);
    md.set("x-md-global-user", "only");
    expect(md.values("x-md-global-user")).toEqual(["only"]);
    md.delete("X-MD-GLOBAL-USER");
    expect(md.has("x-md-global-user")).toBe(false);
  });

  it("matches Go net/url.PathEscape encoding & decoding rules", () => {
    const { needsEscape, encodeValue, decodeValue } = middleware.metadata;

    // Plain ASCII & safe sub-delims untouched
    expect(needsEscape("hello-world_1.0~a$b&c+d,e:f;g=h@i")).toBe(false);
    expect(encodeValue("hello-world_1.0~a$b&c+d,e:f;g=h@i")).toBe("hello-world_1.0~a$b&c+d,e:f;g=h@i");

    // UTF-8 Chinese characters match Go url.PathEscape / kratos-py
    expect(needsEscape("小明")).toBe(true);
    expect(encodeValue("小明")).toBe("%E5%B0%8F%E6%98%8E");
    expect(decodeValue("%E5%B0%8F%E6%98%8E")).toBe("小明");

    expect(encodeValue("李雷")).toBe("%E6%9D%8E%E9%9B%B7");
    expect(decodeValue("%E6%9D%8E%E9%9B%B7")).toBe("李雷");

    // Percent sign and spaces escaped when escaping triggers
    expect(encodeValue("100% ok")).toBe("100%25%20ok");
    expect(decodeValue("100%25%20ok")).toBe("100% ok");
  });

  it("propagates constants, client context, and x-md-global-* server metadata via AsyncLocalStorage", async () => {
    const clientMw = middleware.metadata.client({
      constants: { "x-md-local-caller": "gateway" },
    });
    const serverMw = middleware.metadata.server();

    const serverTr = new HTTPTransport({
      endpoint: "http://127.0.0.1:8000",
      operation: "/svc/Incoming",
      requestHeader: new transport.Header({
        "x-md-global-trace": "t-123",
        "x-md-global-user": "%E5%B0%8F%E6%98%8E",
        "x-md-local-secret": "do-not-forward",
      }),
    });

    const downstreamTr = new HTTPTransport({
      endpoint: "http://127.0.0.1:8001",
      operation: "/svc/Downstream",
    });

    await transport.withServerTransport(serverTr, async () => {
      const serverHandler = serverMw(async () => {
        const incomingMd = metadata.fromServerContext();
        expect(incomingMd?.get("x-md-global-user")).toBe("小明");
        expect(incomingMd?.get("x-md-local-secret")).toBe("do-not-forward");

        return metadata.appendToClientContext("x-md-global-extra", "中文值", async () => {
          return transport.withClientTransport(downstreamTr, async () => {
            const clientHandler = clientMw(async () => "ok");
            return clientHandler(null);
          });
        });
      });

      const res = await serverHandler(null);
      expect(res).toBe("ok");
    });

    expect(downstreamTr.requestHeader.get("x-md-local-caller")).toBe("gateway");
    expect(downstreamTr.requestHeader.get("x-md-global-trace")).toBe("t-123");
    expect(downstreamTr.requestHeader.get("x-md-global-user")).toBe("%E5%B0%8F%E6%98%8E");
    expect(downstreamTr.requestHeader.get("x-md-global-extra")).toBe("%E4%B8%AD%E6%96%87%E5%80%BC");
    expect(downstreamTr.requestHeader.has("x-md-local-secret")).toBe(false);
  });
});
