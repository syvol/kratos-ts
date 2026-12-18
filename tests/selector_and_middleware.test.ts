import { context as otelContext, propagation, trace, type Span, type TextMapPropagator, type Tracer } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import * as otel from "kratos-ts/contrib/otel";
import * as errors from "kratos-ts/errors";
import * as middleware from "kratos-ts/middleware";
import * as registry from "kratos-ts/registry";
import * as selector from "kratos-ts/selector";
import * as transport from "kratos-ts/transport";
import { HTTPTransport } from "kratos-ts/transport/http";

describe("selector, registry, middleware, and otel", () => {
  it("subset is deterministic, bounded, and uses 32-bit FNV-1a", () => {
    const instances = Array.from({ length: 50 }, (_, i) =>
      new registry.ServiceInstance({
        id: `id-${i}`,
        name: "svc",
        endpoints: [`http://10.0.0.${i}:8000`],
      }),
    );

    const sub1 = selector.subset("client-key-A", instances, 10);
    const sub2 = selector.subset("client-key-A", instances, 10);
    expect(sub1).toHaveLength(10);
    expect(sub1.map((x) => x.id)).toEqual(sub2.map((x) => x.id));
    expect(new Set(sub1.map((x) => x.id)).size).toBe(10);
    expect(selector.subset("k", instances, 0)).toHaveLength(50);
    expect(selector.subset("k", instances, 100)).toHaveLength(50);

    // Known FNV-1a 32-bit vector: fnv1a32("foobar") == 0xbf9cf968
    expect(selector.fnv1a32("foobar")).toBe(0xbf9cf968);
  });

  it("WRR produces exact Nginx smooth weighted sequence (5, 1, 1)", () => {
    const sel = selector.wrr.create();
    const nodes = [
      selector.newNode("http", "a:80", new registry.ServiceInstance({ id: "a", name: "s", metadata: { weight: "5" } })),
      selector.newNode("http", "b:80", new registry.ServiceInstance({ id: "b", name: "s", metadata: { weight: "1" } })),
      selector.newNode("http", "c:80", new registry.ServiceInstance({ id: "c", name: "s", metadata: { weight: "1" } })),
    ];
    sel.apply(nodes);
    const picks = Array.from({ length: 7 }, () => sel.select()[0].address);
    expect(picks).toEqual(["a:80", "a:80", "b:80", "a:80", "c:80", "a:80", "a:80"]);
  });

  it("P2C + EWMA penalizes failing node", async () => {
    const sel = selector.p2c.create();
    const nGood = selector.newNode("http", "good:80", new registry.ServiceInstance({ id: "1", name: "s" }));
    const nBad = selector.newNode("http", "bad:80", new registry.ServiceInstance({ id: "2", name: "s" }));
    sel.apply([nGood, nBad]);

    for (let i = 0; i < 30; i++) {
      const [node, done] = sel.select();
      if (node.address === "bad:80") {
        done({ err: errors.serviceUnavailable("DOWN", "boom") });
      } else {
        done({ err: undefined });
      }
    }

    // Wait past 5ms EWMA cached weight TTL
    await new Promise((r) => setTimeout(r, 12));

    const counts: Record<string, number> = { "good:80": 0, "bad:80": 0 };
    for (let i = 0; i < 50; i++) {
      const [node, done] = sel.select();
      counts[node.address] += 1;
      done({
        err: node.address === "good:80" ? undefined : errors.serviceUnavailable("DOWN", ""),
      });
    }
    expect(counts["good:80"]).toBeGreaterThan(counts["bad:80"]);
  });

  it("NodeFilters filter candidates and populate Peer context", () => {
    const sel = selector.random.create();
    sel.apply([
      selector.newNode(
        "http",
        "v1:80",
        new registry.ServiceInstance({ id: "1", name: "s", version: "v1", metadata: { env: "canary" } }),
      ),
      selector.newNode(
        "http",
        "v2:80",
        new registry.ServiceInstance({ id: "2", name: "s", version: "v2", metadata: { env: "prod" } }),
      ),
    ]);

    selector.withPeerContext((peer) => {
      const [picked] = sel.select({ nodeFilters: [selector.filter.version("v2")] });
      expect(picked.address).toBe("v2:80");
      expect(peer.node).toBe(picked);

      const [pickedByMd] = sel.select({ nodeFilters: [selector.filter.metadata("env", "canary")] });
      expect(pickedByMd.address).toBe("v1:80");
    });

    expect(() => sel.select({ nodeFilters: [selector.filter.version("v999")] })).toThrowError(
      errors.KratosError,
    );
  });

  it("Resolver handles live updates and refuses to wipe nodes on empty update", async () => {
    const disc = new registry.MemoryDiscovery({
      demo: [new registry.ServiceInstance({ id: "1", name: "demo", endpoints: ["http://127.0.0.1:8001"] })],
    });
    const sel = selector.wrr.create();
    const res = new selector.Resolver(disc, "demo", "http", sel, { insecure: true, subsetSize: 25 });
    await res.start({ block: true, timeoutMs: 1000 });
    try {
      expect(sel.select()[0].address).toBe("127.0.0.1:8001");

      // Empty update must NOT wipe out existing healthy nodes
      disc.setService("demo", []);
      await new Promise((r) => setTimeout(r, 30));
      expect(sel.select()[0].address).toBe("127.0.0.1:8001");

      // Valid update replaces nodes
      disc.setService("demo", [
        new registry.ServiceInstance({ id: "2", name: "demo", endpoints: ["http://127.0.0.1:8002"] }),
      ]);
      await new Promise((r) => setTimeout(r, 30));
      expect(sel.select()[0].address).toBe("127.0.0.1:8002");
    } finally {
      await res.close();
    }
  });

  it("Matcher, selector middleware, recovery, logging Redacter, and SRE circuitbreaker work", async () => {
    const order: string[] = [];
    const tag = (label: string): middleware.Middleware => (next) => async (req) => {
      order.push(`before:${label}`);
      const out = await next(req);
      order.push(`after:${label}`);
      return out;
    };

    const matcher = new middleware.Matcher();
    matcher.use(tag("default"));
    matcher.add("/pkg.Svc/*", tag("svc"));
    matcher.add("/pkg.Svc/Special", tag("exact"));
    expect(matcher.match("/pkg.Svc/Other")).toHaveLength(2);
    expect(matcher.match("/pkg.Svc/Special")).toHaveLength(2);

    const selectiveMw = middleware.selector
      .client(tag("only-hello"))
      .path("/pkg.Svc/Hello")
      .build();

    const tr = new HTTPTransport({ endpoint: "http://127.0.0.1", operation: "/pkg.Svc/Hello" });
    await transport.withClientTransport(tr, async () => {
      const res = await selectiveMw(async (req) => req)("ping");
      expect(res).toBe("ping");
    });
    expect(order).toEqual(["before:only-hello", "after:only-hello"]);

    // Recovery converts plain throws into KratosError(500)
    const recMw = middleware.recovery.client();
    await expect(
      recMw(async () => {
        throw new Error("boom");
      })(null),
    ).rejects.toSatisfy((err: unknown) => err instanceof errors.KratosError && err.code === 500 && err.message === "boom");

    // Logging honors Redacter
    const logged: Array<{ level: string; args: string; code: number }> = [];
    const logMw = middleware.logging.client({
      logger: {
        info(_msg, fields) {
          logged.push({ level: "info", args: fields.args, code: fields.code });
        },
        error(_msg, fields) {
          logged.push({ level: "error", args: fields.args, code: fields.code });
        },
      },
    });
    await transport.withClientTransport(tr, async () => {
      await logMw(async () => "ok")({ redact: () => "<REDACTED>" });
    });
    expect(logged).toEqual([{ level: "info", args: "<REDACTED>", code: 200 }]);

    // SRE circuitbreaker opens after repeated 503 failures
    const cbMw = middleware.circuitbreaker.client({
      breakerFactory: () => new middleware.circuitbreaker.SREBreaker({ request: 5, failureRatio: 0.5, rng: () => 0.0 }),
    });
    await transport.withClientTransport(tr, async () => {
      for (let i = 0; i < 5; i++) {
        await expect(
          cbMw(async () => {
            throw errors.serviceUnavailable("DOWN", "down");
          })(null),
        ).rejects.toThrow();
      }
      await expect(cbMw(async () => "ok")(null)).rejects.toSatisfy(
        (err: unknown) => err instanceof errors.KratosError && err.reason === "CIRCUITBREAKER" && err.code === 503,
      );
    });
  });

  it("contrib/otel injects W3C traceparent header and records errors", async () => {
    const recordedAttrs: Record<string, unknown> = {};
    const fakeSpan = {
      setAttribute(k: string, v: unknown) {
        recordedAttrs[k] = v;
        return this;
      },
      recordException() {},
      setStatus() {
        return this;
      },
      end() {},
    } as unknown as Span;

    const fakeTracer = {
      startActiveSpan<F extends (span: Span) => unknown>(
        _name: string,
        _opts: unknown,
        fn: F,
      ): ReturnType<F> {
        return fn(fakeSpan) as ReturnType<F>;
      },
    } as unknown as Tracer;

    const fakePropagator: TextMapPropagator = {
      inject(_ctx, carrier, setter) {
        setter.set(carrier, "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
      },
      extract(ctx) {
        return ctx;
      },
      fields() {
        return ["traceparent"];
      },
    };

    const tr = new HTTPTransport({ endpoint: "http://127.0.0.1:8000", operation: "/svc/Fail" });
    const otelMw = otel.client({ tracer: fakeTracer, propagator: fakePropagator });

    await transport.withClientTransport(tr, async () => {
      await expect(
        otelMw(async () => {
          throw errors.notFound("ITEM_MISSING", "nope");
        })(null),
      ).rejects.toThrow();
    });

    expect(tr.requestHeader.get("traceparent")).toBe(
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    );
    expect(recordedAttrs["kratos.error.code"]).toBe(404);
    expect(recordedAttrs["kratos.error.reason"]).toBe("ITEM_MISSING");

    // Ensure real @opentelemetry/api globals are importable
    expect(otelContext).toBeDefined();
    expect(propagation).toBeDefined();
    expect(trace).toBeDefined();
  });
});
