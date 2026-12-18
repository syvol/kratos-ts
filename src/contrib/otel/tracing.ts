import {
  context as otelContext,
  propagation,
  SpanKind,
  SpanStatusCode,
  trace,
  type TextMapGetter,
  type TextMapPropagator,
  type TextMapSetter,
  type Tracer,
} from "@opentelemetry/api";
import * as errors from "../../errors/index.js";
import type { Handler, Middleware } from "../../middleware/base.js";
import * as transport from "../../transport/index.js";

const headerSetter: TextMapSetter<transport.Header> = {
  set(carrier, key, value) {
    carrier.set(key, value);
  },
};

const headerGetter: TextMapGetter<transport.Header> = {
  get(carrier, key) {
    const vals = carrier.values(key);
    return vals.length > 0 ? vals : undefined;
  },
  keys(carrier) {
    return carrier.keys();
  },
};

export interface TracingOptions {
  tracer?: Tracer;
  tracerName?: string;
  propagator?: TextMapPropagator;
}

/**
 * OpenTelemetry client tracing middleware injecting W3C TraceContext headers into `tr.requestHeader`.
 */
export function client(options?: TracingOptions): Middleware {
  const resolvedTracer = options?.tracer ?? trace.getTracer(options?.tracerName ?? "kratos-ts");
  const resolvedPropagator = options?.propagator ?? propagation;

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const tr = transport.fromClientContext();
      const spanName = tr && tr.operation ? tr.operation : "kratos.client";
      const attributes: Record<string, string> = {};
      if (tr) {
        attributes["rpc.system"] = tr.kind;
        attributes["net.peer.name"] = tr.endpoint;
        if (tr.operation) {
          attributes["rpc.method"] = tr.operation;
        }
      }

      return resolvedTracer.startActiveSpan(
        spanName,
        { kind: SpanKind.CLIENT, attributes },
        async (span) => {
          if (tr) {
            resolvedPropagator.inject(otelContext.active(), tr.requestHeader, headerSetter);
          }
          try {
            return await handler(req);
          } catch (err) {
            const se = errors.fromError(err);
            if (se) {
              span.setAttribute("kratos.error.code", se.code);
              if (se.reason) {
                span.setAttribute("kratos.error.reason", se.reason);
              }
            }
            if (err instanceof globalThis.Error) {
              span.recordException(err);
            } else {
              span.recordException(String(err));
            }
            span.setStatus({
              code: SpanStatusCode.ERROR,
              message: err instanceof globalThis.Error ? err.message : String(err),
            });
            throw err;
          } finally {
            span.end();
          }
        },
      );
    };
  };
}

/**
 * OpenTelemetry server tracing middleware extracting W3C TraceContext headers from `tr.requestHeader`.
 */
export function server(options?: TracingOptions): Middleware {
  const resolvedTracer = options?.tracer ?? trace.getTracer(options?.tracerName ?? "kratos-ts");
  const resolvedPropagator = options?.propagator ?? propagation;

  return (handler: Handler): Handler => {
    return async (req: unknown): Promise<unknown> => {
      const tr = transport.fromServerContext();
      const spanName = tr && tr.operation ? tr.operation : "kratos.server";
      const attributes: Record<string, string> = {};
      let parentCtx = otelContext.active();
      if (tr) {
        attributes["rpc.system"] = tr.kind;
        if (tr.operation) {
          attributes["rpc.method"] = tr.operation;
        }
        parentCtx = resolvedPropagator.extract(parentCtx, tr.requestHeader, headerGetter);
      }

      return resolvedTracer.startActiveSpan(
        spanName,
        { kind: SpanKind.SERVER, attributes },
        parentCtx,
        async (span) => {
          try {
            return await handler(req);
          } catch (err) {
            const se = errors.fromError(err);
            if (se) {
              span.setAttribute("kratos.error.code", se.code);
              if (se.reason) {
                span.setAttribute("kratos.error.reason", se.reason);
              }
            }
            if (err instanceof globalThis.Error) {
              span.recordException(err);
            } else {
              span.recordException(String(err));
            }
            span.setStatus({
              code: SpanStatusCode.ERROR,
              message: err instanceof globalThis.Error ? err.message : String(err),
            });
            throw err;
          } finally {
            span.end();
          }
        },
      );
    };
  };
}
