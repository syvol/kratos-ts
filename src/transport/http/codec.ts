import { create, type DescMessage, type Message } from "@bufbuild/protobuf";
import * as encoding from "../../encoding/index.js";
import * as errors from "../../errors/index.js";
import { HttpBodySchema, type HttpBody } from "../../gen/google/api/httpbody_pb.js";
import type { Header } from "../index.js";

export { HttpBodySchema, type HttpBody };

export type EncodeRequestFunc = (
  contentType: string,
  dataIn: unknown,
  schema?: DescMessage,
) => Uint8Array;

export type DecodeResponseFunc = <T = unknown>(
  res: Response,
  body: Uint8Array,
  replySchema?: DescMessage,
) => T;

export type DecodeErrorFunc = (res: Response, body: Uint8Array) => errors.KratosError | null;

export type DecodeVarsFunc = <T = unknown>(
  varsMap: Record<string, string[]>,
  schema?: DescMessage,
  target?: Message,
) => T;

export type DecodeQueryFunc = <T = unknown>(
  queryMap: Record<string, string[]>,
  schema?: DescMessage,
  target?: Message,
) => T;

export type DecodeServerRequestFunc = <T = unknown>(
  header: Header,
  data: Uint8Array,
  schema?: DescMessage,
) => T;

export type EncodeServerResponseFunc = (
  reqHeader: Header,
  replyHeader: Header,
  statusCode: number,
  v: unknown,
  schema?: DescMessage,
) => [number, Uint8Array];

export type EncodeServerErrorFunc = (
  reqHeader: Header,
  replyHeader: Header,
  err: unknown,
) => [number, Uint8Array];

const HTTP_BODY_TYPE_NAME = "google.api.HttpBody";
const textDecoder = new TextDecoder("utf-8");

export function isHttpBodySchema(schema?: DescMessage): boolean {
  return schema?.typeName === HTTP_BODY_TYPE_NAME;
}

export function isHttpBody(value: unknown): value is HttpBody {
  return (
    typeof value === "object" &&
    value !== null &&
    "$typeName" in value &&
    (value as { $typeName?: unknown }).$typeName === HTTP_BODY_TYPE_NAME
  );
}

/**
 * Return the `contentType` from a `google.api.HttpBody` message, defaulting to `application/octet-stream`.
 */
export function bodyContentType(value: unknown): string {
  if (typeof value === "object" && value !== null) {
    const ct = (value as { contentType?: unknown }).contentType;
    if (typeof ct === "string" && ct.length > 0) {
      return ct;
    }
  }
  return "application/octet-stream";
}

/**
 * Resolve an `encoding.Codec` from response `Content-Type`, falling back to `json`.
 */
export function codecForResponse(res: Response): encoding.Codec {
  const ct = res.headers.get("content-type") ?? "";
  const codec = encoding.getCodec(encoding.contentSubtype(ct));
  if (codec) {
    return codec;
  }
  return encoding.getCodec("json")!;
}

/**
 * Resolve an `encoding.Codec` from a request header (`Accept` or `Content-Type`),
 * returning `[codec, matched]`.
 */
export function codecForRequest(header: Header, headerName: string): [encoding.Codec, boolean] {
  for (const raw of header.values(headerName)) {
    for (const part of raw.split(",")) {
      const ct = part.trim();
      const codec = encoding.getCodec(encoding.contentSubtype(ct));
      if (codec) {
        return [codec, true];
      }
    }
  }
  return [encoding.getCodec("json")!, false];
}

/**
 * Default codec for SSE / WebSocket stream frames (`protojson`, fallback `json`).
 */
export function defaultStreamCodec(): encoding.Codec {
  return encoding.getCodec("protojson") ?? encoding.getCodec("json")!;
}

/**
 * Select a stream Codec by inspecting header names in priority order.
 */
export function streamCodecFromHeaders(header: Header, ...names: string[]): encoding.Codec {
  for (const name of names) {
    for (const raw of header.values(name)) {
      for (const part of raw.split(",")) {
        const ct = part.trim();
        const codec = encoding.getCodec(encoding.contentSubtype(ct));
        if (codec) {
          return codec;
        }
      }
    }
  }
  return defaultStreamCodec();
}

// ---------- Client-side default codecs ----------

/**
 * Encode an HTTP client request body (supports `google.api.HttpBody` and registered codecs).
 */
export function defaultRequestEncoder(
  contentType: string,
  dataIn: unknown,
  schema?: DescMessage,
): Uint8Array {
  if (isHttpBody(dataIn) || isHttpBodySchema(schema)) {
    const data = (dataIn as { data?: Uint8Array } | null)?.data;
    return data instanceof Uint8Array ? data : new Uint8Array(0);
  }
  const subtype = encoding.contentSubtype(contentType);
  const codec = encoding.getCodec(subtype);
  if (!codec) {
    throw errors.badRequest("CODEC", `unregister Content-Type: ${contentType}`);
  }
  return codec.marshal(dataIn, schema);
}

/**
 * Decode an HTTP client response body into `replySchema` (or plain JS object if omitted).
 */
export function defaultResponseDecoder<T = unknown>(
  res: Response,
  body: Uint8Array,
  replySchema?: DescMessage,
): T {
  if (isHttpBodySchema(replySchema)) {
    return create(HttpBodySchema, {
      contentType: res.headers.get("content-type") ?? "",
      data: body,
    }) as T;
  }
  return codecForResponse(res).unmarshal<T>(body, replySchema);
}

/**
 * Decode a non-2xx HTTP client response into a `KratosError`.
 */
export function defaultErrorDecoder(res: Response, body: Uint8Array): errors.KratosError | null {
  if (res.status >= 200 && res.status <= 299) {
    return null;
  }
  if (body.byteLength > 0) {
    try {
      const st = codecForResponse(res).unmarshal<errors.ErrorsStatus>(body, errors.ErrorsStatusSchema);
      if (st && (st.code || st.reason || st.message || Object.keys(st.metadata ?? {}).length > 0)) {
        return errors.KratosError.fromProto(st, res.status);
      }
    } catch (err) {
      return errors
        .newError(res.status, errors.UNKNOWN_REASON, textDecoder.decode(body))
        .withCause(err);
    }
  }
  return errors.newError(res.status, errors.UNKNOWN_REASON, res.statusText || "");
}

// ---------- Server-side default codecs (matching go-kratos/transport/http/codec.go) ----------

/**
 * Decode URL path variables into `target` (mutating in-place when both `schema` & `target` provided).
 */
export function defaultRequestVars<T = unknown>(
  varsMap: Record<string, string[]>,
  schema?: DescMessage,
  target?: Message,
): T {
  try {
    if (schema && target) {
      encoding.decodeValuesInto(target, schema, varsMap);
      return target as T;
    }
    return encoding.decodeValues<T>(varsMap, schema);
  } catch (err) {
    const msg = err instanceof globalThis.Error ? err.message : String(err);
    throw errors.badRequest("CODEC", msg).withCause(err);
  }
}

/**
 * Decode URL query parameters into `target` (mutating in-place when both `schema` & `target` provided).
 */
export function defaultRequestQuery<T = unknown>(
  queryMap: Record<string, string[]>,
  schema?: DescMessage,
  target?: Message,
): T {
  try {
    if (schema && target) {
      encoding.decodeValuesInto(target, schema, queryMap);
      return target as T;
    }
    return encoding.decodeValues<T>(queryMap, schema);
  } catch (err) {
    const msg = err instanceof globalThis.Error ? err.message : String(err);
    throw errors.badRequest("CODEC", msg).withCause(err);
  }
}

/**
 * Decode an incoming HTTP server request body into `schema`.
 */
export function defaultRequestDecoder<T = unknown>(
  header: Header,
  data: Uint8Array,
  schema?: DescMessage,
): T {
  if (isHttpBodySchema(schema)) {
    return create(HttpBodySchema, {
      contentType: header.get("Content-Type"),
      data,
    }) as T;
  }

  if (data.byteLength === 0) {
    return (schema ? create(schema) : undefined) as T;
  }

  const ct = header.get("Content-Type");
  let codec: encoding.Codec;
  if (!ct) {
    codec = encoding.getCodec("json")!;
  } else {
    const [found, ok] = codecForRequest(header, "Content-Type");
    if (!ok) {
      throw errors.badRequest("CODEC", `unregister Content-Type: ${ct}`);
    }
    codec = found;
  }

  try {
    return codec.unmarshal<T>(data, schema);
  } catch (err) {
    const msg = err instanceof globalThis.Error ? err.message : String(err);
    throw errors.badRequest("CODEC", `body unmarshal ${msg}`).withCause(err);
  }
}

/**
 * Encode a server handler response object into HTTP status code and body bytes.
 */
export function defaultResponseEncoder(
  reqHeader: Header,
  replyHeader: Header,
  statusCode: number,
  v: unknown,
  schema?: DescMessage,
): [number, Uint8Array] {
  if (v === null || v === undefined) {
    return [statusCode, new Uint8Array(0)];
  }
  if (isHttpBody(v) || isHttpBodySchema(schema)) {
    replyHeader.set("Content-Type", bodyContentType(v));
    const data = (v as { data?: Uint8Array }).data;
    return [statusCode, data instanceof Uint8Array ? data : new Uint8Array(0)];
  }
  const [codec] = codecForRequest(reqHeader, "Accept");
  const data = codec.marshal(v, schema);
  replyHeader.set("Content-Type", `application/${codec.name}`);
  return [statusCode, data];
}

/**
 * Encode a thrown error into a Kratos HTTP error response.
 */
export function defaultErrorEncoder(
  reqHeader: Header,
  replyHeader: Header,
  err: unknown,
): [number, Uint8Array] {
  const se =
    errors.fromError(err) ??
    errors.internalServer(
      errors.UNKNOWN_REASON,
      err instanceof globalThis.Error ? err.message : String(err),
    );
  const [codec] = codecForRequest(reqHeader, "Accept");
  try {
    const data = codec.marshal(se.toProto(), errors.ErrorsStatusSchema);
    replyHeader.set("Content-Type", `application/${codec.name}`);
    return [se.code, data];
  } catch {
    const jsonCodec = encoding.getCodec("json")!;
    const data = jsonCodec.marshal({
      code: se.code,
      reason: se.reason,
      message: se.message,
      metadata: se.metadata,
    });
    replyHeader.set("Content-Type", "application/json");
    return [se.code, data];
  }
}
