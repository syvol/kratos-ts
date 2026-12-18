import type { DescMessage, Message } from "@bufbuild/protobuf";
import {
  AnySchema,
  BoolValueSchema,
  BytesValueSchema,
  DoubleValueSchema,
  DurationSchema,
  EmptySchema,
  FieldMaskSchema,
  FloatValueSchema,
  Int32ValueSchema,
  Int64ValueSchema,
  ListValueSchema,
  StringValueSchema,
  StructSchema,
  TimestampSchema,
  UInt32ValueSchema,
  UInt64ValueSchema,
  ValueSchema,
} from "@bufbuild/protobuf/wkt";
import { StatusSchema as ErrorsStatusSchema } from "../gen/errors/errors_pb.js";
import { HttpBodySchema } from "../gen/google/api/httpbody_pb.js";
import { ErrorInfoSchema } from "../gen/google/rpc/error_details_pb.js";
import { StatusSchema as RpcStatusSchema } from "../gen/google/rpc/status_pb.js";

/**
 * Defines the interface Kratos uses to encode and decode messages.
 */
export interface Codec {
  /** Content subtype name (e.g. 'json', 'protojson', 'proto', 'x-www-form-urlencoded'). */
  readonly name: string;
  /** Encode value to wire bytes. Optional schema provides protobuf descriptor metadata. */
  marshal(value: unknown, schema?: DescMessage): Uint8Array;
  /** Decode wire bytes into target object/message. Optional schema provides protobuf descriptor metadata. */
  unmarshal<T = unknown>(data: Uint8Array, schema?: DescMessage): T;
}

const registeredCodecs = new Map<string, Codec>();
const registeredSchemas = new Map<string, DescMessage>();

/**
 * Register a protobuf message schema by its fully qualified typeName so codecs can resolve
 * `@bufbuild/protobuf` v2 messages from `$typeName` even when no explicit schema argument is passed.
 */
export function registerSchema(schema: DescMessage | undefined): void {
  if (!schema || !schema.typeName) {
    return;
  }
  if (!registeredSchemas.has(schema.typeName)) {
    registeredSchemas.set(schema.typeName, schema);
  }
}

/**
 * Look up a previously registered protobuf message schema by its `typeName`.
 */
export function lookupSchema(typeName: string | undefined): DescMessage | undefined {
  if (!typeName) {
    return undefined;
  }
  return registeredSchemas.get(typeName);
}

/**
 * Resolve a `DescMessage` schema from an explicit argument or a `@bufbuild/protobuf` v2 message's `$typeName`.
 */
export function resolveSchema(value: unknown, schema?: DescMessage): DescMessage | undefined {
  if (schema) {
    registerSchema(schema);
    return schema;
  }
  if (typeof value === "object" && value !== null && "$typeName" in value) {
    const typeName = (value as Message).$typeName;
    if (typeof typeName === "string") {
      return lookupSchema(typeName);
    }
  }
  return undefined;
}

// Pre-register standard well-known types and Kratos/Google RPC/API schemas.
for (const s of [
  AnySchema,
  DurationSchema,
  EmptySchema,
  FieldMaskSchema,
  StructSchema,
  ValueSchema,
  ListValueSchema,
  TimestampSchema,
  DoubleValueSchema,
  FloatValueSchema,
  Int64ValueSchema,
  UInt64ValueSchema,
  Int32ValueSchema,
  UInt32ValueSchema,
  BoolValueSchema,
  StringValueSchema,
  BytesValueSchema,
  ErrorsStatusSchema,
  HttpBodySchema,
  RpcStatusSchema,
  ErrorInfoSchema,
]) {
  registerSchema(s);
}

/**
 * Register a Codec by its lowercase name.
 */
export function registerCodec(codec: Codec): void {
  if (!codec || !codec.name) {
    throw new Error("cannot register Codec with empty name");
  }
  registeredCodecs.set(codec.name.toLowerCase(), codec);
}

/**
 * Lookup a registered Codec by content subtype (case-insensitive).
 */
export function getCodec(contentSubtypeName: string): Codec | undefined {
  if (!contentSubtypeName) {
    return undefined;
  }
  return registeredCodecs.get(contentSubtypeName.toLowerCase());
}

/**
 * Extract the content-subtype from a Content-Type header (RFC 7231).
 *
 * Example: `'application/protojson; charset=utf-8'` -> `'protojson'`
 */
export function contentSubtype(contentType: string): string {
  const ct = contentType.trim().toLowerCase();
  const left = ct.indexOf("/");
  if (left === -1) {
    return "";
  }
  let right = ct.indexOf(";");
  if (right === -1) {
    right = ct.length;
  }
  if (right < left) {
    return "";
  }
  return ct.slice(left + 1, right).trim();
}
