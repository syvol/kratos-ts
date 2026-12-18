import {
  create,
  fromJsonString,
  isMessage,
  toJsonString,
  type DescMessage,
  type Message,
  type MessageInitShape,
} from "@bufbuild/protobuf";
import { resolveSchema, type Codec } from "./base.js";

export const PROTOJSON_NAME = "protojson";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8");

export interface ProtoJSONCodecOptions {
  alwaysEmitImplicit?: boolean;
  ignoreUnknownFields?: boolean;
  useProtoFieldName?: boolean;
  enumAsInteger?: boolean;
}

/**
 * Protobuf canonical JSON codec matching go-kratos/encoding/protojson
 * (EmitUnpopulated=true / alwaysEmitImplicit=true, DiscardUnknown=true / ignoreUnknownFields=true).
 */
export class ProtoJSONCodec implements Codec {
  readonly name = PROTOJSON_NAME;
  readonly alwaysEmitImplicit: boolean;
  readonly ignoreUnknownFields: boolean;
  readonly useProtoFieldName: boolean;
  readonly enumAsInteger: boolean;

  constructor(options?: ProtoJSONCodecOptions) {
    this.alwaysEmitImplicit = options?.alwaysEmitImplicit ?? true;
    this.ignoreUnknownFields = options?.ignoreUnknownFields ?? true;
    this.useProtoFieldName = options?.useProtoFieldName ?? false;
    this.enumAsInteger = options?.enumAsInteger ?? false;
  }

  marshal(value: unknown, schema?: DescMessage): Uint8Array {
    const resolved = resolveSchema(value, schema);
    if (!resolved) {
      throw new TypeError(
        "failed to marshal protojson: a @bufbuild/protobuf DescMessage schema is required",
      );
    }
    const msg: Message = isMessage(value, resolved)
      ? value
      : create(resolved, value as MessageInitShape<typeof resolved>);
    const text = toJsonString(resolved, msg, {
      alwaysEmitImplicit: this.alwaysEmitImplicit,
      useProtoFieldName: this.useProtoFieldName,
      enumAsInteger: this.enumAsInteger,
    });
    return encoder.encode(text);
  }

  unmarshal<T = unknown>(data: Uint8Array, schema?: DescMessage): T {
    if (!schema) {
      if (data.byteLength === 0) {
        return undefined as T;
      }
      return JSON.parse(decoder.decode(data)) as T;
    }
    if (data.byteLength === 0) {
      return create(schema) as T;
    }
    const text = decoder.decode(data);
    return fromJsonString(schema, text, {
      ignoreUnknownFields: this.ignoreUnknownFields,
    }) as T;
  }
}
