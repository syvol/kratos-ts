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

export const JSON_NAME = "json";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8");

/**
 * JSON codec supporting both `@bufbuild/protobuf` v2 messages and plain JS objects,
 * matching go-kratos/encoding/json.
 */
export class JSONCodec implements Codec {
  readonly name = JSON_NAME;

  marshal(value: unknown, schema?: DescMessage): Uint8Array {
    const resolved = resolveSchema(value, schema);
    if (resolved) {
      const msg: Message = isMessage(value, resolved)
        ? value
        : create(resolved, value as MessageInitShape<typeof resolved>);
      const text = toJsonString(resolved, msg, {
        alwaysEmitImplicit: true,
        useProtoFieldName: false,
      });
      return encoder.encode(text);
    }
    return encoder.encode(JSON.stringify(value));
  }

  unmarshal<T = unknown>(data: Uint8Array, schema?: DescMessage): T {
    if (schema) {
      if (data.byteLength === 0) {
        return create(schema) as T;
      }
      const text = decoder.decode(data);
      return fromJsonString(schema, text, { ignoreUnknownFields: true }) as T;
    }
    if (data.byteLength === 0) {
      return undefined as T;
    }
    return JSON.parse(decoder.decode(data)) as T;
  }
}
