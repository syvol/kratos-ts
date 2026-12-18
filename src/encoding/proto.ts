import {
  create,
  fromBinary,
  isMessage,
  toBinary,
  type DescMessage,
  type Message,
  type MessageInitShape,
} from "@bufbuild/protobuf";
import { resolveSchema, type Codec } from "./base.js";

export const PROTO_NAME = "proto";

/**
 * Protobuf binary wire codec matching go-kratos/encoding/proto.
 */
export class ProtoCodec implements Codec {
  readonly name: string;

  constructor(name = PROTO_NAME) {
    this.name = name;
  }

  marshal(value: unknown, schema?: DescMessage): Uint8Array {
    const resolved = resolveSchema(value, schema);
    if (!resolved) {
      throw new TypeError(
        "failed to marshal proto: a @bufbuild/protobuf DescMessage schema is required",
      );
    }
    const msg: Message = isMessage(value, resolved)
      ? value
      : create(resolved, value as MessageInitShape<typeof resolved>);
    return toBinary(resolved, msg);
  }

  unmarshal<T = unknown>(data: Uint8Array, schema?: DescMessage): T {
    if (!schema) {
      throw new TypeError(
        "failed to unmarshal proto: a @bufbuild/protobuf DescMessage schema is required",
      );
    }
    if (data.byteLength === 0) {
      return create(schema) as T;
    }
    return fromBinary(schema, data) as T;
  }
}
