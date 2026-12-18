import {
  create,
  fromJson,
  fromJsonString,
  isMessage,
  ScalarType,
  toJson,
  type DescEnum,
  type DescField,
  type DescMessage,
  type Message,
  type MessageInitShape,
} from "@bufbuild/protobuf";
import { reflect, type ReflectList, type ReflectMap, type ReflectMessage } from "@bufbuild/protobuf/reflect";
import {
  BoolValueSchema,
  BytesValueSchema,
  DoubleValueSchema,
  DurationSchema,
  FieldMaskSchema,
  FloatValueSchema,
  Int32ValueSchema,
  Int64ValueSchema,
  StringValueSchema,
  StructSchema,
  TimestampSchema,
  UInt32ValueSchema,
  UInt64ValueSchema,
  ValueSchema,
  type BytesValue,
  type Duration,
  type FieldMask,
  type Timestamp,
} from "@bufbuild/protobuf/wkt";
import { resolveSchema, type Codec } from "./base.js";

export const FORM_CONTENT_SUBTYPE = "x-www-form-urlencoded";
export const FORM_NAME = "form";

const NULL_STR = "null";
const TIMESTAMP_FULL_NAME = "google.protobuf.Timestamp";
const DURATION_FULL_NAME = "google.protobuf.Duration";
const BYTES_VALUE_FULL_NAME = "google.protobuf.BytesValue";
const FIELD_MASK_FULL_NAME = "google.protobuf.FieldMask";
const STRUCT_FULL_NAME = "google.protobuf.Struct";
const VALUE_FULL_NAME = "google.protobuf.Value";

const SCALAR_WRAPPER_FULL_NAMES = new Set<string>([
  "google.protobuf.DoubleValue",
  "google.protobuf.FloatValue",
  "google.protobuf.Int64Value",
  "google.protobuf.Int32Value",
  "google.protobuf.UInt64Value",
  "google.protobuf.UInt32Value",
  "google.protobuf.BoolValue",
  "google.protobuf.StringValue",
]);

const DURATION_TOKEN_RE = /(\d+(?:\.\d+)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/g;
const DURATION_UNIT_NS: Record<string, number> = {
  ns: 1,
  us: 1_000,
  "µs": 1_000,
  "μs": 1_000,
  ms: 1_000_000,
  s: 1_000_000_000,
  m: 60_000_000_000,
  h: 3_600_000_000_000,
};

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");

/**
 * Convert snake_case identifier to protobuf JSON camelCase.
 */
export function jsonCamelCase(s: string): string {
  let out = "";
  let wasUnderscore = false;
  for (let i = 0; i < s.length; i++) {
    let ch = s[i];
    if (ch !== "_") {
      if (wasUnderscore && ch >= "a" && ch <= "z") {
        ch = ch.toUpperCase();
      }
      out += ch;
    }
    wasUnderscore = ch === "_";
  }
  return out;
}

/**
 * Convert camelCase identifier to snake_case matching protobuf JSON spec.
 */
export function jsonSnakeCase(s: string): string {
  let out = "";
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (ch >= "A" && ch <= "Z") {
      out += "_" + ch.toLowerCase();
    } else {
      out += ch;
    }
  }
  return out;
}

/**
 * Encode bytes using URL-safe Base64 WITH `=` padding preserved,
 * matching Go's `base64.URLEncoding.EncodeToString` and Python's `base64.urlsafe_b64encode`.
 */
function encodeBase64UrlWithPadding(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_");
}

function encodeBase64Std(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("base64");
}

function decodeBase64Flexible(value: string): Uint8Array {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const padLen = (4 - (normalized.length % 4)) % 4;
  const padded = normalized + "=".repeat(padLen);
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(padded)) {
    throw new Error(`invalid base64 value: ${JSON.stringify(value)}`);
  }
  return new Uint8Array(Buffer.from(padded, "base64"));
}

function encodeWellKnownMessage(typeName: string, msg: Message): [boolean, string] {
  if (typeName === TIMESTAMP_FULL_NAME) {
    return [true, String(toJson(TimestampSchema, msg as Timestamp))];
  }
  if (typeName === DURATION_FULL_NAME) {
    return [true, String(toJson(DurationSchema, msg as Duration))];
  }
  if (typeName === BYTES_VALUE_FULL_NAME) {
    const bv = msg as BytesValue;
    return [true, encodeBase64Std(bv.value)];
  }
  if (SCALAR_WRAPPER_FULL_NAMES.has(typeName)) {
    const val = (msg as unknown as { value: unknown }).value;
    if (typeof val === "boolean") {
      return [true, val ? "true" : "false"];
    }
    return [true, String(val)];
  }
  if (typeName === FIELD_MASK_FULL_NAME) {
    const fm = msg as FieldMask;
    return [true, fm.paths.map((p) => jsonCamelCase(p)).join(",")];
  }
  return [false, ""];
}

function encodeScalarValue(scalar: ScalarType, value: unknown): string {
  if (scalar === ScalarType.BOOL) {
    return value ? "true" : "false";
  }
  if (scalar === ScalarType.BYTES) {
    return encodeBase64UrlWithPadding(value as Uint8Array);
  }
  return String(value);
}

function encodeEnumValue(descEnum: DescEnum, value: number): string {
  if (descEnum.typeName === "google.protobuf.NullValue") {
    return NULL_STR;
  }
  const ev = descEnum.value[value];
  return ev ? ev.name : String(value);
}

function encodeReflectFieldItem(
  field: DescField,
  value: unknown,
  mode: "scalar" | "enum" | "message",
): string {
  if (mode === "scalar") {
    const scalar =
      field.fieldKind === "scalar"
        ? field.scalar
        : field.fieldKind === "list" && field.listKind === "scalar"
          ? field.scalar
          : field.fieldKind === "map" && field.mapKind === "scalar"
            ? field.scalar
            : ScalarType.STRING;
    return encodeScalarValue(scalar, value);
  }
  if (mode === "enum") {
    const descEnum = field.enum!;
    return encodeEnumValue(descEnum, value as number);
  }
  const rm = value as ReflectMessage;
  const [ok, encoded] = encodeWellKnownMessage(rm.desc.typeName, rm.message);
  if (ok) {
    return encoded;
  }
  throw new Error(`unsupported message type for query value: ${rm.desc.typeName}`);
}

export interface EncodedValuesResult {
  values: Record<string, string[]>;
  /** Maps proto-name dotted paths (e.g. `user_id`, `sub.name`) to emitted JSON keys (e.g. `userId`, `sub.naming`). */
  aliases: Map<string, string>;
}

function encodeByReflect(
  values: Record<string, string[]>,
  aliases: Map<string, string>,
  jsonPrefix: string,
  protoPrefix: string,
  rm: ReflectMessage,
): void {
  for (const field of rm.fields) {
    if (!rm.isSet(field)) {
      continue;
    }
    const jsonKey = field.jsonName || field.name;
    const protoKey = field.name;
    const newJsonPath = jsonPrefix ? `${jsonPrefix}.${jsonKey}` : jsonKey;
    const newProtoPath = protoPrefix ? `${protoPrefix}.${protoKey}` : protoKey;
    if (newProtoPath !== newJsonPath) {
      aliases.set(newProtoPath, newJsonPath);
    }

    if (field.fieldKind === "map") {
      const mp = rm.get(field) as ReflectMap;
      if (mp.size === 0) {
        continue;
      }
      for (const [mk, mv] of mp.entries()) {
        const encK = encodeScalarValue(field.mapKey, mk);
        let encV: string;
        if (field.mapKind === "scalar") {
          encV = encodeScalarValue(field.scalar, mv);
        } else if (field.mapKind === "enum") {
          encV = encodeEnumValue(field.enum, mv as number);
        } else {
          encV = encodeReflectFieldItem(field, mv, "message");
        }
        values[`${newJsonPath}[${encK}]`] = [encV];
      }
    } else if (field.fieldKind === "list") {
      const list = rm.get(field) as ReflectList;
      if (list.size === 0) {
        continue;
      }
      const bucket = values[newJsonPath] ?? (values[newJsonPath] = []);
      for (const item of list) {
        if (field.listKind === "scalar") {
          bucket.push(encodeScalarValue(field.scalar, item));
        } else if (field.listKind === "enum") {
          bucket.push(encodeEnumValue(field.enum, item as number));
        } else {
          bucket.push(encodeReflectFieldItem(field, item, "message"));
        }
      }
    } else if (field.fieldKind === "message") {
      const subRm = rm.get(field) as ReflectMessage;
      const [ok, encoded] = encodeWellKnownMessage(field.message.typeName, subRm.message);
      if (ok) {
        values[newJsonPath] = [encoded];
      } else {
        encodeByReflect(values, aliases, newJsonPath, newProtoPath, subRm);
      }
    } else if (field.fieldKind === "enum") {
      values[newJsonPath] = [encodeEnumValue(field.enum, rm.get(field) as number)];
    } else {
      values[newJsonPath] = [encodeScalarValue(field.scalar, rm.get(field))];
    }
  }
}

function encodePlainObject(
  values: Record<string, string[]>,
  prefix: string,
  data: Record<string, unknown>,
): void {
  for (const [key, val] of Object.entries(data)) {
    if (key === "$typeName" || key === "$unknown" || val === undefined || val === null) {
      continue;
    }
    const newPath = prefix ? `${prefix}.${key}` : key;
    if (val instanceof Uint8Array) {
      values[newPath] = [encodeBase64UrlWithPadding(val)];
    } else if (Array.isArray(val)) {
      for (const item of val) {
        if (item !== undefined && item !== null) {
          const bucket = values[newPath] ?? (values[newPath] = []);
          bucket.push(typeof item === "boolean" ? (item ? "true" : "false") : String(item));
        }
      }
    } else if (typeof val === "object") {
      encodePlainObject(values, newPath, val as Record<string, unknown>);
    } else if (typeof val === "boolean") {
      values[newPath] = [val ? "true" : "false"];
    } else {
      values[newPath] = [String(val)];
    }
  }
}

/**
 * Encode a protobuf message (or plain object) into URL query values plus proto->json alias table.
 */
export function encodeValuesWithAliases(msg: unknown, schema?: DescMessage): EncodedValuesResult {
  const values: Record<string, string[]> = {};
  const aliases = new Map<string, string>();
  if (msg == null) {
    return { values, aliases };
  }
  const resolved = resolveSchema(msg, schema);
  if (resolved) {
    const normalized: Message = isMessage(msg, resolved)
      ? msg
      : create(resolved, msg as MessageInitShape<typeof resolved>);
    encodeByReflect(values, aliases, "", "", reflect(resolved, normalized));
    return { values, aliases };
  }
  if (typeof msg === "object") {
    encodePlainObject(values, "", msg as Record<string, unknown>);
    return { values, aliases };
  }
  throw new TypeError(`unsupported type for form.encodeValues: ${typeof msg}`);
}

/**
 * Encode a protobuf message (or plain object) into URL query values (`Record<string, string[]>`).
 */
export function encodeValues(msg: unknown, schema?: DescMessage): Record<string, string[]> {
  return encodeValuesWithAliases(msg, schema).values;
}

/**
 * Return `<fieldMaskJsonName>=<camelPath1>,<camelPath2>` if `msg` has a populated top-level
 * `google.protobuf.FieldMask` field.
 */
export function encodeFieldMask(msg: unknown, schema?: DescMessage): string {
  if (msg == null) {
    return "";
  }
  const resolved = resolveSchema(msg, schema);
  if (!resolved) {
    return "";
  }
  const normalized: Message = isMessage(msg, resolved)
    ? msg
    : create(resolved, msg as MessageInitShape<typeof resolved>);
  const rm = reflect(resolved, normalized);
  for (const field of rm.fields) {
    if (
      field.fieldKind === "message" &&
      field.message.typeName === FIELD_MASK_FULL_NAME &&
      rm.isSet(field)
    ) {
      const subRm = rm.get(field) as ReflectMessage;
      const [ok, encoded] = encodeWellKnownMessage(FIELD_MASK_FULL_NAME, subRm.message);
      if (!ok) {
        return "";
      }
      const key = field.jsonName || field.name;
      return `${key}=${encoded}`;
    }
  }
  return "";
}

// ---------- Query / path decoding (port of go-kratos/encoding/form/proto_decode.go) ----------

function parseBool(value: string): boolean {
  const low = value.trim().toLowerCase();
  if (low === "true" || low === "1" || low === "t") {
    return true;
  }
  if (low === "false" || low === "0" || low === "f") {
    return false;
  }
  throw new Error(`invalid bool value: ${JSON.stringify(value)}`);
}

function parseDurationSecondsNanos(value: string): [bigint, number] {
  let s = value.trim();
  if (!s) {
    throw new Error("empty duration");
  }
  let sign = 1n;
  if (s.startsWith("-")) {
    sign = -1n;
    s = s.slice(1);
  } else if (s.startsWith("+")) {
    s = s.slice(1);
  }
  if (s === "0") {
    return [0n, 0];
  }

  let pos = 0;
  let totalNs = 0;
  DURATION_TOKEN_RE.lastIndex = 0;
  for (const match of s.matchAll(DURATION_TOKEN_RE)) {
    if (match.index !== pos) {
      throw new Error(`invalid duration: ${JSON.stringify(value)}`);
    }
    const num = Number(match[1]);
    const unit = match[2];
    totalNs += Math.round(num * DURATION_UNIT_NS[unit]);
    pos = match.index + match[0].length;
  }
  if (pos !== s.length || pos === 0) {
    throw new Error(`invalid duration: ${JSON.stringify(value)}`);
  }

  const totalBig = BigInt(totalNs);
  const secs = totalBig / 1_000_000_000n;
  const remNs = Number(totalBig % 1_000_000_000n);
  return [sign * secs, Number(sign) * remNs];
}

function parseUrlQueryMapKey(segment: string): [string, string] | null {
  const start = segment.indexOf("[");
  const end = segment.lastIndexOf("]");
  if (start === -1 || end === -1 || end <= start) {
    return null;
  }
  return [segment.slice(0, start), segment.slice(start + 1, end)];
}

function lookupField(desc: DescMessage, name: string): DescField | undefined {
  for (const f of desc.fields) {
    if (f.name === name || f.jsonName === name || f.localName === name) {
      return f;
    }
  }
  if (name.length > 2 && name.endsWith("[]")) {
    return lookupField(desc, name.slice(0, -2));
  }
  const parsedMap = parseUrlQueryMapKey(name);
  if (parsedMap !== null) {
    return lookupField(desc, parsedMap[0]);
  }
  return undefined;
}

function parseScalar(scalar: ScalarType, value: string): unknown {
  switch (scalar) {
    case ScalarType.BOOL:
      return parseBool(value);
    case ScalarType.INT32:
    case ScalarType.SINT32:
    case ScalarType.SFIXED32:
    case ScalarType.UINT32:
    case ScalarType.FIXED32: {
      const n = Number(value);
      if (!Number.isInteger(n)) {
        throw new Error(`invalid int32 value: ${JSON.stringify(value)}`);
      }
      return n;
    }
    case ScalarType.INT64:
    case ScalarType.SINT64:
    case ScalarType.SFIXED64:
    case ScalarType.UINT64:
    case ScalarType.FIXED64:
      return BigInt(value);
    case ScalarType.FLOAT:
    case ScalarType.DOUBLE: {
      const n = Number(value);
      if (Number.isNaN(n)) {
        throw new Error(`invalid float value: ${JSON.stringify(value)}`);
      }
      return n;
    }
    case ScalarType.STRING:
      return value;
    case ScalarType.BYTES:
      return decodeBase64Flexible(value);
    default:
      throw new Error(`unsupported scalar type: ${String(scalar)}`);
  }
}

function parseEnum(descEnum: DescEnum, value: string): number {
  for (const ev of descEnum.values) {
    if (ev.name === value) {
      return ev.number;
    }
  }
  const num = Number(value);
  if (Number.isInteger(num) && descEnum.value[num] !== undefined) {
    return num;
  }
  throw new Error(`${JSON.stringify(value)} is not a valid enum value for ${descEnum.typeName}`);
}

function decodeWellKnownMessage(desc: DescMessage, value: string): Message | null {
  switch (desc.typeName) {
    case TIMESTAMP_FULL_NAME:
      if (value === NULL_STR) {
        return create(TimestampSchema);
      }
      return fromJson(TimestampSchema, value);
    case DURATION_FULL_NAME: {
      if (value === NULL_STR) {
        return create(DurationSchema);
      }
      const [seconds, nanos] = parseDurationSecondsNanos(value);
      return create(DurationSchema, { seconds, nanos });
    }
    case BYTES_VALUE_FULL_NAME:
      return create(BytesValueSchema, { value: decodeBase64Flexible(value) });
    case "google.protobuf.BoolValue":
      return create(BoolValueSchema, { value: parseBool(value) });
    case "google.protobuf.DoubleValue":
      return create(DoubleValueSchema, { value: Number(value) });
    case "google.protobuf.FloatValue":
      return create(FloatValueSchema, { value: Number(value) });
    case "google.protobuf.Int64Value":
      return create(Int64ValueSchema, { value: BigInt(value) });
    case "google.protobuf.UInt64Value":
      return create(UInt64ValueSchema, { value: BigInt(value) });
    case "google.protobuf.Int32Value":
      return create(Int32ValueSchema, { value: Number(value) });
    case "google.protobuf.UInt32Value":
      return create(UInt32ValueSchema, { value: Number(value) });
    case "google.protobuf.StringValue":
      return create(StringValueSchema, { value });
    case FIELD_MASK_FULL_NAME:
      return create(FieldMaskSchema, {
        paths: value
          ? value
              .split(",")
              .filter(Boolean)
              .map((p) => jsonSnakeCase(p))
          : [],
      });
    case STRUCT_FULL_NAME:
      return fromJsonString(StructSchema, value);
    case VALUE_FULL_NAME:
      return fromJsonString(ValueSchema, value);
    default:
      return null;
  }
}

function populateMapField(
  rm: ReflectMessage,
  field: DescField & { fieldKind: "map" },
  keyStr: string,
  valStr: string,
): void {
  const parsedKey = parseScalar(field.mapKey, keyStr);
  const mp = rm.get(field) as ReflectMap;
  if (field.mapKind === "scalar") {
    mp.set(parsedKey, parseScalar(field.scalar, valStr));
  } else if (field.mapKind === "enum") {
    mp.set(parsedKey, parseEnum(field.enum, valStr));
  } else {
    const sub = decodeWellKnownMessage(field.message, valStr);
    if (!sub) {
      throw new Error(`unsupported map value message type: ${field.message.typeName}`);
    }
    mp.set(parsedKey, reflect(field.message, sub));
  }
}

function populateFieldValues(rootRm: ReflectMessage, fieldPath: string[], values: string[]): void {
  if (fieldPath.length === 0 || values.length === 0) {
    return;
  }

  let curRm = rootRm;
  let field: DescField | undefined;

  for (let idx = 0; idx < fieldPath.length; idx++) {
    const part = fieldPath[idx];
    field = lookupField(curRm.desc, part);
    if (!field) {
      // Silently ignore unknown query keys matching go-kratos proto_decode.go
      return;
    }

    if (field.fieldKind === "map") {
      const parsedMap = parseUrlQueryMapKey(part);
      let mapKey: string;
      if (parsedMap !== null) {
        mapKey = parsedMap[1];
      } else if (idx + 1 < fieldPath.length) {
        mapKey = fieldPath.slice(idx + 1).join(".");
      } else {
        throw new Error(`invalid formatting for map key: ${JSON.stringify(fieldPath.join("."))}`);
      }
      populateMapField(curRm, field, mapKey, values[values.length - 1]);
      return;
    }

    if (idx === fieldPath.length - 1) {
      break;
    }

    if (field.fieldKind !== "message") {
      throw new Error(`invalid path: ${JSON.stringify(part)} is not a singular message`);
    }
    let nextRm: ReflectMessage;
    if (curRm.isSet(field)) {
      nextRm = curRm.get(field) as ReflectMessage;
    } else {
      nextRm = reflect(field.message, create(field.message));
      curRm.set(field, nextRm);
    }
    curRm = nextRm;
  }

  if (!field) {
    return;
  }

  if (field.fieldKind === "list") {
    const list = curRm.get(field) as ReflectList;
    list.clear();
    for (const v of values) {
      if (field.listKind === "scalar") {
        list.add(parseScalar(field.scalar, v));
      } else if (field.listKind === "enum") {
        list.add(parseEnum(field.enum, v));
      } else {
        const sub = decodeWellKnownMessage(field.message, v);
        if (!sub) {
          throw new Error(`unsupported repeated message type: ${field.message.typeName}`);
        }
        list.add(reflect(field.message, sub));
      }
    }
    return;
  }

  if (values.length > 1) {
    throw new Error(`too many values for field ${JSON.stringify(field.name)}: ${values.join(", ")}`);
  }

  const rawVal = values[0];
  if (rawVal === "") {
    return;
  }

  if (field.fieldKind === "message") {
    const sub = decodeWellKnownMessage(field.message, rawVal);
    if (!sub) {
      throw new Error(`unsupported message type: ${field.message.typeName}`);
    }
    curRm.set(field, reflect(field.message, sub));
    return;
  }

  if (field.fieldKind === "enum") {
    curRm.set(field, parseEnum(field.enum, rawVal));
    return;
  }

  if (field.fieldKind === "scalar") {
    curRm.set(field, parseScalar(field.scalar, rawVal));
  }
}

export type QueryValuesInput =
  | URLSearchParams
  | Record<string, string | readonly string[]>
  | Iterable<readonly [string, string]>;

function normalizeQueryValues(input: QueryValuesInput): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  if (input instanceof URLSearchParams) {
    for (const [k, v] of input.entries()) {
      (out[k] ?? (out[k] = [])).push(v);
    }
    return out;
  }
  if (Symbol.iterator in Object(input)) {
    for (const [k, v] of input as Iterable<readonly [string, string]>) {
      (out[k] ?? (out[k] = [])).push(v);
    }
    return out;
  }
  for (const [k, v] of Object.entries(input)) {
    if (typeof v === "string") {
      out[k] = [v];
    } else if (Array.isArray(v)) {
      out[k] = [...v];
    }
  }
  return out;
}

/**
 * Decode URL query/path values into an existing `@bufbuild/protobuf` v2 message in-place,
 * leaving unspecified fields untouched (enabling Body -> Query -> Path Vars precedence).
 */
export function decodeValuesInto(
  target: Message,
  schema: DescMessage,
  values: QueryValuesInput,
): void {
  const normalized = normalizeQueryValues(values);
  const rm = reflect(schema, target);
  for (const [rawKey, vals] of Object.entries(normalized)) {
    if (vals.length === 0) {
      continue;
    }
    populateFieldValues(rm, rawKey.split("."), vals);
  }
}

/**
 * Decode URL query/path values into a `@bufbuild/protobuf` v2 message (or plain record if no schema).
 */
export function decodeValues<T = Record<string, string | string[]>>(
  values: QueryValuesInput,
  schema?: DescMessage,
): T {
  const normalized = normalizeQueryValues(values);
  if (!schema) {
    const out: Record<string, string | string[]> = {};
    for (const [k, vals] of Object.entries(normalized)) {
      out[k] = vals.length === 1 ? vals[0] : vals;
    }
    return out as T;
  }
  const msg = create(schema);
  decodeValuesInto(msg, schema, normalized);
  return msg as T;
}

/**
 * URL-encoded form codec (`application/x-www-form-urlencoded` / `form`).
 */
export class FormCodec implements Codec {
  readonly name: string;

  constructor(name = FORM_CONTENT_SUBTYPE) {
    this.name = name;
  }

  marshal(value: unknown, schema?: DescMessage): Uint8Array {
    const vals = encodeValues(value, schema);
    const params = new URLSearchParams();
    for (const [k, list] of Object.entries(vals)) {
      for (const item of list) {
        params.append(k, item);
      }
    }
    return textEncoder.encode(params.toString());
  }

  unmarshal<T = unknown>(data: Uint8Array, schema?: DescMessage): T {
    const params = data.byteLength > 0 ? new URLSearchParams(textDecoder.decode(data)) : new URLSearchParams();
    return decodeValues<T>(params, schema);
  }
}
