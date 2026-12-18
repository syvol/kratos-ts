import { registerCodec } from "./base.js";
import { FORM_CONTENT_SUBTYPE, FORM_NAME, FormCodec } from "./form.js";
import { JSONCodec } from "./json.js";
import { ProtoCodec } from "./proto.js";
import { ProtoJSONCodec } from "./protojson.js";

// Register built-in codecs on import matching go-kratos & kratos-py.
registerCodec(new JSONCodec());
registerCodec(new ProtoJSONCodec());
registerCodec(new ProtoCodec());
registerCodec(new FormCodec(FORM_CONTENT_SUBTYPE));
registerCodec(new FormCodec(FORM_NAME));

export {
  type Codec,
  registerCodec,
  getCodec,
  contentSubtype,
  registerSchema,
  lookupSchema,
  resolveSchema,
} from "./base.js";

export { JSON_NAME, JSONCodec } from "./json.js";
export { PROTOJSON_NAME, ProtoJSONCodec, type ProtoJSONCodecOptions } from "./protojson.js";
export { PROTO_NAME, ProtoCodec } from "./proto.js";
export {
  FORM_CONTENT_SUBTYPE,
  FORM_NAME,
  FormCodec,
  jsonCamelCase,
  jsonSnakeCase,
  encodeValues,
  encodeValuesWithAliases,
  encodeFieldMask,
  decodeValues,
  decodeValuesInto,
  type EncodedValuesResult,
  type QueryValuesInput,
} from "./form.js";
