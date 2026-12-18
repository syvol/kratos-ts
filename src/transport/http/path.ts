import type { DescMessage } from "@bufbuild/protobuf";
import {
  encodeFieldMask,
  encodeValuesWithAliases,
  jsonCamelCase,
} from "../../encoding/form.js";

export const PATH_TEMPLATE_PARAM_RE = /\{([.\w]+)(=[^{}]*)?\}/g;

// Safe characters in URL path segments (preserves '/' for wildcard resource names like books/*
// and matches go-kratos path_test.go + kratos-py _PATH_PARAM_SAFE)
const PATH_PARAM_SAFE = new Set<number>(
  Array.from("/:@-._~!$&'()*+,;=", (ch) => ch.charCodeAt(0)),
);

const utf8Encoder = new TextEncoder();

function encodePathParam(value: string): string {
  const bytes = utf8Encoder.encode(value);
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i];
    const isAlphaNum =
      (b >= 0x41 && b <= 0x5a) ||
      (b >= 0x61 && b <= 0x7a) ||
      (b >= 0x30 && b <= 0x39);
    if (isAlphaNum || PATH_PARAM_SAFE.has(b)) {
      out += String.fromCharCode(b);
    } else {
      out += "%" + b.toString(16).toUpperCase().padStart(2, "0");
    }
  }
  return out;
}

function omitQueryParams(
  values: Record<string, string[]>,
  aliases: Map<string, string>,
  fields: readonly string[],
): void {
  const expanded = new Set<string>();
  for (const field of fields) {
    if (!field) {
      continue;
    }
    expanded.add(field);
    const aliased = aliases.get(field);
    if (aliased) {
      expanded.add(aliased);
    }
    const camel = field
      .split(".")
      .map((seg) => jsonCamelCase(seg))
      .join(".");
    expanded.add(camel);
  }

  for (const field of expanded) {
    delete values[field];
    const prefix = `${field}.`;
    const mapPrefix = `${field}[`;
    for (const key of Object.keys(values)) {
      if (key.startsWith(prefix) || key.startsWith(mapPrefix)) {
        delete values[key];
      }
    }
  }
}

export interface BuildPathOptions {
  schema?: DescMessage;
  queryParams?: boolean;
  omitFields?: readonly string[];
}

/**
 * Build an HTTP request path (+ optional query string) from `pathTemplate` and `msg`,
 * matching go-kratos/transport/http/path.go and kratos-py/src/kratos/transport/http/path.py.
 */
export function buildPath(
  pathTemplate: string,
  msg: unknown,
  options?: BuildPathOptions,
): string {
  if (msg == null) {
    return pathTemplate;
  }

  const { values: encoded, aliases } = encodeValuesWithAliases(msg, options?.schema);
  const pathParams = new Set<string>();
  let path = pathTemplate;

  if (pathTemplate.includes("{")) {
    path = pathTemplate.replace(PATH_TEMPLATE_PARAM_RE, (_match, key: string) => {
      pathParams.add(key);
      let vals = encoded[key];
      if (!vals) {
        const aliased = aliases.get(key);
        if (aliased) {
          pathParams.add(aliased);
          vals = encoded[aliased];
        } else {
          const camelKey = key
            .split(".")
            .map((seg) => jsonCamelCase(seg))
            .join(".");
          if (camelKey !== key && encoded[camelKey]) {
            pathParams.add(camelKey);
            vals = encoded[camelKey];
          }
        }
      }
      const rawVal = vals && vals.length > 0 ? vals[0] : "";
      return encodePathParam(rawVal);
    });
  }

  if (!options?.queryParams) {
    const fmQuery = encodeFieldMask(msg, options?.schema);
    if (fmQuery) {
      return `${path}?${fmQuery}`;
    }
    return path;
  }

  if (Object.keys(encoded).length > 0) {
    for (const key of pathParams) {
      delete encoded[key];
    }
    if (options.omitFields && options.omitFields.length > 0) {
      omitQueryParams(encoded, aliases, options.omitFields);
    }
    const params = new URLSearchParams();
    for (const [k, vals] of Object.entries(encoded)) {
      for (const v of vals) {
        params.append(k, v);
      }
    }
    const qs = params.toString();
    if (qs) {
      return `${path}?${qs}`;
    }
  }
  return path;
}
