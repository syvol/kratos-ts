import type { DescMessage } from "@bufbuild/protobuf";
import { Metadata, type MetadataInit } from "../../metadata/index.js";
import type { NodeFilter } from "../../selector/base.js";
import { Header, type HeaderInitInput } from "../index.js";

export const CONTENT_TYPE_JSON = "application/json";
export const SCHEME_DISCOVERY = "discovery";
export const SCHEME_KUBERNETES = "kubernetes";
export const SCHEME_HTTP = "http";
export const SCHEME_HTTPS = "https";

const DISCOVERY_URI_RE = /^([a-zA-Z][a-zA-Z0-9+.-]*):\/\/(.*)$/;

export function isDiscoveryScheme(scheme: string): boolean {
  return scheme === SCHEME_DISCOVERY || scheme === SCHEME_KUBERNETES;
}

/**
 * Parse a `kubernetes://...` or `discovery:///...` endpoint URI without going through WHATWG `new URL`
 * (which rejects non-numeric named ports like `kubernetes://order-service.prod:grpc`).
 *
 * `kubernetes://` strictly uses two-slash form (`kubernetes://<service>[.<namespace>][:<port>]`).
 */
export function parseDiscoveryEndpoint(
  rawEndpoint: string,
): { scheme: string; target: string } | null {
  const raw = rawEndpoint.trim();
  const m = DISCOVERY_URI_RE.exec(raw);
  if (!m) {
    return null;
  }
  const scheme = m[1].toLowerCase();
  if (!isDiscoveryScheme(scheme)) {
    return null;
  }
  const rest = m[2];
  if (scheme === SCHEME_KUBERNETES) {
    if (rest.startsWith("/") || !rest.trim()) {
      throw new Error(
        `Invalid kubernetes:// endpoint ${JSON.stringify(rawEndpoint)}: expected 'kubernetes://<service>[.<namespace>][:<port>]'`,
      );
    }
    return { scheme, target: rest.trim() };
  }
  const target = (rest.startsWith("/") ? rest.slice(1) : rest).trim();
  if (!target) {
    throw new Error(
      `Invalid ${scheme}:// endpoint ${JSON.stringify(rawEndpoint)}: missing service target`,
    );
  }
  return { scheme, target };
}

/**
 * Mutable per-call configuration populated by CallOptions / HTTPCallOptions.
 */
export interface CallInfo {
  contentType: string;
  contentTypeSet: boolean;
  accept: string;
  operation: string;
  pathTemplate: string;
  requestHeaders: Header;
  responseHeadersOut?: Header;
  onResponseHeaders?: (headers: Header) => void;
  timeoutMs?: number;
  signal?: AbortSignal;
  nodeFilters: NodeFilter[];
  metadata?: Metadata;
  requestSchema?: DescMessage;
}

export function defaultCallInfo(path: string): CallInfo {
  return {
    contentType: CONTENT_TYPE_JSON,
    contentTypeSet: false,
    accept: "",
    operation: path,
    pathTemplate: path,
    requestHeaders: new Header(),
    nodeFilters: [],
  };
}

/**
 * Per-call HTTP CallOption interface matching go-kratos/transport/http/calloption.go.
 */
export interface CallOption {
  readonly __kratosCallOption: true;
  before?(info: CallInfo): void;
  after?(info: CallInfo, response: Response | null): void;
}

/**
 * Ergonomic TypeScript options object accepted by HTTP Client and generated HTTP clients.
 */
export interface HTTPCallOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
  headers?: HeaderInitInput;
  metadata?: MetadataInit;
  nodeFilters?: readonly NodeFilter[];
  contentType?: string;
  accept?: string;
  operation?: string;
  pathTemplate?: string;
  headerOut?: Header;
  onResponseHeaders?: (headers: Header) => void;
  requestSchema?: DescMessage;
}

export type HTTPCallOptionInput = CallOption | HTTPCallOptions | undefined;

export function isCallOption(v: unknown): v is CallOption {
  return typeof v === "object" && v !== null && "__kratosCallOption" in v;
}

function makeCallOption(
  hooks: {
    before?: (info: CallInfo) => void;
    after?: (info: CallInfo, response: Response | null) => void;
  },
): CallOption {
  return {
    __kratosCallOption: true,
    ...hooks,
  };
}

export function contentType(ct: string): CallOption {
  return makeCallOption({
    before(info) {
      info.contentType = ct;
      info.contentTypeSet = true;
    },
  });
}

export function accept(ct: string): CallOption {
  return makeCallOption({
    before(info) {
      info.accept = ct;
    },
  });
}

export function operation(op: string): CallOption {
  return makeCallOption({
    before(info) {
      info.operation = op;
    },
  });
}

export function pathTemplate(pattern: string): CallOption {
  return makeCallOption({
    before(info) {
      info.pathTemplate = pattern;
    },
  });
}

export function headerOut(header: Header): CallOption {
  return makeCallOption({
    before(info) {
      for (const [k, vals] of header.entries()) {
        for (const v of vals) {
          info.requestHeaders.add(k, v);
        }
      }
      info.responseHeadersOut = header;
    },
    after(_info, res) {
      if (res !== null) {
        header.clear();
        res.headers.forEach((v, k) => {
          header.add(k, v);
        });
      }
    },
  });
}

export function requestHeaders(headers: HeaderInitInput): CallOption {
  const hdr = headers instanceof Header ? headers : new Header(headers);
  return makeCallOption({
    before(info) {
      for (const [k, vals] of hdr.entries()) {
        for (const v of vals) {
          info.requestHeaders.add(k, v);
        }
      }
    },
  });
}

export function timeout(ms: number): CallOption {
  return makeCallOption({
    before(info) {
      info.timeoutMs = ms;
    },
  });
}

export function withCallNodeFilters(...filters: NodeFilter[]): CallOption {
  return makeCallOption({
    before(info) {
      info.nodeFilters.push(...filters);
    },
  });
}

export function withCallMetadata(md: MetadataInit): CallOption {
  const extra = md instanceof Metadata ? md : new Metadata(md);
  return makeCallOption({
    before(info) {
      if (!info.metadata) {
        info.metadata = extra.clone();
      } else {
        for (const [k, vals] of extra.entries()) {
          for (const v of vals) {
            info.metadata.add(k, v);
          }
        }
      }
    },
  });
}

export function requestSchema(schema: DescMessage): CallOption {
  return makeCallOption({
    before(info) {
      info.requestSchema = schema;
    },
  });
}

/**
 * Normalize a mixed list of `CallOption` and plain `HTTPCallOptions` objects into `CallOption[]`.
 */
export function normalizeCallOptions(inputs: readonly HTTPCallOptionInput[]): CallOption[] {
  const out: CallOption[] = [];
  for (const item of inputs) {
    if (!item) {
      continue;
    }
    if (isCallOption(item)) {
      out.push(item);
      continue;
    }
    const opts = item;
    if (opts.contentType !== undefined) {
      out.push(contentType(opts.contentType));
    }
    if (opts.accept !== undefined) {
      out.push(accept(opts.accept));
    }
    if (opts.operation !== undefined) {
      out.push(operation(opts.operation));
    }
    if (opts.pathTemplate !== undefined) {
      out.push(pathTemplate(opts.pathTemplate));
    }
    if (opts.timeoutMs !== undefined) {
      out.push(timeout(opts.timeoutMs));
    }
    if (opts.signal !== undefined) {
      const sig = opts.signal;
      out.push(
        makeCallOption({
          before(info) {
            info.signal = sig;
          },
        }),
      );
    }
    if (opts.headers !== undefined) {
      out.push(requestHeaders(opts.headers));
    }
    if (opts.metadata !== undefined) {
      out.push(withCallMetadata(opts.metadata));
    }
    if (opts.nodeFilters && opts.nodeFilters.length > 0) {
      out.push(withCallNodeFilters(...opts.nodeFilters));
    }
    if (opts.headerOut !== undefined) {
      out.push(headerOut(opts.headerOut));
    }
    if (opts.onResponseHeaders !== undefined) {
      const cb = opts.onResponseHeaders;
      out.push(
        makeCallOption({
          before(info) {
            info.onResponseHeaders = cb;
          },
          after(_info, res) {
            if (res !== null) {
              cb(Header.fromHeaders(res.headers));
            }
          },
        }),
      );
    }
    if (opts.requestSchema !== undefined) {
      out.push(requestSchema(opts.requestSchema));
    }
  }
  return out;
}

// PascalCase aliases matching go-kratos / kratos-py
export const ContentType = contentType;
export const Accept = accept;
export const Operation = operation;
export const PathTemplate = pathTemplate;
export const HeaderOut = headerOut;
export const RequestHeaders = requestHeaders;
export const Timeout = timeout;
export const WithCallNodeFilters = withCallNodeFilters;
export const WithCallMetadata = withCallMetadata;
export const RequestSchema = requestSchema;
