import {
  getOption,
  hasOption,
  type DescField,
  type DescFile,
  type DescMessage,
  type DescMethod,
  type DescService,
} from "@bufbuild/protobuf";
import { createEcmaScriptPlugin, type GeneratedFile, type ImportSymbol, type Schema } from "@bufbuild/protoplugin";
import { http as httpRuleExt } from "../gen/google/api/annotations_pb.js";
import type { HttpRule } from "../gen/google/api/http_pb.js";

const HTTP_BODY_TYPE_NAME = "google.api.HttpBody";
const PATH_VAR_RE = /\{([a-zA-Z0-9_.\s]*)=?([^{}]*)\}/g;

export interface HttpPluginOptions {
  omitempty: boolean;
  omitemptyPrefix: string;
}

function toSnakeUpper(name: string): string {
  return name
    .replace(/(.)([A-Z][a-z]+)/g, "$1_$2")
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .toUpperCase();
}

function findFieldByProtoName(msg: DescMessage, name: string): DescField | undefined {
  return msg.fields.find((fd) => fd.name === name);
}

function isSingularMessageField(fd: DescField): fd is DescField & { fieldKind: "message" } {
  return fd.fieldKind === "message";
}

function isHttpBodyMessage(msg: DescMessage): boolean {
  return msg.typeName === HTTP_BODY_TYPE_NAME;
}

function isHttpBodyField(fd: DescField): boolean {
  return isSingularMessageField(fd) && isHttpBodyMessage(fd.message);
}

function extractRuleMethodAndPath(
  rule: HttpRule,
  serviceFullName: string,
  methodName: string,
  omitemptyPrefix: string,
): [string, string] {
  let httpMethod = "POST";
  let path = "";
  switch (rule.pattern.case) {
    case "get":
      httpMethod = "GET";
      path = rule.pattern.value;
      break;
    case "put":
      httpMethod = "PUT";
      path = rule.pattern.value;
      break;
    case "post":
      httpMethod = "POST";
      path = rule.pattern.value;
      break;
    case "delete":
      httpMethod = "DELETE";
      path = rule.pattern.value;
      break;
    case "patch":
      httpMethod = "PATCH";
      path = rule.pattern.value;
      break;
    case "custom":
      httpMethod = rule.pattern.value.kind ? rule.pattern.value.kind.toUpperCase() : "POST";
      path = rule.pattern.value.path;
      break;
  }
  if (!path) {
    path = `${omitemptyPrefix}/${serviceFullName}/${methodName}`;
  }
  return [httpMethod, path];
}

function validatePathVars(path: string, inputMsg: DescMessage): void {
  PATH_VAR_RE.lastIndex = 0;
  for (const match of path.matchAll(PATH_VAR_RE)) {
    const varPath = match[1].trim();
    if (!varPath) {
      continue;
    }
    let currentMsg: DescMessage = inputMsg;
    const segments = varPath.split(".");
    for (let i = 0; i < segments.length; i++) {
      let seg = segments[i].trim();
      if (!seg) {
        continue;
      }
      if (seg.includes(":")) {
        seg = seg.split(":")[0];
      }
      const fd =
        findFieldByProtoName(currentMsg, seg) ??
        currentMsg.fields.find((field) => field.jsonName === seg);
      if (!fd) {
        throw new Error(
          `The corresponding field '${varPath}' declaration in message '${inputMsg.typeName}' could not be found in '${path}'`,
        );
      }
      if (i < segments.length - 1) {
        if (fd.fieldKind !== "message") {
          throw new Error(
            `Path segment '${seg}' in '${varPath}' is not a singular message on '${currentMsg.typeName}' for '${path}'`,
          );
        }
        currentMsg = fd.message;
      }
    }
  }
}

interface MethodSpec {
  method: DescMethod;
  serviceType: string;
  bindingIndex: number;
  operationConst: string;
  operationAlias: string;
  operationValue: string;
  httpMethod: string;
  pathTemplate: string;
  hasVars: boolean;
  hasBody: boolean;
  bodyField: string;
  bodyLocalName: string;
  bodyQueryName: string;
  bodyMessage: boolean;
  bodySchema?: DescMessage;
  bodyHttpBody: boolean;
  responseBodyField?: DescField;
  responseBodyHttpBody: boolean;
  replyHttpBody: boolean;
  clientStreaming: boolean;
  serverStreaming: boolean;
}

function buildMethodSpec(
  service: DescService,
  method: DescMethod,
  bindingIndex: number,
  httpMethod: string,
  path: string,
  body: string,
  responseBody: string,
): MethodSpec {
  validatePathVars(path, method.input);

  let hasBody = false;
  let bodyField = "";
  let bodyLocalName = "";
  let bodyQueryName = "";
  let bodyMessage = false;
  let bodySchema: DescMessage | undefined;
  let bodyHttpBody = false;

  if (body === "*") {
    hasBody = true;
    bodyField = "*";
    bodySchema = method.input;
    bodyHttpBody = isHttpBodyMessage(method.input);
  } else if (body) {
    const fd = findFieldByProtoName(method.input, body);
    if (!fd) {
      throw new Error(
        `body field '${body}' not found on request message '${method.input.typeName}' for '${path}'`,
      );
    }
    hasBody = true;
    bodyField = fd.name;
    bodyLocalName = fd.localName;
    bodyQueryName = fd.jsonName || fd.name;
    bodyHttpBody = isHttpBodyField(fd);
    if (isSingularMessageField(fd)) {
      bodyMessage = true;
      bodySchema = fd.message;
    }
  }

  let responseBodyField: DescField | undefined;
  let responseBodyHttpBody = false;
  if (responseBody && responseBody !== "*") {
    const rfd = findFieldByProtoName(method.output, responseBody);
    if (!rfd) {
      throw new Error(
        `response_body field '${responseBody}' not found on reply message '${method.output.typeName}' for '${path}'`,
      );
    }
    responseBodyField = rfd;
    responseBodyHttpBody = isHttpBodyField(rfd);
  }

  const svcUpper = toSnakeUpper(service.name);
  const methodUpper = toSnakeUpper(method.name);
  return {
    method,
    serviceType: service.name,
    bindingIndex,
    operationConst: `OPERATION_${svcUpper}_${methodUpper}`,
    operationAlias: `Operation${service.name}${method.name}`,
    operationValue: `/${service.typeName}/${method.name}`,
    httpMethod,
    pathTemplate: path,
    hasVars: path.includes("{"),
    hasBody,
    bodyField,
    bodyLocalName,
    bodyQueryName,
    bodyMessage,
    bodySchema,
    bodyHttpBody,
    responseBodyField,
    responseBodyHttpBody,
    replyHttpBody: isHttpBodyMessage(method.output),
    clientStreaming:
      method.methodKind === "client_streaming" || method.methodKind === "bidi_streaming",
    serverStreaming:
      method.methodKind === "server_streaming" || method.methodKind === "bidi_streaming",
  };
}

function collectServiceMethods(
  service: DescService,
  options: HttpPluginOptions,
): { serverRoutes: MethodSpec[]; clientMethods: MethodSpec[] } {
  const serverRoutes: MethodSpec[] = [];
  const clientMethods: MethodSpec[] = [];

  for (const m of service.methods) {
    if (hasOption(m, httpRuleExt)) {
      const rule = getOption(m, httpRuleExt);
      let bindIdx = 0;
      for (const bind of rule.additionalBindings) {
        const [bMethod, bPath] = extractRuleMethodAndPath(
          bind,
          service.typeName,
          m.name,
          options.omitemptyPrefix,
        );
        serverRoutes.push(
          buildMethodSpec(service, m, bindIdx, bMethod, bPath, bind.body, bind.responseBody),
        );
        bindIdx += 1;
      }

      const [httpMethod, path] = extractRuleMethodAndPath(
        rule,
        service.typeName,
        m.name,
        options.omitemptyPrefix,
      );
      const primary = buildMethodSpec(
        service,
        m,
        bindIdx,
        httpMethod,
        path,
        rule.body,
        rule.responseBody,
      );
      serverRoutes.push(primary);
      clientMethods.push(primary);
    } else if (!options.omitempty && m.methodKind === "unary") {
      const defaultPath = `${options.omitemptyPrefix}/${service.typeName}/${m.name}`;
      const spec = buildMethodSpec(service, m, 0, "POST", defaultPath, "*", "");
      serverRoutes.push(spec);
      clientMethods.push(spec);
    }
  }

  return { serverRoutes, clientMethods };
}

function importMsgSchema(f: GeneratedFile, msg: DescMessage): ImportSymbol {
  if (isHttpBodyMessage(msg)) {
    return f.import("HttpBodySchema", "kratos-ts/transport/http");
  }
  return f.importSchema(msg);
}

function importMsgShape(f: GeneratedFile, msg: DescMessage): ImportSymbol {
  if (isHttpBodyMessage(msg)) {
    return f.import("HttpBody", "kratos-ts/transport/http", true);
  }
  return f.importShape(msg);
}

function generateHttpFile(schema: Schema<HttpPluginOptions>, file: DescFile): void {
  if (file.services.length === 0) {
    return;
  }

  const serviceSpecs: Array<{
    service: DescService;
    serverRoutes: MethodSpec[];
    clientMethods: MethodSpec[];
  }> = [];

  for (const svc of file.services) {
    const { serverRoutes, clientMethods } = collectServiceMethods(svc, schema.options);
    if (serverRoutes.length > 0 || clientMethods.length > 0) {
      serviceSpecs.push({ service: svc, serverRoutes, clientMethods });
    }
  }
  if (serviceSpecs.length === 0) {
    return;
  }

  const f = schema.generateFile(`${file.name}_http_pb.ts`);
  f.preamble(file);

  const createFn = f.import("create", "@bufbuild/protobuf");
  const isMessageFn = f.import("isMessage", "@bufbuild/protobuf");
  const MessageInitShapeType = f.import("MessageInitShape", "@bufbuild/protobuf", true);

  const newErrorFn = f.import("newError", "kratos-ts/errors");

  const ClientType = f.import("Client", "kratos-ts/transport/http", true);
  const ServerType = f.import("Server", "kratos-ts/transport/http", true);
  const ContextType = f.import("Context", "kratos-ts/transport/http", true);
  const HTTPCallOptionInputType = f.import("HTTPCallOptionInput", "kratos-ts/transport/http", true);
  const acceptFn = f.import("accept", "kratos-ts/transport/http");
  const contentTypeFn = f.import("contentType", "kratos-ts/transport/http");
  const operationFn = f.import("operation", "kratos-ts/transport/http");
  const pathTemplateFn = f.import("pathTemplate", "kratos-ts/transport/http");
  const requestSchemaFn = f.import("requestSchema", "kratos-ts/transport/http");
  const buildPathFn = f.import("buildPath", "kratos-ts/transport/http");
  const bodyContentTypeFn = f.import("bodyContentType", "kratos-ts/transport/http");
  const SSEClientStreamType = f.import("SSEClientStream", "kratos-ts/transport/http", true);
  const SSEServerStreamType = f.import("SSEServerStream", "kratos-ts/transport/http", true);
  const WebSocketServerStreamType = f.import(
    "WebSocketServerStream",
    "kratos-ts/transport/http",
    true,
  );
  const LazyWebSocketClientStreamCls = f.import(
    "LazyWebSocketClientStream",
    "kratos-ts/transport/http",
  );
  const newSSEServerStreamFn = f.import("newSSEServerStream", "kratos-ts/transport/http");
  const newWebSocketServerStreamFn = f.import(
    "newWebSocketServerStream",
    "kratos-ts/transport/http",
  );
  const supportPkgConst = f.import("SUPPORT_PACKAGE_IS_VERSION_3", "kratos-ts/transport/http");

  f.print("const _SUPPORT_PACKAGE_IS_VERSION_3 = ", supportPkgConst, ";");
  f.print("void _SUPPORT_PACKAGE_IS_VERSION_3;");
  f.print();
  f.print(
    "function _resolveHandler<T extends (...args: never[]) => unknown>(srv: object, localName: string, pascalName: string): T {",
  );
  f.print("  const rec = srv as Record<string, unknown>;");
  f.print("  const fn = rec[localName] ?? rec[pascalName];");
  f.print('  if (typeof fn === "function") {');
  f.print("    return fn.bind(srv) as T;");
  f.print("  }");
  f.print(
    "  throw ",
    newErrorFn,
    '(501, "UNIMPLEMENTED", `HTTP service does not implement ${localName} or ${pascalName}`);',
  );
  f.print("}");
  f.print();

  for (const { service, serverRoutes, clientMethods } of serviceSpecs) {
    // 1. Operation constants
    for (const m of clientMethods) {
      f.print(f.export("const", m.operationConst), " = ", f.string(m.operationValue), ";");
      if (m.operationAlias !== m.operationConst) {
        f.print(f.export("const", m.operationAlias), " = ", m.operationConst, ";");
      }
    }
    f.print();

    // 2. HTTP Server interface
    const srvIfaceName = `${service.name}HTTPServer`;
    f.print(f.jsDoc(`Async Kratos HTTP server interface for ${service.typeName}.`));
    f.print(f.export("interface", srvIfaceName), " {");
    for (const m of clientMethods) {
      const reqShapeSym = importMsgShape(f, m.method.input);
      const repSchemaSym = importMsgSchema(f, m.method.output);
      const localName = m.method.localName;
      const pascalName = m.method.name;

      const emitMember = (name: string) => {
        if (m.clientStreaming && m.serverStreaming) {
          f.print(
            "  ",
            name,
            "?(stream: ",
            WebSocketServerStreamType,
            "<",
            reqShapeSym,
            ", ",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">> ): Promise<void> | void | AsyncIterable<",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">> ;",
          );
        } else if (m.clientStreaming) {
          f.print(
            "  ",
            name,
            "?(stream: ",
            WebSocketServerStreamType,
            "<",
            reqShapeSym,
            ", ",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">> ): Promise<",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            "> | void> | ",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            "> | void;",
          );
        } else if (m.serverStreaming) {
          f.print(
            "  ",
            name,
            "?(req: ",
            reqShapeSym,
            ", stream: ",
            SSEServerStreamType,
            "<",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">>): Promise<void> | void | AsyncIterable<",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">> ;",
          );
        } else {
          f.print(
            "  ",
            name,
            "?(req: ",
            reqShapeSym,
            "): Promise<",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">> | ",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">;",
          );
        }
      };

      emitMember(localName);
      if (pascalName !== localName) {
        emitMember(pascalName);
      }
    }
    f.print("}");
    f.print();

    // 3. HTTP Server registration function (including all additional_bindings)
    const regFnName = `register${service.name}HTTPServer`;
    const regAliasName = `Register${service.name}HTTPServer`;
    f.print(f.jsDoc(`Register ${service.typeName} HTTP routes onto server.`));
    f.print(
      f.export("function", regFnName),
      "(server: ",
      ServerType,
      ", srv: ",
      srvIfaceName,
      "): void {",
    );
    f.print('  const r = server.route("/");');

    for (const m of serverRoutes) {
      const reqSchemaSym = importMsgSchema(f, m.method.input);
      const reqShapeSym = importMsgShape(f, m.method.input);
      const repSchemaSym = importMsgSchema(f, m.method.output);
      const repShapeSym = importMsgShape(f, m.method.output);
      const localName = m.method.localName;
      const pascalName = m.method.name;

      f.print();
      if (m.clientStreaming) {
        f.print(
          '  r.handle("GET", ',
          f.string(m.pathTemplate),
          ", async (ctx: ",
          ContextType,
          ") => {",
        );
        f.print(
          "    const methodFn = _resolveHandler<(stream: ",
          WebSocketServerStreamType,
          "<",
          reqShapeSym,
          ", ",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>) => unknown>(srv, ",
          f.string(localName),
          ", ",
          f.string(pascalName),
          ");",
        );
        f.print(
          "    const stream = await ",
          newWebSocketServerStreamFn,
          "<",
          reqShapeSym,
          ", ",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>(ctx, ",
          reqSchemaSym,
          ", {",
        );
        f.print("      replySchema: ", repSchemaSym, ",");
        if (m.bodyMessage && m.bodySchema) {
          f.print("      bodyField: ", f.string(m.bodyField), ",");
          f.print("      bodyLocalName: ", f.string(m.bodyLocalName), ",");
          f.print("      bodySchema: ", importMsgSchema(f, m.bodySchema), ",");
        }
        f.print("    });");
        f.print("    ctx.setOperation(", m.operationConst, ");");
        f.print("    const h = ctx.middleware(async () => {");
        f.print("      const ret = await methodFn(stream);");
        if (!m.serverStreaming) {
          f.print("      if (ret !== undefined && ret !== null && !stream.sentAny) {");
          f.print(
            "        const normalized = ",
            isMessageFn,
            "(ret, ",
            repSchemaSym,
            ") ? ret : ",
            createFn,
            "(",
            repSchemaSym,
            ", ret as ",
            MessageInitShapeType,
            "<typeof ",
            repSchemaSym,
            ">);",
          );
          f.print("        await stream.sendAndClose(normalized);");
          f.print("      }");
        } else {
          f.print(
            '      if (ret !== undefined && ret !== null && typeof (ret as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function") {',
          );
          f.print("        for await (const item of ret as AsyncIterable<", MessageInitShapeType, "<typeof ", repSchemaSym, ">>) {");
          f.print("          await stream.send(item);");
          f.print("        }");
          f.print("      }");
        }
        f.print("      return undefined;");
        f.print("    });");
        f.print("    let streamErr: unknown = undefined;");
        f.print("    try {");
        f.print("      await h(null);");
        f.print("    } catch (err) {");
        f.print("      streamErr = err;");
        f.print("    }");
        f.print("    await stream.close(streamErr);");
        f.print("  }, { isStreaming: true });");
      } else if (m.serverStreaming) {
        f.print(
          "  r.handle(",
          f.string(m.httpMethod),
          ", ",
          f.string(m.pathTemplate),
          ", async (ctx: ",
          ContextType,
          ") => {",
        );
        f.print(
          "    const methodFn = _resolveHandler<(req: ",
          reqShapeSym,
          ", stream: ",
          SSEServerStreamType,
          "<",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>) => unknown>(srv, ",
          f.string(localName),
          ", ",
          f.string(pascalName),
          ");",
        );
        f.print("    const inMsg = ", createFn, "(", reqSchemaSym, ");");
        if (m.hasBody) {
          if (!m.bodyField || m.bodyField === "*") {
            f.print("    await ctx.bind(", reqSchemaSym, ", inMsg);");
          } else if ((m.bodyMessage || m.bodyHttpBody) && m.bodySchema) {
            f.print(
              "    (inMsg as Record<string, unknown>)[",
              f.string(m.bodyLocalName),
              "] = await ctx.bind(",
              importMsgSchema(f, m.bodySchema),
              ");",
            );
          } else {
            f.print(
              "    (inMsg as Record<string, unknown>)[",
              f.string(m.bodyLocalName),
              "] = await ctx.bind();",
            );
          }
        }
        if (!m.hasBody || m.bodyField !== "*") {
          f.print("    ctx.bindQuery(", reqSchemaSym, ", inMsg);");
        }
        if (m.hasVars) {
          f.print("    ctx.bindVars(", reqSchemaSym, ", inMsg);");
        }
        f.print(
          "    const stream = ",
          newSSEServerStreamFn,
          "<",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>(ctx, ",
          repSchemaSym,
          ");",
        );
        f.print("    ctx.setOperation(", m.operationConst, ");");
        f.print("    const h = ctx.middleware(async (req) => {");
        f.print("      const ret = methodFn(req as ", reqShapeSym, ", stream);");
        f.print(
          '      if (ret != null && typeof (ret as AsyncIterable<unknown>)[Symbol.asyncIterator] === "function") {',
        );
        f.print(
          "        for await (const item of ret as AsyncIterable<",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>) {",
        );
        f.print("          await stream.send(item);");
        f.print("        }");
        f.print("      } else {");
        f.print("        await ret;");
        f.print("      }");
        f.print("      return undefined;");
        f.print("    });");
        f.print("    let streamErr: unknown = undefined;");
        f.print("    try {");
        f.print("      await h(inMsg);");
        f.print("    } catch (err) {");
        f.print("      streamErr = err;");
        f.print("    }");
        f.print("    await stream.close(streamErr);");
        f.print("  }, { isStreaming: true });");
      } else {
        // Unary route
        f.print(
          "  r.handle(",
          f.string(m.httpMethod),
          ", ",
          f.string(m.pathTemplate),
          ", async (ctx: ",
          ContextType,
          ") => {",
        );
        f.print(
          "    const methodFn = _resolveHandler<(req: ",
          reqShapeSym,
          ") => Promise<",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">> | ",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">>(srv, ",
          f.string(localName),
          ", ",
          f.string(pascalName),
          ");",
        );
        f.print("    const inMsg = ", createFn, "(", reqSchemaSym, ");");
        if (m.hasBody) {
          if (!m.bodyField || m.bodyField === "*") {
            f.print("    await ctx.bind(", reqSchemaSym, ", inMsg);");
          } else if ((m.bodyMessage || m.bodyHttpBody) && m.bodySchema) {
            f.print(
              "    (inMsg as Record<string, unknown>)[",
              f.string(m.bodyLocalName),
              "] = await ctx.bind(",
              importMsgSchema(f, m.bodySchema),
              ");",
            );
          } else {
            f.print(
              "    (inMsg as Record<string, unknown>)[",
              f.string(m.bodyLocalName),
              "] = await ctx.bind();",
            );
          }
        }
        if (!m.hasBody || m.bodyField !== "*") {
          f.print("    ctx.bindQuery(", reqSchemaSym, ", inMsg);");
        }
        if (m.hasVars) {
          f.print("    ctx.bindVars(", reqSchemaSym, ", inMsg);");
        }
        f.print("    ctx.setOperation(", m.operationConst, ");");
        f.print("    const h = ctx.middleware(async (req) => methodFn(req as ", reqShapeSym, "));");
        f.print("    const rawOut = await h(inMsg);");
        f.print(
          "    const out: ",
          repShapeSym,
          " = ",
          isMessageFn,
          "(rawOut, ",
          repSchemaSym,
          ") ? rawOut : ",
          createFn,
          "(",
          repSchemaSym,
          ", rawOut as ",
          MessageInitShapeType,
          "<typeof ",
          repSchemaSym,
          ">);",
        );
        if (m.replyHttpBody) {
          f.print("    await ctx.blob(200, ", bodyContentTypeFn, "(out), out.data);");
        } else if (m.responseBodyHttpBody && m.responseBodyField) {
          const rf = m.responseBodyField.localName;
          f.print("    const bodyVal = out.", rf, ";");
          f.print(
            "    await ctx.blob(200, ",
            bodyContentTypeFn,
            "(bodyVal), bodyVal ? bodyVal.data : new Uint8Array(0));",
          );
        } else if (m.responseBodyField) {
          const rfd = m.responseBodyField;
          if (isSingularMessageField(rfd)) {
            f.print(
              "    await ctx.result(200, out.",
              rfd.localName,
              ", ",
              importMsgSchema(f, rfd.message),
              ");",
            );
          } else {
            f.print("    await ctx.result(200, out.", rfd.localName, ");");
          }
        } else {
          f.print("    await ctx.result(200, out, ", repSchemaSym, ");");
        }
        f.print("  });");
      }
    }

    f.print("}");
    f.print();
    f.print(f.export("const", regAliasName), " = ", regFnName, ";");
    f.print();

    // 4. HTTP Client class
    const clsName = `${service.name}HTTPClient`;
    f.print(f.jsDoc(`Async Kratos HTTP client for ${service.typeName}.`));
    f.print(f.export("class", clsName), " {");
    f.print("  private readonly cc: ", ClientType, ";");
    f.print();
    f.print("  constructor(client: ", ClientType, ") {");
    f.print("    this.cc = client;");
    f.print("  }");

    for (const m of clientMethods) {
      const reqSchemaSym = importMsgSchema(f, m.method.input);
      const repSchemaSym = importMsgSchema(f, m.method.output);
      const repShapeSym = importMsgShape(f, m.method.output);
      const localName = m.method.localName;
      const pascalName = m.method.name;

      f.print();
      if (m.clientStreaming) {
        f.print(
          "  ",
          localName,
          "(...opts: ",
          HTTPCallOptionInputType,
          "[]): ",
          LazyWebSocketClientStreamCls,
          "<",
          MessageInitShapeType,
          "<typeof ",
          reqSchemaSym,
          ">, ",
          repShapeSym,
          "> {",
        );
        f.print("    const pattern = ", f.string(m.pathTemplate), ";");
        f.print("    const callOpts: ", HTTPCallOptionInputType, "[] = [");
        f.print("      ", acceptFn, '("application/protojson"),');
        if (!m.bodyHttpBody) {
          f.print("      ", contentTypeFn, '("application/protojson"),');
        }
        f.print("      ", operationFn, "(", m.operationConst, "),");
        f.print("      ", pathTemplateFn, "(pattern),");
        f.print("      ...opts,");
        f.print("    ];");
        f.print(
          "    return new ",
          LazyWebSocketClientStreamCls,
          "<",
          MessageInitShapeType,
          "<typeof ",
          reqSchemaSym,
          ">, ",
          repShapeSym,
          ">(",
        );
        f.print("      this.cc,");
        f.print("      pattern,");
        f.print("      ", repSchemaSym, ",");
        f.print("      callOpts,");
        f.print("      {");
        f.print("        hasBody: ", m.hasBody, ",");
        f.print("        bodyField: ", f.string(m.bodyField), ",");
        f.print("        bodyLocalName: ", f.string(m.bodyLocalName), ",");
        f.print("        bodyQueryName: ", f.string(m.bodyQueryName), ",");
        f.print("        bodyMessage: ", m.bodyMessage, ",");
        f.print("        bodyHttpBody: ", m.bodyHttpBody, ",");
        f.print("        requestSchema: ", reqSchemaSym, ",");
        if (m.bodySchema) {
          f.print("        bodySchema: ", importMsgSchema(f, m.bodySchema), ",");
        }
        f.print("      },");
        f.print("    );");
        f.print("  }");

        if (pascalName !== localName) {
          f.print();
          f.print(
            "  ",
            pascalName,
            "(...opts: ",
            HTTPCallOptionInputType,
            "[]): ",
            LazyWebSocketClientStreamCls,
            "<",
            MessageInitShapeType,
            "<typeof ",
            reqSchemaSym,
            ">, ",
            repShapeSym,
            "> {",
          );
          f.print("    return this.", localName, "(...opts);");
          f.print("  }");
        }
      } else if (m.serverStreaming) {
        f.print(
          "  async ",
          localName,
          "(req: ",
          MessageInitShapeType,
          "<typeof ",
          reqSchemaSym,
          ">, ...opts: ",
          HTTPCallOptionInputType,
          "[]): Promise<",
          SSEClientStreamType,
          "<",
          repShapeSym,
          ">> {",
        );
        f.print(
          "    const msg = ",
          isMessageFn,
          "(req, ",
          reqSchemaSym,
          ") ? req : ",
          createFn,
          "(",
          reqSchemaSym,
          ", req);",
        );
        f.print("    const pattern = ", f.string(m.pathTemplate), ";");

        if (m.hasBody) {
          const isStar = !m.bodyField || m.bodyField === "*";
          if (isStar) {
            f.print("    const path = ", buildPathFn, "(pattern, msg, { schema: ", reqSchemaSym, " });");
          } else {
            f.print(
              "    const path = ",
              buildPathFn,
              "(pattern, msg, { schema: ",
              reqSchemaSym,
              ", queryParams: true, omitFields: [",
              f.string(m.bodyQueryName),
              "] });",
            );
          }
          const bodyExpr = isStar ? "msg" : `msg.${m.bodyLocalName}`;
          f.print("    const callOpts: ", HTTPCallOptionInputType, "[] = [");
          f.print("      ", acceptFn, '("text/event-stream"),');
          if (m.bodyHttpBody) {
            f.print("      ", contentTypeFn, "(", bodyContentTypeFn, "(", bodyExpr, ")),");
          } else {
            f.print("      ", contentTypeFn, '("application/protojson"),');
          }
          if (m.bodySchema) {
            f.print("      ", requestSchemaFn, "(", importMsgSchema(f, m.bodySchema), "),");
          }
          f.print("      ", operationFn, "(", m.operationConst, "),");
          f.print("      ", pathTemplateFn, "(pattern),");
          f.print("      ...opts,");
          f.print("    ];");
          f.print(
            "    return this.cc.serverSentEvent<",
            repShapeSym,
            ">(",
            f.string(m.httpMethod),
            ", path, ",
            bodyExpr,
            ", ",
            repSchemaSym,
            ", ...callOpts);",
          );
        } else {
          f.print(
            "    const path = ",
            buildPathFn,
            "(pattern, msg, { schema: ",
            reqSchemaSym,
            ", queryParams: true });",
          );
          f.print("    const callOpts: ", HTTPCallOptionInputType, "[] = [");
          f.print("      ", acceptFn, '("text/event-stream"),');
          f.print("      ", contentTypeFn, '("application/protojson"),');
          f.print("      ", operationFn, "(", m.operationConst, "),");
          f.print("      ", pathTemplateFn, "(pattern),");
          f.print("      ...opts,");
          f.print("    ];");
          f.print(
            "    return this.cc.serverSentEvent<",
            repShapeSym,
            ">(",
            f.string(m.httpMethod),
            ", path, null, ",
            repSchemaSym,
            ", ...callOpts);",
          );
        }
        f.print("  }");

        if (pascalName !== localName) {
          f.print();
          f.print(
            "  ",
            pascalName,
            "(req: ",
            MessageInitShapeType,
            "<typeof ",
            reqSchemaSym,
            ">, ...opts: ",
            HTTPCallOptionInputType,
            "[]): Promise<",
            SSEClientStreamType,
            "<",
            repShapeSym,
            ">> {",
          );
          f.print("    return this.", localName, "(req, ...opts);");
          f.print("  }");
        }
      } else {
        // Unary RPC
        f.print(
          "  async ",
          localName,
          "(req: ",
          MessageInitShapeType,
          "<typeof ",
          reqSchemaSym,
          ">, ...opts: ",
          HTTPCallOptionInputType,
          "[]): Promise<",
          repShapeSym,
          "> {",
        );
        f.print(
          "    const msg = ",
          isMessageFn,
          "(req, ",
          reqSchemaSym,
          ") ? req : ",
          createFn,
          "(",
          reqSchemaSym,
          ", req);",
        );
        f.print("    const pattern = ", f.string(m.pathTemplate), ";");

        let bodyExpr = "null";
        if (m.hasBody) {
          const isStar = !m.bodyField || m.bodyField === "*";
          if (isStar) {
            f.print("    const path = ", buildPathFn, "(pattern, msg, { schema: ", reqSchemaSym, " });");
            bodyExpr = "msg";
          } else {
            f.print(
              "    const path = ",
              buildPathFn,
              "(pattern, msg, { schema: ",
              reqSchemaSym,
              ", queryParams: true, omitFields: [",
              f.string(m.bodyQueryName),
              "] });",
            );
            bodyExpr = `msg.${m.bodyLocalName}`;
          }
          f.print("    const callOpts: ", HTTPCallOptionInputType, "[] = [");
          f.print("      ", acceptFn, '("application/protojson"),');
          if (m.bodyHttpBody) {
            f.print("      ", contentTypeFn, "(", bodyContentTypeFn, "(", bodyExpr, ")),");
          } else {
            f.print("      ", contentTypeFn, '("application/protojson"),');
          }
          if (m.bodySchema) {
            f.print("      ", requestSchemaFn, "(", importMsgSchema(f, m.bodySchema), "),");
          }
          f.print("      ", operationFn, "(", m.operationConst, "),");
          f.print("      ", pathTemplateFn, "(pattern),");
          f.print("      ...opts,");
          f.print("    ];");
        } else {
          f.print(
            "    const path = ",
            buildPathFn,
            "(pattern, msg, { schema: ",
            reqSchemaSym,
            ", queryParams: true });",
          );
          f.print("    const callOpts: ", HTTPCallOptionInputType, "[] = [");
          f.print("      ", acceptFn, '("application/protojson"),');
          f.print("      ", operationFn, "(", m.operationConst, "),");
          f.print("      ", pathTemplateFn, "(pattern),");
          f.print("      ...opts,");
          f.print("    ];");
        }

        if (m.responseBodyField) {
          const rfd = m.responseBodyField;
          if (isSingularMessageField(rfd)) {
            const subSchemaSym = importMsgSchema(f, rfd.message);
            const subShapeSym = importMsgShape(f, rfd.message);
            f.print(
              "    const sub = await this.cc.invoke<",
              subShapeSym,
              ">(",
              f.string(m.httpMethod),
              ", path, ",
              bodyExpr,
              ", ",
              subSchemaSym,
              ", ...callOpts);",
            );
            f.print(
              "    return ",
              createFn,
              "(",
              repSchemaSym,
              ", { ",
              rfd.localName,
              ": sub } as ",
              MessageInitShapeType,
              "<typeof ",
              repSchemaSym,
              ">);",
            );
          } else {
            f.print(
              "    const sub = await this.cc.invoke<unknown>(",
              f.string(m.httpMethod),
              ", path, ",
              bodyExpr,
              ", undefined, ...callOpts);",
            );
            f.print(
              "    return ",
              createFn,
              "(",
              repSchemaSym,
              ", { ",
              rfd.localName,
              ": sub } as ",
              MessageInitShapeType,
              "<typeof ",
              repSchemaSym,
              ">);",
            );
          }
        } else {
          f.print(
            "    return this.cc.invoke<",
            repShapeSym,
            ">(",
            f.string(m.httpMethod),
            ", path, ",
            bodyExpr,
            ", ",
            repSchemaSym,
            ", ...callOpts);",
          );
        }
        f.print("  }");

        if (pascalName !== localName) {
          f.print();
          f.print(
            "  ",
            pascalName,
            "(req: ",
            MessageInitShapeType,
            "<typeof ",
            reqSchemaSym,
            ">, ...opts: ",
            HTTPCallOptionInputType,
            "[]): Promise<",
            repShapeSym,
            "> {",
          );
          f.print("    return this.", localName, "(req, ...opts);");
          f.print("  }");
        }
      }
    }

    f.print("}");
    f.print();
    f.print(
      f.export("function", `create${clsName}`),
      "(client: ",
      ClientType,
      "): ",
      clsName,
      " {",
    );
    f.print("  return new ", clsName, "(client);");
    f.print("}");
    f.print();
  }
}

export const protocGenTsKratosHttp = createEcmaScriptPlugin<HttpPluginOptions>({
  name: "protoc-gen-ts-kratos-http",
  version: "v0.1.0",
  parseOptions(rawOptions) {
    let omitempty = true;
    let omitemptyPrefix = "";
    for (const { key, value } of rawOptions) {
      if (key === "omitempty") {
        const low = value.trim().toLowerCase();
        omitempty = low !== "false" && low !== "0" && low !== "no";
      } else if (key === "omitempty_prefix") {
        omitemptyPrefix = value;
      } else {
        throw new Error(`Unknown plugin option: ${key}`);
      }
    }
    return { omitempty, omitemptyPrefix };
  },
  generateTs(schema) {
    for (const file of schema.files) {
      generateHttpFile(schema, file);
    }
  },
});
