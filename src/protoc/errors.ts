import {
  getOption,
  hasOption,
  type DescEnum,
  type DescFile,
  type DescMessage,
} from "@bufbuild/protobuf";
import { createEcmaScriptPlugin, type Schema } from "@bufbuild/protoplugin";
import { code as errorCodeExt, default_code as defaultCodeExt } from "../gen/errors/errors_pb.js";

export interface ErrorSpec {
  enumName: string;
  valueName: string;
  camelName: string;
  httpCode: number;
}

/**
 * Convert ENUM_VALUE_NAME to PascalCase matching go-kratos protoc-gen-go-errors.
 */
export function case2Camel(name: string): string {
  if (!name.includes("_")) {
    const normalized = name === name.toUpperCase() ? name.toLowerCase() : name;
    return normalized ? normalized[0].toUpperCase() + normalized.slice(1) : "";
  }
  const words: string[] = [];
  for (const rawPart of name.split("_")) {
    if (!rawPart) {
      continue;
    }
    const part = /[a-z]/.test(rawPart) ? rawPart : rawPart.toLowerCase();
    words.push(part[0].toUpperCase() + part.slice(1));
  }
  return words.join("");
}

function extractEnumErrors(descEnum: DescEnum): ErrorSpec[] {
  let defaultCode = 0;
  if (hasOption(descEnum, defaultCodeExt)) {
    defaultCode = getOption(descEnum, defaultCodeExt);
  }
  if (defaultCode < 0 || defaultCode > 600) {
    throw new Error(`Enum '${descEnum.name}' default_code must be in [0, 600], got ${defaultCode}`);
  }

  const specs: ErrorSpec[] = [];
  for (const val of descEnum.values) {
    let vCode = defaultCode;
    if (hasOption(val, errorCodeExt)) {
      const explicitCode = getOption(val, errorCodeExt);
      if (explicitCode !== 0) {
        vCode = explicitCode;
      }
    }
    if (vCode < 0 || vCode > 600) {
      throw new Error(`Enum value '${val.name}' code must be in [0, 600], got ${vCode}`);
    }
    if (vCode === 0) {
      continue;
    }
    specs.push({
      enumName: descEnum.name,
      valueName: val.name,
      camelName: case2Camel(val.name),
      httpCode: vCode,
    });
  }
  return specs;
}

function walkMessageEnums(messages: readonly DescMessage[], out: ErrorSpec[]): void {
  for (const msg of messages) {
    for (const en of msg.nestedEnums) {
      out.push(...extractEnumErrors(en));
    }
    walkMessageEnums(msg.nestedMessages, out);
  }
}

export function collectFileErrors(file: DescFile): ErrorSpec[] {
  const specs: ErrorSpec[] = [];
  for (const en of file.enums) {
    specs.push(...extractEnumErrors(en));
  }
  walkMessageEnums(file.messages, specs);
  return specs;
}

function generateErrorsFile(schema: Schema, file: DescFile): void {
  const specs = collectFileErrors(file);
  if (specs.length === 0) {
    return;
  }

  const f = schema.generateFile(`${file.name}_errors_pb.ts`);
  f.preamble(file);

  const KratosErrorType = f.import("KratosError", "kratos-ts/errors", true);
  const fromErrorFn = f.import("fromError", "kratos-ts/errors");
  const newErrorFn = f.import("newError", "kratos-ts/errors");
  const newfFn = f.import("newf", "kratos-ts/errors");
  const supportPkgConst = f.import("SUPPORT_PACKAGE_IS_VERSION_1", "kratos-ts/errors");

  f.print("const _SUPPORT_PACKAGE_IS_VERSION_1 = ", supportPkgConst, ";");
  f.print("void _SUPPORT_PACKAGE_IS_VERSION_1;");
  f.print();

  for (const spec of specs) {
    const isCamel = `is${spec.camelName}`;
    const errCamel = `error${spec.camelName}`;
    const isPascal = `Is${spec.camelName}`;
    const errPascal = `Error${spec.camelName}`;

    f.print(
      f.jsDoc(
        `Return true if err matches ${spec.enumName}.${spec.valueName} (HTTP ${spec.httpCode}).`,
      ),
    );
    f.print(f.export("function", isCamel), "(err: unknown): boolean {");
    f.print("  if (err == null) {");
    f.print("    return false;");
    f.print("  }");
    f.print("  const e = ", fromErrorFn, "(err);");
    f.print("  return e !== null && e.reason === ", f.string(spec.valueName), " && e.code === ", spec.httpCode, ";");
    f.print("}");
    f.print();

    f.print(
      f.jsDoc(
        `Create KratosError for ${spec.enumName}.${spec.valueName} (HTTP ${spec.httpCode}).`,
      ),
    );
    f.print(
      f.export("function", errCamel),
      "(message = \"\", ...args: unknown[]): ",
      KratosErrorType,
      " {",
    );
    f.print("  if (args.length > 0) {");
    f.print("    return ", newfFn, "(", spec.httpCode, ", ", f.string(spec.valueName), ", message, ...args);");
    f.print("  }");
    f.print("  return ", newErrorFn, "(", spec.httpCode, ", ", f.string(spec.valueName), ", message);");
    f.print("}");
    f.print();

    f.print(f.export("const", isPascal), " = ", isCamel, ";");
    f.print(f.export("const", errPascal), " = ", errCamel, ";");
    f.print();
  }
}

export const protocGenTsKratosErrors = createEcmaScriptPlugin({
  name: "protoc-gen-ts-kratos-errors",
  version: "v0.1.0",
  generateTs(schema) {
    for (const file of schema.files) {
      generateErrorsFile(schema, file);
    }
  },
});
