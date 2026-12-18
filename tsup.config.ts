import { defineConfig } from "tsup";

export default defineConfig([
  {
    entry: {
      index: "src/index.ts",
      app: "src/app.ts",
      "context/index": "src/context/index.ts",
      "errors/index": "src/errors/index.ts",
      "metadata/index": "src/metadata/index.ts",
      "encoding/index": "src/encoding/index.ts",
      "transport/index": "src/transport/index.ts",
      "transport/http/index": "src/transport/http/index.ts",
      "transport/grpc/index": "src/transport/grpc/index.ts",
      "middleware/index": "src/middleware/index.ts",
      "registry/index": "src/registry/index.ts",
      "selector/index": "src/selector/index.ts",
      "contrib/otel/index": "src/contrib/otel/index.ts",
      "contrib/registry/index": "src/contrib/registry/index.ts",
      "contrib/registry/kubernetes/index": "src/contrib/registry/kubernetes/index.ts",
      "protoc/index": "src/protoc/index.ts",
    },
    format: ["esm"],
    dts: true,
    splitting: true,
    sourcemap: true,
    clean: false,
    target: "node20",
    external: [
      "@bufbuild/protobuf",
      "@bufbuild/protoplugin",
      "@grpc/grpc-js",
      "@opentelemetry/api",
      "ws",
    ],
  },
  {
    entry: {
      "bin/protoc-gen-ts-kratos-http": "src/bin/protoc-gen-ts-kratos-http.ts",
      "bin/protoc-gen-ts-kratos-errors": "src/bin/protoc-gen-ts-kratos-errors.ts",
    },
    format: ["esm"],
    dts: false,
    splitting: false,
    sourcemap: false,
    clean: false,
    target: "node20",
    banner: {
      js: "#!/usr/bin/env node",
    },
    external: [
      "@bufbuild/protobuf",
      "@bufbuild/protoplugin",
      "@grpc/grpc-js",
      "@opentelemetry/api",
      "ws",
    ],
  },
]);
