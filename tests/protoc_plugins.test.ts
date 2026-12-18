import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";

const ROOT = path.resolve(__dirname, "..");
const HTTP_PLUGIN = path.join(ROOT, "dist/bin/protoc-gen-ts-kratos-http.js");
const ERRORS_PLUGIN = path.join(ROOT, "dist/bin/protoc-gen-ts-kratos-errors.js");

describe("protoc plugins", () => {
  it("respects omitempty=true (default) vs omitempty=false,omitempty_prefix=/api", () => {
    const tmpDefault = fs.mkdtempSync(path.join(os.tmpdir(), "kratos-ts-opt-default-"));
    const tmpNonEmpty = fs.mkdtempSync(path.join(os.tmpdir(), "kratos-ts-opt-all-"));

    try {
      // 1. Default omitempty=true omits InternalPing (no google.api.http option)
      execFileSync(
        "protoc",
        [
          `-I${path.join(ROOT, "tests/protos")}`,
          `-I${path.join(ROOT, "proto")}`,
          `--plugin=protoc-gen-ts-kratos-http=${HTTP_PLUGIN}`,
          `--ts-kratos-http_out=${tmpDefault}`,
          "--ts-kratos-http_opt=target=ts,import_extension=.js",
          "testservice/v1/testservice.proto",
        ],
        { cwd: ROOT },
      );

      const defaultOut = fs.readFileSync(
        path.join(tmpDefault, "testservice/v1/testservice_http_pb.ts"),
        "utf-8",
      );
      expect(defaultOut).toContain("OPERATION_TEST_SERVICE_GET_ITEM");
      expect(defaultOut).not.toContain("InternalPing");
      expect(defaultOut).not.toContain("internalPing");

      // 2. omitempty=false,omitempty_prefix=/api emits default POST /api/testservice.v1.TestService/InternalPing
      execFileSync(
        "protoc",
        [
          `-I${path.join(ROOT, "tests/protos")}`,
          `-I${path.join(ROOT, "proto")}`,
          `--plugin=protoc-gen-ts-kratos-http=${HTTP_PLUGIN}`,
          `--ts-kratos-http_out=${tmpNonEmpty}`,
          "--ts-kratos-http_opt=target=ts,import_extension=.js,omitempty=false,omitempty_prefix=/api",
          "testservice/v1/testservice.proto",
        ],
        { cwd: ROOT },
      );

      const nonEmptyOut = fs.readFileSync(
        path.join(tmpNonEmpty, "testservice/v1/testservice_http_pb.ts"),
        "utf-8",
      );
      expect(nonEmptyOut).toContain('OPERATION_TEST_SERVICE_INTERNAL_PING = "/testservice.v1.TestService/InternalPing"');
      expect(nonEmptyOut).toContain('const pattern = "/api/testservice.v1.TestService/InternalPing"');
      expect(nonEmptyOut).toContain("async internalPing(");
    } finally {
      fs.rmSync(tmpDefault, { recursive: true, force: true });
      fs.rmSync(tmpNonEmpty, { recursive: true, force: true });
    }
  });

  it("rejects invalid body field and unknown path variable in google.api.http rules", () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "kratos-ts-invalid-"));
    try {
      const badBodyProto = path.join(tmpDir, "bad_body.proto");
      fs.writeFileSync(
        badBodyProto,
        `syntax = "proto3";
package bad.v1;
import "google/api/annotations.proto";
message Req { string id = 1; }
message Rep {}
service BadBody {
  rpc Do(Req) returns (Rep) {
    option (google.api.http) = {
      post: "/v1/do"
      body: "nonexistent"
    };
  }
}
`,
      );

      expect(() =>
        execFileSync(
          "protoc",
          [
            `-I${tmpDir}`,
            `-I${path.join(ROOT, "proto")}`,
            `--plugin=protoc-gen-ts-kratos-http=${HTTP_PLUGIN}`,
            `--ts-kratos-http_out=${tmpDir}`,
            "--ts-kratos-http_opt=target=ts",
            badBodyProto,
          ],
          { cwd: ROOT, stdio: "pipe" },
        ),
      ).toThrow();

      const badPathProto = path.join(tmpDir, "bad_path.proto");
      fs.writeFileSync(
        badPathProto,
        `syntax = "proto3";
package bad.v1;
import "google/api/annotations.proto";
message Req { string id = 1; }
message Rep {}
service BadPath {
  rpc Get(Req) returns (Rep) {
    option (google.api.http) = {
      get: "/v1/items/{missing_var}"
    };
  }
}
`,
      );

      expect(() =>
        execFileSync(
          "protoc",
          [
            `-I${tmpDir}`,
            `-I${path.join(ROOT, "proto")}`,
            `--plugin=protoc-gen-ts-kratos-http=${HTTP_PLUGIN}`,
            `--ts-kratos-http_out=${tmpDir}`,
            "--ts-kratos-http_opt=target=ts",
            badPathProto,
          ],
          { cwd: ROOT, stdio: "pipe" },
        ),
      ).toThrow();

      // Also verify errors plugin runs cleanly via CLI
      execFileSync(
        "protoc",
        [
          `-I${path.join(ROOT, "tests/protos")}`,
          `-I${path.join(ROOT, "proto")}`,
          `--plugin=protoc-gen-ts-kratos-errors=${ERRORS_PLUGIN}`,
          `--ts-kratos-errors_out=${tmpDir}`,
          "--ts-kratos-errors_opt=target=ts",
          "testservice/v1/error_reason.proto",
        ],
        { cwd: ROOT },
      );
      expect(fs.existsSync(path.join(tmpDir, "testservice/v1/error_reason_errors_pb.ts"))).toBe(true);
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
