import * as grpc from "@grpc/grpc-js";
import { describe, expect, it } from "vitest";
import * as errors from "kratos-ts/errors";
import {
  ErrorInternalDb,
  ErrorInvalidToken,
  ErrorUserNotFound,
  IsInternalDb,
  IsInvalidToken,
  IsUserNotFound,
  errorInternalDb,
  errorInvalidToken,
  errorUserNotFound,
  isInternalDb,
  isInvalidToken,
  isUserNotFound,
} from "./gen/testservice/v1/error_reason_errors_pb.js";

describe("errors", () => {
  it("converts HTTP <-> gRPC status codes identically to go-kratos", () => {
    expect(errors.toGrpcCode(200)).toBe(0);
    expect(errors.toGrpcCode(400)).toBe(3);
    expect(errors.toGrpcCode(401)).toBe(16);
    expect(errors.toGrpcCode(403)).toBe(7);
    expect(errors.toGrpcCode(404)).toBe(5);
    expect(errors.toGrpcCode(409)).toBe(10);
    expect(errors.toGrpcCode(412)).toBe(9);
    expect(errors.toGrpcCode(429)).toBe(8);
    expect(errors.toGrpcCode(errors.CLIENT_CLOSED)).toBe(1);
    expect(errors.toGrpcCode(500)).toBe(13);
    expect(errors.toGrpcCode(501)).toBe(12);
    expect(errors.toGrpcCode(503)).toBe(14);
    expect(errors.toGrpcCode(504)).toBe(4);

    expect(errors.fromGrpcCode(grpc.status.OK)).toBe(200);
    expect(errors.fromGrpcCode(grpc.status.CANCELLED)).toBe(499);
    expect(errors.fromGrpcCode(grpc.status.NOT_FOUND)).toBe(404);
    expect(errors.fromGrpcCode(grpc.status.DEADLINE_EXCEEDED)).toBe(504);
    expect(errors.fromGrpcCode(grpc.status.UNAUTHENTICATED)).toBe(401);
    expect(errors.fromGrpcCode(grpc.status.ALREADY_EXISTS)).toBe(409);
    expect(errors.fromGrpcCode(grpc.status.FAILED_PRECONDITION)).toBe(412);
    expect(errors.fromGrpcCode(grpc.status.OUT_OF_RANGE)).toBe(400);
    expect(errors.fromGrpcCode(grpc.status.DATA_LOSS)).toBe(500);
  });

  it("supports immutability, causal chain lookup, and proto conversion", () => {
    const base = errors.notFound("USER_NOT_FOUND", "user alice missing");
    const withMd = base.withMetadata({ uid: "42" });
    expect(base.metadata).toEqual({});
    expect(withMd.metadata).toEqual({ uid: "42" });

    const root = new Error("db row absent");
    const wrapped = withMd.withCause(root);
    expect(wrapped.cause).toBe(root);

    const outer = new Error("wrapper", { cause: wrapped });
    expect(base.is(outer)).toBe(true);
    expect(base.isError(outer)).toBe(true);
    expect(errors.code(outer)).toBe(404);
    expect(errors.reason(outer)).toBe("USER_NOT_FOUND");
    expect(errors.isNotFound(outer)).toBe(true);
    expect(errors.isBadRequest(outer)).toBe(false);
    expect(errors.code(null)).toBe(200);
    expect(errors.reason(undefined)).toBe("");

    const protoMsg = withMd.toProto();
    expect(protoMsg.code).toBe(404);
    expect(protoMsg.reason).toBe("USER_NOT_FOUND");
    expect(protoMsg.metadata).toEqual({ uid: "42" });

    const roundTrip = errors.KratosError.fromProto(protoMsg);
    expect(base.is(roundTrip)).toBe(true);
    expect(roundTrip.metadata).toEqual({ uid: "42" });
  });

  it("round-trips google.rpc.Status + ErrorInfo through grpc-status-details-bin", () => {
    const original = errors.notFound("USER_NOT_FOUND", "no such user").withMetadata({ tenant: "syvol" });
    const rpcSt = original.toGrpcStatus();
    expect(rpcSt.code).toBe(errors.toGrpcCode(404));
    expect(rpcSt.message).toBe("no such user");

    const md = new grpc.Metadata();
    const statusBytes = original.toGrpcStatusBytes();
    md.add("grpc-status-details-bin", Buffer.from(statusBytes));

    const fakeGrpcErr = Object.assign(new Error("5 NOT_FOUND: no such user"), {
      code: grpc.status.NOT_FOUND,
      details: "no such user",
      metadata: md,
    });

    const decoded = errors.fromError(fakeGrpcErr);
    expect(decoded).not.toBeNull();
    expect(decoded!.code).toBe(404);
    expect(decoded!.reason).toBe("USER_NOT_FOUND");
    expect(decoded!.message).toBe("no such user");
    expect(decoded!.metadata).toEqual({ tenant: "syvol" });
    expect(original.is(decoded)).toBe(true);
  });

  it("supports all 10 typed error helpers and generated error helpers", () => {
    const pairs: Array<[(r: string, m: string) => errors.KratosError, (e: unknown) => boolean, number]> = [
      [errors.badRequest, errors.isBadRequest, 400],
      [errors.unauthorized, errors.isUnauthorized, 401],
      [errors.forbidden, errors.isForbidden, 403],
      [errors.notFound, errors.isNotFound, 404],
      [errors.conflict, errors.isConflict, 409],
      [errors.tooManyRequests, errors.isTooManyRequests, 429],
      [errors.clientClosed, errors.isClientClosed, 499],
      [errors.internalServer, errors.isInternalServer, 500],
      [errors.serviceUnavailable, errors.isServiceUnavailable, 503],
      [errors.gatewayTimeout, errors.isGatewayTimeout, 504],
    ];
    for (const [ctor, pred, expectedCode] of pairs) {
      const e = ctor("R", "msg");
      expect(e.code).toBe(expectedCode);
      expect(pred(e)).toBe(true);
    }

    const e1 = errorUserNotFound("item %s missing", "404");
    expect(e1.code).toBe(404);
    expect(e1.reason).toBe("USER_NOT_FOUND");
    expect(e1.message).toBe("item 404 missing");
    expect(isUserNotFound(e1)).toBe(true);
    expect(IsUserNotFound(e1)).toBe(true);
    expect(isInvalidToken(e1)).toBe(false);

    const e2 = ErrorInvalidToken("expired");
    expect(isInvalidToken(e2)).toBe(true);
    expect(IsInvalidToken(e2)).toBe(true);

    const e3 = errorInternalDb("db err");
    expect(e3.code).toBe(500);
    expect(isInternalDb(e3)).toBe(true);
    expect(IsInternalDb(ErrorInternalDb("x"))).toBe(true);
    expect(ErrorUserNotFound("a").code).toBe(404);
  });
});
