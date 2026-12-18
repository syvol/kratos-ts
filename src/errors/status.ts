/**
 * HTTP <-> gRPC status code conversion matching go-kratos/transport/http/status.
 */

/** Non-standard HTTP status code defined by nginx (https://httpstatus.in/499/). */
export const CLIENT_CLOSED = 499;

/** Standard gRPC status code integers (google.rpc.Code). */
export const GrpcCode = {
  OK: 0,
  CANCELLED: 1,
  UNKNOWN: 2,
  INVALID_ARGUMENT: 3,
  DEADLINE_EXCEEDED: 4,
  NOT_FOUND: 5,
  ALREADY_EXISTS: 6,
  PERMISSION_DENIED: 7,
  RESOURCE_EXHAUSTED: 8,
  FAILED_PRECONDITION: 9,
  ABORTED: 10,
  OUT_OF_RANGE: 11,
  UNIMPLEMENTED: 12,
  INTERNAL: 13,
  UNAVAILABLE: 14,
  DATA_LOSS: 15,
  UNAUTHENTICATED: 16,
} as const;

export type GrpcCodeValue = (typeof GrpcCode)[keyof typeof GrpcCode];

const HTTP_TO_GRPC: ReadonlyMap<number, GrpcCodeValue> = new Map<number, GrpcCodeValue>([
  [200, GrpcCode.OK],
  [400, GrpcCode.INVALID_ARGUMENT],
  [401, GrpcCode.UNAUTHENTICATED],
  [403, GrpcCode.PERMISSION_DENIED],
  [404, GrpcCode.NOT_FOUND],
  [409, GrpcCode.ABORTED],
  [412, GrpcCode.FAILED_PRECONDITION],
  [429, GrpcCode.RESOURCE_EXHAUSTED],
  [CLIENT_CLOSED, GrpcCode.CANCELLED],
  [500, GrpcCode.INTERNAL],
  [501, GrpcCode.UNIMPLEMENTED],
  [503, GrpcCode.UNAVAILABLE],
  [504, GrpcCode.DEADLINE_EXCEEDED],
]);

const GRPC_TO_HTTP: ReadonlyMap<number, number> = new Map<number, number>([
  [GrpcCode.OK, 200],
  [GrpcCode.CANCELLED, CLIENT_CLOSED],
  [GrpcCode.UNKNOWN, 500],
  [GrpcCode.INVALID_ARGUMENT, 400],
  [GrpcCode.DEADLINE_EXCEEDED, 504],
  [GrpcCode.NOT_FOUND, 404],
  [GrpcCode.ALREADY_EXISTS, 409],
  [GrpcCode.PERMISSION_DENIED, 403],
  [GrpcCode.UNAUTHENTICATED, 401],
  [GrpcCode.RESOURCE_EXHAUSTED, 429],
  [GrpcCode.ABORTED, 409],
  [GrpcCode.OUT_OF_RANGE, 400],
  [GrpcCode.UNIMPLEMENTED, 501],
  [GrpcCode.INTERNAL, 500],
  [GrpcCode.UNAVAILABLE, 503],
  [GrpcCode.DATA_LOSS, 500],
  [GrpcCode.FAILED_PRECONDITION, 412],
]);

/**
 * Convert an HTTP status code into the corresponding gRPC integer status code.
 */
export function toGrpcCode(httpCode: number): GrpcCodeValue {
  return HTTP_TO_GRPC.get(httpCode) ?? GrpcCode.UNKNOWN;
}

/**
 * Convert a gRPC integer status code into the corresponding HTTP status code.
 */
export function fromGrpcCode(grpcCode: number): number {
  return GRPC_TO_HTTP.get(grpcCode) ?? 500;
}
