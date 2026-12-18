/**
 * Convenience HTTP error constructors and predicates matching go-kratos/errors/types.go.
 */
import { KratosError, code, newError } from "./errors.js";
import { CLIENT_CLOSED } from "./status.js";

export function badRequest(reason: string, message: string): KratosError {
  return newError(400, reason, message);
}

export function isBadRequest(err: unknown): boolean {
  return code(err) === 400;
}

export function unauthorized(reason: string, message: string): KratosError {
  return newError(401, reason, message);
}

export function isUnauthorized(err: unknown): boolean {
  return code(err) === 401;
}

export function forbidden(reason: string, message: string): KratosError {
  return newError(403, reason, message);
}

export function isForbidden(err: unknown): boolean {
  return code(err) === 403;
}

export function notFound(reason: string, message: string): KratosError {
  return newError(404, reason, message);
}

export function isNotFound(err: unknown): boolean {
  return code(err) === 404;
}

export function conflict(reason: string, message: string): KratosError {
  return newError(409, reason, message);
}

export function isConflict(err: unknown): boolean {
  return code(err) === 409;
}

export function tooManyRequests(reason: string, message: string): KratosError {
  return newError(429, reason, message);
}

export function isTooManyRequests(err: unknown): boolean {
  return code(err) === 429;
}

export function clientClosed(reason: string, message: string): KratosError {
  return newError(CLIENT_CLOSED, reason, message);
}

export function isClientClosed(err: unknown): boolean {
  return code(err) === CLIENT_CLOSED;
}

export function internalServer(reason: string, message: string): KratosError {
  return newError(500, reason, message);
}

export function isInternalServer(err: unknown): boolean {
  return code(err) === 500;
}

export function serviceUnavailable(reason: string, message: string): KratosError {
  return newError(503, reason, message);
}

export function isServiceUnavailable(err: unknown): boolean {
  return code(err) === 503;
}

export function gatewayTimeout(reason: string, message: string): KratosError {
  return newError(504, reason, message);
}

export function isGatewayTimeout(err: unknown): boolean {
  return code(err) === 504;
}
