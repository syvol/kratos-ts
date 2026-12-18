import type { Node, NodeFilter } from "./base.js";

/**
 * Keep only nodes whose `version` equals `targetVersion`.
 */
export function version(targetVersion: string): NodeFilter {
  return (nodes: Node[]): Node[] => nodes.filter((n) => n.version === targetVersion);
}

/**
 * Keep only nodes whose `metadata[key] === value`.
 */
export function metadata(key: string, value: string): NodeFilter {
  return (nodes: Node[]): Node[] => nodes.filter((n) => n.metadata[key] === value);
}
