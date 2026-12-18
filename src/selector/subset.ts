/**
 * Consistent-hashing subsetting matching go-kratos/internal/subset/subset.go
 * and kratos-py/src/kratos/selector/subset.py (32-bit FNV-1a, 160 virtual replicas).
 */

const FNV_OFFSET_BASIS = 0x811c9dc5;
const FNV_PRIME = 0x01000193;
const VIRTUAL_REPLICAS = 160;
const utf8Encoder = new TextEncoder();

/**
 * Compute FNV-1a 32-bit unsigned hash matching Go's `hash/fnv.New32a()`.
 */
export function fnv1a32(key: string): number {
  let h = FNV_OFFSET_BASIS;
  const bytes = utf8Encoder.encode(key);
  for (let i = 0; i < bytes.length; i++) {
    h ^= bytes[i];
    h = Math.imul(h, FNV_PRIME) >>> 0;
  }
  return h >>> 0;
}

function bisectRight(arr: readonly number[], target: number): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] <= target) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

/**
 * Return a deterministic subset of up to `num` instances for `selectKey`.
 */
export function subset<T extends { toString(): string }>(
  selectKey: string,
  instances: readonly T[],
  num: number,
): T[] {
  if (num <= 0 || instances.length <= num) {
    return [...instances];
  }

  const circle = new Map<number, T>();
  const seenMembers = new Set<string>();
  for (const ins of instances) {
    const key = String(ins);
    if (seenMembers.has(key)) {
      continue;
    }
    seenMembers.add(key);
    for (let i = 0; i < VIRTUAL_REPLICAS; i++) {
      circle.set(fnv1a32(`${i}${key}`), ins);
    }
  }

  if (circle.size === 0) {
    return [...instances];
  }

  const targetCount = Math.min(num, seenMembers.size);
  const sortedHashes = [...circle.keys()].sort((a, b) => a - b);
  const ringLen = sortedHashes.length;

  let offset = bisectRight(sortedHashes, fnv1a32(selectKey));
  if (offset >= ringLen) {
    offset = 0;
  }

  const out: T[] = [];
  const outKeys = new Set<string>();
  let idx = offset;
  while (true) {
    const ins = circle.get(sortedHashes[idx])!;
    const insKey = String(ins);
    if (!outKeys.has(insKey)) {
      outKeys.add(insKey);
      out.push(ins);
      if (out.length === targetCount) {
        return out;
      }
    }
    idx = (idx + 1) % ringLen;
    if (idx === offset) {
      break;
    }
  }
  return out;
}
