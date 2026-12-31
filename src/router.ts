import { Buffer } from "node:buffer";

export const DEFAULT_SLOT_COUNT = 256;

const FNV_OFFSET_BASIS = 0xcbf29ce484222325n; // 14695981039346656037n
const FNV_PRIME = 0x100000001b3n; // 1099511628211n
const UINT64_MASK = 0xffffffffffffffffn;

export interface RouteResult {
  slot: number | null;
  ownerKey: string | null;
  singleShard: boolean;
}

function isSimpleKeyChar(code: number): boolean {
  return (
    (code >= 48 && code <= 57) || // 0-9
    (code >= 65 && code <= 90) || // A-Z
    (code >= 97 && code <= 122) || // a-z
    code === 95 || // _
    code === 45 // -
  );
}

/**
 * Extracts leading simple key segments (`[A-Za-z0-9_-]+`) separated by `.`,
 * stopping before `[`, `*`, `..`, `?`, or any other non-key syntax.
 */
export function extractLeadingKeys(path: string): string[] {
  if (path.length === 0 || path === ".") return [];

  const keys: string[] = [];
  let i = 0;
  const len = path.length;

  while (i < len) {
    const start = i;
    while (i < len && isSimpleKeyChar(path.charCodeAt(i))) {
      i++;
    }
    if (i === start) {
      break;
    }
    keys.push(path.slice(start, i));
    if (i >= len) break;
    if (path.charCodeAt(i) === 46) {
      // '.'
      i++;
    } else {
      break;
    }
  }

  return keys;
}

/**
 * Computes the 64-bit FNV-1a slot hash over the first `depth` keys joined by a single `0x00` byte.
 */
export function fnv1aSlot(keys: readonly string[], depth: number, slotCount: number): number {
  let hash = FNV_OFFSET_BASIS;
  for (let i = 0; i < depth; i++) {
    if (i > 0) {
      hash = ((hash ^ 0n) * FNV_PRIME) & UINT64_MASK;
    }
    const bytes = Buffer.from(keys[i]!, "utf8");
    for (let j = 0; j < bytes.length; j++) {
      hash = ((hash ^ BigInt(bytes[j]!)) * FNV_PRIME) & UINT64_MASK;
    }
  }
  return Number(hash % BigInt(slotCount));
}

interface ParsedRule {
  prefixKeys: string[];
  depth: number;
}

/**
 * Routes Tremula path expressions to slots using configurable namespace shard depth rules.
 */
export class ShardRouter {
  readonly slotCount: number;
  readonly defaultDepth: number;
  private readonly rulesList: ParsedRule[];

  constructor(
    slotCount = DEFAULT_SLOT_COUNT,
    defaultDepth = 1,
    rules?: Record<string, number>,
  ) {
    if (!Number.isInteger(slotCount) || slotCount < 1) {
      throw new RangeError("slotCount must be an integer >= 1");
    }
    if (!Number.isInteger(defaultDepth) || defaultDepth < 1) {
      throw new RangeError("defaultDepth must be an integer >= 1");
    }
    this.slotCount = slotCount;
    this.defaultDepth = defaultDepth;
    this.rulesList = [];

    if (rules) {
      for (const [prefix, depth] of Object.entries(rules)) {
        const prefixKeys = extractLeadingKeys(prefix);
        if (prefixKeys.length === 0) continue;
        this.rulesList.push({ prefixKeys, depth });
      }
      // Longest prefix first so the first match is always the longest prefix.
      this.rulesList.sort((a, b) => b.prefixKeys.length - a.prefixKeys.length);
    }
  }

  get rules(): Record<string, number> {
    const out: Record<string, number> = {};
    for (const rule of this.rulesList) {
      out[rule.prefixKeys.join(".")] = rule.depth;
    }
    return out;
  }

  private targetDepthFor(leadingKeys: readonly string[]): number {
    for (const rule of this.rulesList) {
      if (rule.prefixKeys.length > leadingKeys.length) continue;
      let match = true;
      for (let i = 0; i < rule.prefixKeys.length; i++) {
        if (leadingKeys[i] !== rule.prefixKeys[i]) {
          match = false;
          break;
        }
      }
      if (match) return rule.depth;
    }
    return this.defaultDepth;
  }

  route(path: string): RouteResult {
    const keys = extractLeadingKeys(path);
    if (keys.length === 0) {
      return { slot: null, ownerKey: null, singleShard: false };
    }
    const targetDepth = this.targetDepthFor(keys);
    if (keys.length < targetDepth) {
      return { slot: null, ownerKey: null, singleShard: false };
    }
    const slot = fnv1aSlot(keys, targetDepth, this.slotCount);
    const ownerKey =
      targetDepth === 1 ? keys[0]! : keys.slice(0, targetDepth).join(".");
    return { slot, ownerKey, singleShard: true };
  }

  slotFor(path: string): number | null {
    return this.route(path).slot;
  }
}
