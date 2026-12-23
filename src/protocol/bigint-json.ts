/**
 * Exact-integer JSON parser and serializer.
 *
 * Avoids IEEE-754 precision loss for u64 cursors, epochs, prices, and sizes.
 * Any JSON integer literal outside [-MAX_SAFE_INTEGER, MAX_SAFE_INTEGER] or
 * named in `bigintKeys` is parsed directly from the raw token string as `bigint`
 * without ever passing through `Number`.
 */

const DEFAULT_BIGINT_KEYS = new Set([
  'feedEpoch',
  'epoch',
  'seq',
  'marketSeq',
  'prevMarketSeq',
  'globalSeq',
  'blockNumber',
  'droppedBlockNumber',
  'survivingHeadBlockNumber',
  'price',
  'size',
  'totalSize',
  'activeSize',
  'passiveSize',
  'cursor'
]);

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);

export function parseExactJson(
  input: string,
  bigintKeys: ReadonlySet<string> = DEFAULT_BIGINT_KEYS
): unknown {
  let pos = 0;
  const len = input.length;

  function skipWs(): void {
    while (pos < len) {
      const ch = input.charCodeAt(pos);
      if (ch === 32 || ch === 9 || ch === 10 || ch === 13) {
        pos++;
      } else {
        break;
      }
    }
  }

  function parseString(): string {
    const start = pos;
    if (input.charCodeAt(pos) !== 34) {
      throw new SyntaxError(`Expected '"' at position ${pos}`);
    }
    pos++;
    while (pos < len) {
      const ch = input.charCodeAt(pos);
      if (ch === 92) {
        pos += 2; // skip escaped char
        continue;
      }
      if (ch === 34) {
        pos++;
        return JSON.parse(input.slice(start, pos)) as string;
      }
      pos++;
    }
    throw new SyntaxError(`Unterminated string starting at position ${start}`);
  }

  function parseNumber(currentKey: string | null): number | bigint {
    const start = pos;
    if (input.charCodeAt(pos) === 45) pos++; // '-'
    const intStart = pos;
    while (pos < len) {
      const ch = input.charCodeAt(pos);
      if (ch >= 48 && ch <= 57) pos++;
      else break;
    }
    if (pos === intStart) {
      throw new SyntaxError(`Invalid number at position ${start}`);
    }
    let isFloat = false;
    if (pos < len && input.charCodeAt(pos) === 46) {
      isFloat = true;
      pos++;
      const fracStart = pos;
      while (pos < len) {
        const ch = input.charCodeAt(pos);
        if (ch >= 48 && ch <= 57) pos++;
        else break;
      }
      if (pos === fracStart) {
        throw new SyntaxError(`Invalid fractional number at position ${start}`);
      }
    }
    if (pos < len) {
      const ch = input.charCodeAt(pos);
      if (ch === 101 || ch === 69) {
        isFloat = true;
        pos++;
        if (pos < len && (input.charCodeAt(pos) === 43 || input.charCodeAt(pos) === 45)) {
          pos++;
        }
        const expStart = pos;
        while (pos < len) {
          const c = input.charCodeAt(pos);
          if (c >= 48 && c <= 57) pos++;
          else break;
        }
        if (pos === expStart) {
          throw new SyntaxError(`Invalid exponent in number at position ${start}`);
        }
      }
    }
    const raw = input.slice(start, pos);
    if (isFloat) {
      return Number(raw);
    }
    const bi = BigInt(raw);
    if (
      (currentKey !== null && bigintKeys.has(currentKey)) ||
      bi > MAX_SAFE ||
      bi < MIN_SAFE
    ) {
      return bi;
    }
    return Number(raw);
  }

  function parseValue(currentKey: string | null): unknown {
    skipWs();
    if (pos >= len) {
      throw new SyntaxError('Unexpected end of JSON input');
    }
    const ch = input.charCodeAt(pos);
    if (ch === 123) {
      // '{'
      pos++;
      const obj: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
      skipWs();
      if (pos < len && input.charCodeAt(pos) === 125) {
        pos++;
        return obj;
      }
      while (true) {
        skipWs();
        const key = parseString();
        skipWs();
        if (input.charCodeAt(pos) !== 58) {
          throw new SyntaxError(`Expected ':' after key "${key}" at position ${pos}`);
        }
        pos++;
        const value = parseValue(key);
        obj[key] = value;
        skipWs();
        const next = input.charCodeAt(pos);
        if (next === 44) {
          pos++;
          continue;
        }
        if (next === 125) {
          pos++;
          return obj;
        }
        throw new SyntaxError(`Expected ',' or '}' at position ${pos}`);
      }
    }
    if (ch === 91) {
      // '['
      pos++;
      const arr: unknown[] = [];
      skipWs();
      if (pos < len && input.charCodeAt(pos) === 93) {
        pos++;
        return arr;
      }
      while (true) {
        arr.push(parseValue(null));
        skipWs();
        const next = input.charCodeAt(pos);
        if (next === 44) {
          pos++;
          continue;
        }
        if (next === 93) {
          pos++;
          return arr;
        }
        throw new SyntaxError(`Expected ',' or ']' at position ${pos}`);
      }
    }
    if (ch === 34) {
      return parseString();
    }
    if (ch === 116 && input.startsWith('true', pos)) {
      pos += 4;
      return true;
    }
    if (ch === 102 && input.startsWith('false', pos)) {
      pos += 5;
      return false;
    }
    if (ch === 110 && input.startsWith('null', pos)) {
      pos += 4;
      return null;
    }
    if (ch === 45 || (ch >= 48 && ch <= 57)) {
      return parseNumber(currentKey);
    }
    throw new SyntaxError(`Unexpected token '${input[pos]}' at position ${pos}`);
  }

  const result = parseValue(null);
  skipWs();
  if (pos !== len) {
    throw new SyntaxError(`Unexpected trailing content at position ${pos}`);
  }
  return result;
}

/**
 * Serializes a value to JSON where every `bigint` is emitted as a decimal string.
 * Safe for saved reports, NDJSON transcripts, HTTP APIs, and UI views.
 */
export function stringifyBigIntAsString(value: unknown, space?: number): string {
  return JSON.stringify(
    value,
    (_key, val: unknown) => (typeof val === 'bigint' ? val.toString(10) : val),
    space
  );
}

/**
 * Serializes a control message where `bigint` integers must appear as exact
 * unquoted JSON integers (e.g., outbound Gateway `sub` frames with `feedEpoch`/`seq`).
 * Only emits valid base-10 integer literals with zero floating-point conversion.
 */
export function stringifyExactControlJson(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'bigint') return value.toString(10);
  if (typeof value === 'boolean') return value ? 'true' : 'false';
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new RangeError(`Cannot serialize non-finite number: ${value}`);
    }
    return String(value);
  }
  if (typeof value === 'string') return JSON.stringify(value);
  if (Array.isArray(value)) {
    return `[${value.map((item) => stringifyExactControlJson(item)).join(',')}]`;
  }
  if (typeof value === 'object') {
    const parts: string[] = [];
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (v === undefined) continue;
      parts.push(`${JSON.stringify(k)}:${stringifyExactControlJson(v)}`);
    }
    return `{${parts.join(',')}}`;
  }
  throw new TypeError(`Unsupported JSON value type: ${typeof value}`);
}

/**
 * Strictly parses a bigint from a bigint, non-negative decimal string, or safe integer.
 * Never silently truncates unsafe JS numbers.
 */
export function parseBigIntStrict(value: unknown, label = 'value'): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'string') {
    if (!/^-?\d+$/.test(value)) {
      throw new TypeError(`Invalid integer string for ${label}: "${value}"`);
    }
    return BigInt(value);
  }
  if (typeof value === 'number') {
    if (!Number.isInteger(value) || !Number.isSafeInteger(value)) {
      throw new RangeError(
        `Refusing unsafe JS number for ${label}: ${value} (use bigint or decimal string)`
      );
    }
    return BigInt(value);
  }
  throw new TypeError(`Expected bigint or integer string for ${label}, got ${typeof value}`);
}

export function parseOptionalBigIntStrict(value: unknown, label = 'value'): bigint | null {
  if (value === null || value === undefined) return null;
  return parseBigIntStrict(value, label);
}
