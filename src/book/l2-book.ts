import { createHash } from 'node:crypto';
import {
  DecodedL2Delta,
  DecodedL2Snapshot,
  L2DeltaRecord,
  L2Level,
  Side,
  parseBigIntStrict,
  parseOptionalBigIntStrict
} from '../protocol/index.js';

export interface BookSnapshotState {
  readonly initialized: boolean;
  readonly feedEpoch: string | null;
  readonly marketSeq: string | null;
  readonly globalSeq: string | null;
  readonly blockNumber: string | null;
  readonly blockHash: string | null;
  readonly parentBlockHash: string | null;
  readonly isFullDepth: boolean;
  readonly isExtended: boolean;
  readonly crossedDiagnostic: boolean;
  readonly bidCount: number;
  readonly askCount: number;
  readonly bids: readonly SerializedL2Level[];
  readonly asks: readonly SerializedL2Level[];
  readonly hash: string;
}

export interface SerializedL2Level {
  readonly price: string;
  readonly totalSize: string;
  readonly activeSize: string | null;
  readonly passiveSize: string | null;
  readonly orderCount: number | null;
}

export function serializeLevel(level: L2Level): SerializedL2Level {
  return {
    price: level.price.toString(10),
    totalSize: level.totalSize.toString(10),
    activeSize: level.activeSize !== null ? level.activeSize.toString(10) : null,
    passiveSize: level.passiveSize !== null ? level.passiveSize.toString(10) : null,
    orderCount: level.orderCount
  };
}

export function deserializeLevel(raw: SerializedL2Level): L2Level {
  return {
    price: parseBigIntStrict(raw.price, 'level.price'),
    totalSize: parseBigIntStrict(raw.totalSize, 'level.totalSize'),
    activeSize: parseOptionalBigIntStrict(raw.activeSize, 'level.activeSize'),
    passiveSize: parseOptionalBigIntStrict(raw.passiveSize, 'level.passiveSize'),
    orderCount: raw.orderCount
  };
}

export interface BookMutationError {
  readonly code:
    | 'NEGATIVE_PRICE'
    | 'NEGATIVE_SIZE'
    | 'COMPONENT_SUM_MISMATCH'
    | 'DUPLICATE_LEVEL_IN_FRAME'
    | 'UNINITIALIZED_BOOK'
    | 'ZERO_SNAPSHOT_LEVEL';
  readonly message: string;
}

export class L2Book {
  private bids = new Map<bigint, L2Level>();
  private asks = new Map<bigint, L2Level>();
  private _initialized = false;
  private _feedEpoch: bigint | null = null;
  private _marketSeq: bigint | null = null;
  private _globalSeq: bigint | null = null;
  private _blockNumber: bigint | null = null;
  private _blockHash: string | null = null;
  private _parentBlockHash: string | null = null;
  private _isFullDepth = false;
  private _isExtended = false;

  get initialized(): boolean {
    return this._initialized;
  }

  get feedEpoch(): bigint | null {
    return this._feedEpoch;
  }

  get marketSeq(): bigint | null {
    return this._marketSeq;
  }

  get globalSeq(): bigint | null {
    return this._globalSeq;
  }

  get blockNumber(): bigint | null {
    return this._blockNumber;
  }

  get blockHash(): string | null {
    return this._blockHash;
  }

  get parentBlockHash(): string | null {
    return this._parentBlockHash;
  }

  get isFullDepth(): boolean {
    return this._isFullDepth;
  }

  get isExtended(): boolean {
    return this._isExtended;
  }

  get bidCount(): number {
    return this.bids.size;
  }

  get askCount(): number {
    return this.asks.size;
  }

  reset(): void {
    this.bids.clear();
    this.asks.clear();
    this._initialized = false;
    this._feedEpoch = null;
    this._marketSeq = null;
    this._globalSeq = null;
    this._blockNumber = null;
    this._blockHash = null;
    this._parentBlockHash = null;
    this._isFullDepth = false;
    this._isExtended = false;
  }

  /**
   * Validates and atomically installs a baseline L2 snapshot.
   * On failure, existing book state is completely untouched.
   */
  applySnapshot(snapshot: DecodedL2Snapshot): BookMutationError | null {
    const nextBids = new Map<bigint, L2Level>();
    const nextAsks = new Map<bigint, L2Level>();

    for (const lvl of snapshot.bids) {
      const err = validateLevel(lvl, false, snapshot.isExtended);
      if (err) return err;
      if (nextBids.has(lvl.price)) {
        return {
          code: 'DUPLICATE_LEVEL_IN_FRAME',
          message: `Duplicate bid price ${lvl.price} in snapshot`
        };
      }
      nextBids.set(lvl.price, normalizeLevel(lvl, snapshot.isExtended));
    }

    for (const lvl of snapshot.asks) {
      const err = validateLevel(lvl, false, snapshot.isExtended);
      if (err) return err;
      if (nextAsks.has(lvl.price)) {
        return {
          code: 'DUPLICATE_LEVEL_IN_FRAME',
          message: `Duplicate ask price ${lvl.price} in snapshot`
        };
      }
      nextAsks.set(lvl.price, normalizeLevel(lvl, snapshot.isExtended));
    }

    // Atomic swap
    this.bids = nextBids;
    this.asks = nextAsks;
    this._initialized = true;
    this._feedEpoch = snapshot.header.feedEpoch;
    this._marketSeq = snapshot.marketSeq;
    this._globalSeq = snapshot.globalSeq;
    this._blockNumber = snapshot.blockNumber;
    this._blockHash = snapshot.blockHash;
    this._parentBlockHash = snapshot.parentBlockHash;
    this._isFullDepth = snapshot.isFullDepth;
    this._isExtended = snapshot.isExtended;
    return null;
  }

  /**
   * Validates and atomically applies all records in a delta frame.
   * Quantities are ABSOLUTE post-update values; totalSize === 0n removes the level.
   * On any validation error, neither levels nor cursors are modified.
   */
  applyDelta(delta: DecodedL2Delta): BookMutationError | null {
    if (!this._initialized) {
      return {
        code: 'UNINITIALIZED_BOOK',
        message: 'Cannot apply delta before bootstrap snapshot'
      };
    }

    const staged: L2DeltaRecord[] = [];
    const seen = new Set<string>();
    for (const rec of delta.records) {
      const err = validateLevel(rec, true, delta.isExtended);
      if (err) return err;
      const key = `${rec.side}:${rec.price.toString(10)}`;
      if (seen.has(key)) {
        return {
          code: 'DUPLICATE_LEVEL_IN_FRAME',
          message: `Duplicate delta record for ${key}`
        };
      }
      seen.add(key);
      staged.push(rec);
    }

    // All records validated — commit atomically
    for (const rec of staged) {
      const target = rec.side === 'bid' ? this.bids : this.asks;
      if (rec.totalSize === 0n) {
        target.delete(rec.price);
      } else {
        target.set(rec.price, normalizeLevel(rec, delta.isExtended));
      }
    }

    this._feedEpoch = delta.header.feedEpoch;
    this._marketSeq = delta.marketSeq;
    this._globalSeq = delta.globalSeq;
    this._blockNumber = delta.blockNumber;
    this._blockHash = delta.blockHash;
    this._parentBlockHash = delta.parentBlockHash;
    this._isExtended = this._isExtended && delta.isExtended;
    return null;
  }

  getLevel(side: Side, price: bigint): L2Level | undefined {
    return (side === 'bid' ? this.bids : this.asks).get(price);
  }

  getSortedBids(limit?: number): L2Level[] {
    const arr = Array.from(this.bids.values()).sort((a, b) =>
      a.price > b.price ? -1 : a.price < b.price ? 1 : 0
    );
    return limit !== undefined ? arr.slice(0, limit) : arr;
  }

  getSortedAsks(limit?: number): L2Level[] {
    const arr = Array.from(this.asks.values()).sort((a, b) =>
      a.price < b.price ? -1 : a.price > b.price ? 1 : 0
    );
    return limit !== undefined ? arr.slice(0, limit) : arr;
  }

  getBestBid(): L2Level | null {
    let best: L2Level | null = null;
    for (const lvl of this.bids.values()) {
      if (best === null || lvl.price > best.price) best = lvl;
    }
    return best;
  }

  getBestAsk(): L2Level | null {
    let best: L2Level | null = null;
    for (const lvl of this.asks.values()) {
      if (best === null || lvl.price < best.price) best = lvl;
    }
    return best;
  }

  /**
   * Diagnostic only: checks whether bestBid >= bestAsk.
   * Does not reject the book because exchange semantics must govern whether
   * crossed states are transiently allowed.
   */
  isCrossed(): boolean {
    const bb = this.getBestBid();
    const ba = this.getBestAsk();
    return bb !== null && ba !== null && bb.price >= ba.price;
  }

  /**
   * Deterministic canonical SHA-256 hash over the full book state and cursor.
   * Excludes wall-clock timestamps and JS Number conversions.
   */
  computeHash(includeExtended = this._isExtended): string {
    const h = createHash('sha256');
    h.update(`init:${this._initialized ? 1 : 0}\n`);
    h.update(`epoch:${this._feedEpoch?.toString(10) ?? 'null'}\n`);
    h.update(`mseq:${this._marketSeq?.toString(10) ?? 'null'}\n`);
    h.update(`gseq:${this._globalSeq?.toString(10) ?? 'null'}\n`);
    h.update(`full:${this._isFullDepth ? 1 : 0}\n`);
    h.update(`ext:${includeExtended ? 1 : 0}\n`);
    h.update('BIDS\n');
    for (const lvl of this.getSortedBids()) {
      h.update(formatLevelForHash(lvl, includeExtended));
    }
    h.update('ASKS\n');
    for (const lvl of this.getSortedAsks()) {
      h.update(formatLevelForHash(lvl, includeExtended));
    }
    return h.digest('hex');
  }

  /**
   * Hash over levels only (ignoring cursor), useful for comparing final states.
   */
  computeLevelsHash(topN?: number, includeExtended = false): string {
    const h = createHash('sha256');
    h.update('BIDS\n');
    for (const lvl of this.getSortedBids(topN)) {
      h.update(formatLevelForHash(lvl, includeExtended));
    }
    h.update('ASKS\n');
    for (const lvl of this.getSortedAsks(topN)) {
      h.update(formatLevelForHash(lvl, includeExtended));
    }
    return h.digest('hex');
  }

  serialize(topN?: number): BookSnapshotState {
    return {
      initialized: this._initialized,
      feedEpoch: this._feedEpoch?.toString(10) ?? null,
      marketSeq: this._marketSeq?.toString(10) ?? null,
      globalSeq: this._globalSeq?.toString(10) ?? null,
      blockNumber: this._blockNumber?.toString(10) ?? null,
      blockHash: this._blockHash,
      parentBlockHash: this._parentBlockHash,
      isFullDepth: this._isFullDepth,
      isExtended: this._isExtended,
      crossedDiagnostic: this.isCrossed(),
      bidCount: this.bids.size,
      askCount: this.asks.size,
      bids: this.getSortedBids(topN).map(serializeLevel),
      asks: this.getSortedAsks(topN).map(serializeLevel),
      hash: this.computeHash()
    };
  }

  restore(state: BookSnapshotState): void {
    const nextBids = new Map<bigint, L2Level>();
    const nextAsks = new Map<bigint, L2Level>();
    for (const b of state.bids) {
      const lvl = deserializeLevel(b);
      nextBids.set(lvl.price, lvl);
    }
    for (const a of state.asks) {
      const lvl = deserializeLevel(a);
      nextAsks.set(lvl.price, lvl);
    }
    this.bids = nextBids;
    this.asks = nextAsks;
    this._initialized = state.initialized;
    this._feedEpoch = parseOptionalBigIntStrict(state.feedEpoch, 'state.feedEpoch');
    this._marketSeq = parseOptionalBigIntStrict(state.marketSeq, 'state.marketSeq');
    this._globalSeq = parseOptionalBigIntStrict(state.globalSeq, 'state.globalSeq');
    this._blockNumber = parseOptionalBigIntStrict(state.blockNumber, 'state.blockNumber');
    this._blockHash = state.blockHash;
    this._parentBlockHash = state.parentBlockHash;
    this._isFullDepth = state.isFullDepth;
    this._isExtended = state.isExtended;
  }

  clone(): L2Book {
    const copy = new L2Book();
    copy.restore(this.serialize());
    return copy;
  }
}

function normalizeLevel(lvl: L2Level, extended: boolean): L2Level {
  if (!extended) {
    return {
      price: lvl.price,
      totalSize: lvl.totalSize,
      activeSize: null,
      passiveSize: null,
      orderCount: null
    };
  }
  return {
    price: lvl.price,
    totalSize: lvl.totalSize,
    activeSize: lvl.activeSize,
    passiveSize: lvl.passiveSize,
    orderCount: lvl.orderCount
  };
}

function validateLevel(
  lvl: L2Level,
  allowZero: boolean,
  extended: boolean
): BookMutationError | null {
  if (lvl.price < 0n) {
    return { code: 'NEGATIVE_PRICE', message: `Negative price ${lvl.price}` };
  }
  if (lvl.totalSize < 0n) {
    return { code: 'NEGATIVE_SIZE', message: `Negative totalSize ${lvl.totalSize}` };
  }
  if (!allowZero && lvl.totalSize === 0n) {
    return {
      code: 'ZERO_SNAPSHOT_LEVEL',
      message: `Snapshot level at price ${lvl.price} has zero size`
    };
  }
  if (extended) {
    if (lvl.activeSize !== null && lvl.activeSize < 0n) {
      return { code: 'NEGATIVE_SIZE', message: `Negative activeSize ${lvl.activeSize}` };
    }
    if (lvl.passiveSize !== null && lvl.passiveSize < 0n) {
      return { code: 'NEGATIVE_SIZE', message: `Negative passiveSize ${lvl.passiveSize}` };
    }
    if (
      lvl.activeSize !== null &&
      lvl.passiveSize !== null &&
      lvl.activeSize + lvl.passiveSize !== lvl.totalSize
    ) {
      return {
        code: 'COMPONENT_SUM_MISMATCH',
        message: `activeSize (${lvl.activeSize}) + passiveSize (${lvl.passiveSize}) !== totalSize (${lvl.totalSize}) at price ${lvl.price}`
      };
    }
  }
  return null;
}

function formatLevelForHash(lvl: L2Level, includeExtended: boolean): string {
  const base = `${lvl.price.toString(10)}:${lvl.totalSize.toString(10)}`;
  if (!includeExtended) return `${base}\n`;
  return `${base}:${lvl.activeSize?.toString(10) ?? 'n'}:${lvl.passiveSize?.toString(10) ?? 'n'}:${lvl.orderCount ?? 'n'}\n`;
}
