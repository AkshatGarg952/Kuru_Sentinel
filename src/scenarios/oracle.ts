import { createHash } from 'node:crypto';
import {
  DecodedL2BookSnapshot,
  GroupingMode,
  L2DeltaRecord,
  L2Level,
  ViewCode,
  decodeKxmdPayload,
  encodeBranchDroppedFrame,
  encodeL2BookSnapshotFrame,
  encodeL2DeltaFrame,
  encodeL2SnapshotFrame,
  wrapEnvelope
} from '../protocol/index.js';

export function createSeededRng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state |= 0;
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export function deterministicBlockHash(tag: string): string {
  return `0x${createHash('sha256').update(tag).digest('hex')}`;
}

interface OracleRow {
  price: bigint;
  totalSize: bigint;
  activeSize: bigint | null;
  passiveSize: bigint | null;
  orderCount: number | null;
}

/**
 * Independent reference order-book oracle.
 *
 * Intentionally implemented using sorted arrays (NOT `L2Book`'s Map logic)
 * so client-under-test defects cannot mask themselves against shared code.
 */
export class IndependentOracleBook {
  private bidRows: OracleRow[] = [];
  private askRows: OracleRow[] = [];
  feedEpoch: bigint;
  marketSeq: bigint;
  globalSeq: bigint;
  blockNumber: bigint;
  blockHash: string;
  parentBlockHash: string;
  readonly isExtended: boolean;
  readonly view: ViewCode;

  constructor(opts: {
    view?: ViewCode;
    feedEpoch?: bigint;
    initialMarketSeq?: bigint;
    initialGlobalSeq?: bigint;
    initialBlockNumber?: bigint;
    isExtended?: boolean;
  } = {}) {
    this.view = opts.view ?? 'f';
    this.feedEpoch = opts.feedEpoch ?? 0n;
    this.marketSeq = opts.initialMarketSeq ?? 100n;
    this.globalSeq = opts.initialGlobalSeq ?? 1000n;
    this.blockNumber = opts.initialBlockNumber ?? 50_000_000n;
    this.parentBlockHash = deterministicBlockHash(`genesis:${this.feedEpoch}`);
    this.blockHash = deterministicBlockHash(`block:${this.feedEpoch}:${this.blockNumber}:${this.marketSeq}`);
    this.isExtended = opts.isExtended ?? true;
  }

  seedLevels(bids: readonly L2Level[], asks: readonly L2Level[]): void {
    this.bidRows = bids
      .filter((l) => l.totalSize > 0n)
      .map((l) => ({ ...l }))
      .sort((a, b) => (a.price > b.price ? -1 : a.price < b.price ? 1 : 0));
    this.askRows = asks
      .filter((l) => l.totalSize > 0n)
      .map((l) => ({ ...l }))
      .sort((a, b) => (a.price < b.price ? -1 : a.price > b.price ? 1 : 0));
  }

  private mutateArray(rows: OracleRow[], rec: L2DeltaRecord): OracleRow[] {
    const filtered = rows.filter((r) => r.price !== rec.price);
    if (rec.totalSize > 0n) {
      filtered.push({
        price: rec.price,
        totalSize: rec.totalSize,
        activeSize: this.isExtended ? rec.activeSize : null,
        passiveSize: this.isExtended ? rec.passiveSize : null,
        orderCount: this.isExtended ? rec.orderCount : null
      });
    }
    return filtered.sort((a, b) =>
      rec.side === 'bid'
        ? a.price > b.price ? -1 : a.price < b.price ? 1 : 0
        : a.price < b.price ? -1 : a.price > b.price ? 1 : 0
    );
  }

  applyAndEncodeDelta(
    subId: number,
    records: readonly L2DeltaRecord[],
    seqStep = 1n,
    overrideBlock?: { blockNumber: bigint; blockHash: string; parentBlockHash: string }
  ): { envelope: Uint8Array; payload: Uint8Array; marketSeq: bigint; prevMarketSeq: bigint; globalSeq: bigint } {
    const prevMarketSeq = this.marketSeq;
    const nextMarketSeq = prevMarketSeq + seqStep;
    const nextGlobalSeq = this.globalSeq + seqStep;
    const prevHash = this.blockHash;
    const nextBlockNum = overrideBlock?.blockNumber ?? this.blockNumber + 1n;
    const nextParentHash = overrideBlock?.parentBlockHash ?? prevHash;
    const nextHash =
      overrideBlock?.blockHash ??
      deterministicBlockHash(`block:${this.feedEpoch}:${nextBlockNum}:${nextMarketSeq}`);

    for (const rec of records) {
      if (rec.side === 'bid') this.bidRows = this.mutateArray(this.bidRows, rec);
      else this.askRows = this.mutateArray(this.askRows, rec);
    }

    this.marketSeq = nextMarketSeq;
    this.globalSeq = nextGlobalSeq;
    this.blockNumber = nextBlockNum;
    this.parentBlockHash = nextParentHash;
    this.blockHash = nextHash;

    const payload = encodeL2DeltaFrame({
      view: this.view,
      feedEpoch: this.feedEpoch,
      marketSeq: this.marketSeq,
      prevMarketSeq,
      globalSeq: this.globalSeq,
      blockNumber: this.blockNumber,
      blockHash: this.blockHash,
      parentBlockHash: this.parentBlockHash,
      isExtended: this.isExtended,
      records
    });

    return {
      envelope: wrapEnvelope(subId, payload),
      payload,
      marketSeq: this.marketSeq,
      prevMarketSeq,
      globalSeq: this.globalSeq
    };
  }

  encodeSnapshot(
    subId: number,
    isFullDepth = true,
    maxDepth?: number
  ): { envelope: Uint8Array; payload: Uint8Array; marketSeq: bigint; globalSeq: bigint } {
    const bids = maxDepth !== undefined ? this.bidRows.slice(0, maxDepth) : this.bidRows;
    const asks = maxDepth !== undefined ? this.askRows.slice(0, maxDepth) : this.askRows;
    const payload = encodeL2SnapshotFrame({
      view: this.view,
      feedEpoch: this.feedEpoch,
      marketSeq: this.marketSeq,
      globalSeq: this.globalSeq,
      blockNumber: this.blockNumber,
      blockHash: this.blockHash,
      parentBlockHash: this.parentBlockHash,
      isFullDepth,
      isExtended: this.isExtended,
      bids,
      asks
    });
    return {
      envelope: wrapEnvelope(subId, payload),
      payload,
      marketSeq: this.marketSeq,
      globalSeq: this.globalSeq
    };
  }

  encodeReferenceBookSnapshot(
    subId: number,
    requestedDepth = 20,
    grouping: GroupingMode = 'none',
    overrideExtended?: boolean
  ): { envelope: Uint8Array; decoded: DecodedL2BookSnapshot } {
    const isExtended = overrideExtended ?? this.isExtended;
    const bids = this.bidRows.slice(0, requestedDepth).map((l) =>
      isExtended
        ? { ...l }
        : { ...l, activeSize: null, passiveSize: null, orderCount: null }
    );
    const asks = this.askRows.slice(0, requestedDepth).map((l) =>
      isExtended
        ? { ...l }
        : { ...l, activeSize: null, passiveSize: null, orderCount: null }
    );
    const payload = encodeL2BookSnapshotFrame({
      view: this.view,
      feedEpoch: this.feedEpoch,
      marketSeq: this.marketSeq,
      globalSeq: this.globalSeq,
      blockNumber: this.blockNumber,
      grouping,
      requestedDepth,
      isExtended,
      bids,
      asks
    });
    const decoded = decodeKxmdPayload(payload) as DecodedL2BookSnapshot;
    return { envelope: wrapEnvelope(subId, payload), decoded };
  }

  encodeBranchDropped(
    subId: number,
    droppedBlockNumber: bigint,
    droppedBlockHash: string,
    survivingHeadBlockNumber: bigint,
    survivingHeadBlockHash: string,
    seqStep = 1n
  ): Uint8Array {
    const prevMarketSeq = this.marketSeq;
    this.marketSeq = prevMarketSeq + seqStep;
    this.globalSeq = this.globalSeq + seqStep;
    const payload = encodeBranchDroppedFrame({
      view: this.view,
      feedEpoch: this.feedEpoch,
      marketSeq: this.marketSeq,
      prevMarketSeq,
      globalSeq: this.globalSeq,
      droppedBlockNumber,
      droppedBlockHash,
      survivingHeadBlockNumber,
      survivingHeadBlockHash
    });
    return wrapEnvelope(subId, payload);
  }

  switchEpoch(newEpoch: bigint, newMarketSeq = 1n): void {
    this.feedEpoch = newEpoch;
    this.marketSeq = newMarketSeq;
    this.globalSeq = this.globalSeq + 100n;
    this.blockNumber = this.blockNumber + 1n;
    this.parentBlockHash = this.blockHash;
    this.blockHash = deterministicBlockHash(`block:${this.feedEpoch}:${this.blockNumber}:${this.marketSeq}`);
  }

  getBids(): L2Level[] {
    return this.bidRows.map((r) => ({ ...r }));
  }

  getAsks(): L2Level[] {
    return this.askRows.map((r) => ({ ...r }));
  }

  computeCanonicalHash(includeExtended = this.isExtended): string {
    const h = createHash('sha256');
    h.update(`init:1\n`);
    h.update(`epoch:${this.feedEpoch.toString(10)}\n`);
    h.update(`mseq:${this.marketSeq.toString(10)}\n`);
    h.update(`gseq:${this.globalSeq.toString(10)}\n`);
    h.update(`full:1\n`);
    h.update(`ext:${includeExtended ? 1 : 0}\n`);
    h.update('BIDS\n');
    for (const l of this.bidRows) {
      h.update(
        includeExtended
          ? `${l.price}:${l.totalSize}:${l.activeSize ?? 'n'}:${l.passiveSize ?? 'n'}:${l.orderCount ?? 'n'}\n`
          : `${l.price}:${l.totalSize}\n`
      );
    }
    h.update('ASKS\n');
    for (const l of this.askRows) {
      h.update(
        includeExtended
          ? `${l.price}:${l.totalSize}:${l.activeSize ?? 'n'}:${l.passiveSize ?? 'n'}:${l.orderCount ?? 'n'}\n`
          : `${l.price}:${l.totalSize}\n`
      );
    }
    return h.digest('hex');
  }
}

export function makeExtendedLevel(price: bigint, activeSize: bigint, passiveSize: bigint, orderCount: number): L2Level {
  return {
    price,
    totalSize: activeSize + passiveSize,
    activeSize,
    passiveSize,
    orderCount
  };
}

export function makeStandardMonUsdcLevels(extended = true): { bids: L2Level[]; asks: L2Level[] } {
  // Prices scaled by 1e6 (USDC quote ticks), sizes scaled by 1e9 (native units)
  const bids: L2Level[] = [];
  const asks: L2Level[] = [];
  for (let i = 0; i < 6; i++) {
    const bPrice = 4_250_000n - BigInt(i) * 10_000n;
    const bActive = BigInt(100 + i * 25) * 1_000_000_000n;
    const bPassive = BigInt(50 + i * 10) * 1_000_000_000n;
    bids.push(
      extended
        ? makeExtendedLevel(bPrice, bActive, bPassive, 2 + i)
        : { price: bPrice, totalSize: bActive + bPassive, activeSize: null, passiveSize: null, orderCount: null }
    );
    const aPrice = 4_260_000n + BigInt(i) * 10_000n;
    const aActive = BigInt(90 + i * 20) * 1_000_000_000n;
    const aPassive = BigInt(40 + i * 15) * 1_000_000_000n;
    asks.push(
      extended
        ? makeExtendedLevel(aPrice, aActive, aPassive, 1 + i)
        : { price: aPrice, totalSize: aActive + aPassive, activeSize: null, passiveSize: null, orderCount: null }
    );
  }
  return { bids, asks };
}
