import { L2Book } from '../book/index.js';
import { DecodedL2BookSnapshot, L2Level, Side } from '../protocol/index.js';

export type ComparisonStatus = 'match' | 'mismatch' | 'unmatched';

export interface LevelDiff {
  readonly side: Side;
  readonly price: string;
  readonly kind: 'missing_in_actual' | 'extra_in_actual' | 'size_mismatch' | 'component_mismatch';
  readonly expected: {
    readonly totalSize: string;
    readonly activeSize: string | null;
    readonly passiveSize: string | null;
    readonly orderCount: number | null;
  } | null;
  readonly actual: {
    readonly totalSize: string;
    readonly activeSize: string | null;
    readonly passiveSize: string | null;
    readonly orderCount: number | null;
  } | null;
}

export interface ReferenceComparisonResult {
  readonly status: ComparisonStatus;
  readonly reason: string;
  readonly comparedExtended: boolean;
  readonly comparedDepth: number;
  readonly referenceEpoch: string;
  readonly referenceMarketSeq: string;
  readonly actualEpoch: string | null;
  readonly actualMarketSeq: string | null;
  readonly diffs: readonly LevelDiff[];
}

function fmtLevel(l: L2Level) {
  return {
    totalSize: l.totalSize.toString(10),
    activeSize: l.activeSize?.toString(10) ?? null,
    passiveSize: l.passiveSize?.toString(10) ?? null,
    orderCount: l.orderCount
  };
}

/**
 * Compares a reconstructed L2Book against an ungrouped reference `l2BookSnapshot`.
 *
 * Strictly enforces cut equivalence so non-equivalent cuts or capped snapshots
 * are reported as `unmatched` (inconclusive), never false alarms or false passes.
 */
export function compareBookToReference(
  actualBook: L2Book,
  reference: DecodedL2BookSnapshot
): ReferenceComparisonResult {
  const base = {
    referenceEpoch: reference.header.feedEpoch.toString(10),
    referenceMarketSeq: reference.marketSeq.toString(10),
    actualEpoch: actualBook.feedEpoch?.toString(10) ?? null,
    actualMarketSeq: actualBook.marketSeq?.toString(10) ?? null
  };

  if (!actualBook.initialized) {
    return {
      status: 'unmatched',
      reason: 'Actual book is not initialized',
      comparedExtended: false,
      comparedDepth: 0,
      diffs: [],
      ...base
    };
  }

  if (reference.grouping !== 'none') {
    return {
      status: 'unmatched',
      reason: `Reference grouping is "${reference.grouping}", expected "none"`,
      comparedExtended: false,
      comparedDepth: 0,
      diffs: [],
      ...base
    };
  }

  if (actualBook.feedEpoch !== reference.header.feedEpoch) {
    return {
      status: 'unmatched',
      reason: `Cross-epoch cut skipped (actual=${actualBook.feedEpoch}, ref=${reference.header.feedEpoch})`,
      comparedExtended: false,
      comparedDepth: 0,
      diffs: [],
      ...base
    };
  }

  if (
    actualBook.marketSeq !== reference.marketSeq ||
    actualBook.globalSeq !== reference.globalSeq
  ) {
    return {
      status: 'unmatched',
      reason: `State cut not equivalent (actual mseq=${actualBook.marketSeq}/gseq=${actualBook.globalSeq}, ref mseq=${reference.marketSeq}/gseq=${reference.globalSeq})`,
      comparedExtended: false,
      comparedDepth: 0,
      diffs: [],
      ...base
    };
  }

  // Coverage gate: if book came from a bounded snapshot with fewer levels than requested
  if (!actualBook.isFullDepth) {
    const refDepthNeeded = Math.max(reference.bids.length, reference.asks.length);
    const actualHasEnough =
      actualBook.bidCount >= reference.bids.length &&
      actualBook.askCount >= reference.asks.length;
    if (!actualHasEnough || refDepthNeeded === 0) {
      return {
        status: 'unmatched',
        reason: `Insufficient coverage: actual book is bounded (bids=${actualBook.bidCount}, asks=${actualBook.askCount}) vs ref (bids=${reference.bids.length}, asks=${reference.asks.length})`,
        comparedExtended: false,
        comparedDepth: reference.requestedDepth,
        diffs: [],
        ...base
      };
    }
  }

  const compareExtended = actualBook.isExtended && reference.isExtended;
  const depth = reference.requestedDepth > 0 ? reference.requestedDepth : undefined;
  const actualBids = actualBook.getSortedBids(depth);
  const actualAsks = actualBook.getSortedAsks(depth);

  const diffs: LevelDiff[] = [];
  diffSide('bid', actualBids, reference.bids, compareExtended, diffs);
  diffSide('ask', actualAsks, reference.asks, compareExtended, diffs);

  if (diffs.length === 0) {
    return {
      status: 'match',
      reason: `Exact top-${reference.requestedDepth} match at epoch=${reference.header.feedEpoch} seq=${reference.marketSeq}`,
      comparedExtended: compareExtended,
      comparedDepth: reference.requestedDepth,
      diffs: [],
      ...base
    };
  }

  return {
    status: 'mismatch',
    reason: `Found ${diffs.length} level mismatch(es) at epoch=${reference.header.feedEpoch} seq=${reference.marketSeq}`,
    comparedExtended: compareExtended,
    comparedDepth: reference.requestedDepth,
    diffs,
    ...base
  };
}

function diffSide(
  side: Side,
  actual: readonly L2Level[],
  expected: readonly L2Level[],
  compareExtended: boolean,
  out: LevelDiff[]
): void {
  const actMap = new Map<bigint, L2Level>();
  for (const l of actual) actMap.set(l.price, l);
  const expMap = new Map<bigint, L2Level>();
  for (const l of expected) expMap.set(l.price, l);

  const allPrices = new Set<bigint>([...actMap.keys(), ...expMap.keys()]);
  const sortedPrices = Array.from(allPrices).sort((a, b) =>
    side === 'bid' ? (a > b ? -1 : a < b ? 1 : 0) : a < b ? -1 : a > b ? 1 : 0
  );

  for (const price of sortedPrices) {
    const a = actMap.get(price);
    const e = expMap.get(price);
    if (!a && e) {
      out.push({
        side,
        price: price.toString(10),
        kind: 'missing_in_actual',
        expected: fmtLevel(e),
        actual: null
      });
    } else if (a && !e) {
      out.push({
        side,
        price: price.toString(10),
        kind: 'extra_in_actual',
        expected: null,
        actual: fmtLevel(a)
      });
    } else if (a && e) {
      if (a.totalSize !== e.totalSize) {
        out.push({
          side,
          price: price.toString(10),
          kind: 'size_mismatch',
          expected: fmtLevel(e),
          actual: fmtLevel(a)
        });
      } else if (
        compareExtended &&
        (a.activeSize !== e.activeSize ||
          a.passiveSize !== e.passiveSize ||
          a.orderCount !== e.orderCount)
      ) {
        out.push({
          side,
          price: price.toString(10),
          kind: 'component_mismatch',
          expected: fmtLevel(e),
          actual: fmtLevel(a)
        });
      }
    }
  }
}

export interface InvariantCheckResult {
  readonly ok: boolean;
  readonly violations: readonly string[];
  readonly crossedDiagnostic: boolean;
}

export function checkBookInvariants(book: L2Book): InvariantCheckResult {
  const violations: string[] = [];
  const bids = book.getSortedBids();
  const asks = book.getSortedAsks();

  let prevBid: bigint | null = null;
  for (const b of bids) {
    if (b.price < 0n) violations.push(`Negative bid price ${b.price}`);
    if (b.totalSize <= 0n) violations.push(`Non-positive retained bid size at ${b.price}`);
    if (prevBid !== null && b.price >= prevBid) {
      violations.push(`Bid ordering/uniqueness violation: ${b.price} after ${prevBid}`);
    }
    if (
      b.activeSize !== null &&
      b.passiveSize !== null &&
      b.activeSize + b.passiveSize !== b.totalSize
    ) {
      violations.push(`Bid extended sum mismatch at ${b.price}`);
    }
    prevBid = b.price;
  }

  let prevAsk: bigint | null = null;
  for (const a of asks) {
    if (a.price < 0n) violations.push(`Negative ask price ${a.price}`);
    if (a.totalSize <= 0n) violations.push(`Non-positive retained ask size at ${a.price}`);
    if (prevAsk !== null && a.price <= prevAsk) {
      violations.push(`Ask ordering/uniqueness violation: ${a.price} after ${prevAsk}`);
    }
    if (
      a.activeSize !== null &&
      a.passiveSize !== null &&
      a.activeSize + a.passiveSize !== a.totalSize
    ) {
      violations.push(`Ask extended sum mismatch at ${a.price}`);
    }
    prevAsk = a.price;
  }

  return {
    ok: violations.length === 0,
    violations,
    crossedDiagnostic: book.isCrossed()
  };
}
