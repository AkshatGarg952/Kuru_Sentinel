export type NetworkName = 'mainnet' | 'testnet' | 'local';
export type ViewCode = 'f' | 'v' | 'p';
export type Side = 'bid' | 'ask';
export type GroupingMode = 'none' | 'tick' | 'sf';

export const KXMD_MAGIC = 'KXMD';
export const KXMD_HEADER_SIZE = 16;
export const KXMD_SUPPORTED_VERSION = 1;

export const U64_MAX = (1n << 64n) - 1n;
export const U128_MAX = (1n << 128n) - 1n;

export enum KxmdMessageKind {
  L2Snapshot = 1,
  L2Delta = 2,
  L2BookSnapshot = 3,
  BranchDropped = 4
}

export const VIEW_TO_BYTE: Record<ViewCode, number> = {
  f: 0,
  v: 1,
  p: 2
};

export const BYTE_TO_VIEW: Record<number, ViewCode> = {
  0: 'f',
  1: 'v',
  2: 'p'
};

export const KXMD_FLAG_EXTENDED = 0x01;
export const KXMD_FLAG_FULL_DEPTH = 0x02;
export const KXMD_FLAG_HAS_PREV_SEQ = 0x04;
export const KXMD_FLAG_ALL_KNOWN = KXMD_FLAG_EXTENDED | KXMD_FLAG_FULL_DEPTH | KXMD_FLAG_HAS_PREV_SEQ;

export interface StreamScope {
  readonly network: NetworkName;
  readonly market: string; // lowercase contract address or canonical id
  readonly view: ViewCode;
  readonly topic: string; // e.g. 'l2Delta@f' or 'l2Book@f@500'
}

export function streamScopeKey(scope: StreamScope): string {
  return `${scope.network}:${scope.market.toLowerCase()}:${scope.view}:${scope.topic}`;
}

export interface StreamCursor {
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly globalSeq: bigint;
}

export interface L2Level {
  readonly price: bigint;
  readonly totalSize: bigint;
  readonly activeSize: bigint | null;
  readonly passiveSize: bigint | null;
  readonly orderCount: number | null;
}

export interface L2DeltaRecord extends L2Level {
  readonly side: Side;
}

export interface KxmdHeader {
  readonly magic: string;
  readonly version: number;
  readonly kind: KxmdMessageKind;
  readonly view: ViewCode;
  readonly flags: number;
  readonly feedEpoch: bigint;
}

export interface DecodedL2Snapshot {
  readonly kind: 'l2Snapshot';
  readonly header: KxmdHeader;
  readonly marketSeq: bigint;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly blockHash: string;
  readonly parentBlockHash: string;
  readonly isFullDepth: boolean;
  readonly isExtended: boolean;
  readonly bids: readonly L2Level[];
  readonly asks: readonly L2Level[];
  readonly decoderId: string;
  readonly frameHash: string;
}

export interface DecodedL2Delta {
  readonly kind: 'l2Delta';
  readonly header: KxmdHeader;
  readonly marketSeq: bigint;
  readonly prevMarketSeq: bigint | null;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly blockHash: string;
  readonly parentBlockHash: string;
  readonly isExtended: boolean;
  readonly records: readonly L2DeltaRecord[];
  readonly decoderId: string;
  readonly frameHash: string;
}

export interface DecodedL2BookSnapshot {
  readonly kind: 'l2BookSnapshot';
  readonly header: KxmdHeader;
  readonly marketSeq: bigint;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly grouping: GroupingMode;
  readonly requestedDepth: number;
  readonly isExtended: boolean;
  readonly bids: readonly L2Level[];
  readonly asks: readonly L2Level[];
  readonly decoderId: string;
  readonly frameHash: string;
}

export interface DecodedBranchDropped {
  readonly kind: 'branchDropped';
  readonly header: KxmdHeader;
  readonly marketSeq: bigint;
  readonly prevMarketSeq: bigint | null;
  readonly globalSeq: bigint;
  readonly droppedBlockNumber: bigint;
  readonly droppedBlockHash: string;
  readonly survivingHeadBlockNumber: bigint;
  readonly survivingHeadBlockHash: string;
  readonly decoderId: string;
  readonly frameHash: string;
}

export type DecodedKxmdPayload =
  | DecodedL2Snapshot
  | DecodedL2Delta
  | DecodedL2BookSnapshot
  | DecodedBranchDropped;

export interface DecodedEnvelope {
  readonly subId: number;
  readonly payload: DecodedKxmdPayload;
  readonly rawLength: number;
}

export type DecodeErrorCode =
  | 'ENVELOPE_TRUNCATED'
  | 'INVALID_MAGIC'
  | 'UNSUPPORTED_VERSION'
  | 'UNKNOWN_KIND'
  | 'UNKNOWN_VIEW'
  | 'UNKNOWN_FLAGS'
  | 'FRAME_TRUNCATED'
  | 'TRAILING_BYTES'
  | 'INVALID_SIDE'
  | 'INVALID_GROUPING'
  | 'DUPLICATE_LEVEL_IN_FRAME'
  | 'UNORDERED_SNAPSHOT_LEVELS'
  | 'ZERO_SNAPSHOT_LEVEL'
  | 'COUNT_LIMIT_EXCEEDED';

export class ProtocolDecodeError extends Error {
  readonly code: DecodeErrorCode;
  readonly offset: number | undefined;

  constructor(code: DecodeErrorCode, message: string, offset?: number) {
    super(`[${code}] ${message}`);
    this.name = 'ProtocolDecodeError';
    this.code = code;
    this.offset = offset;
  }
}

export interface WireDecoderAdapter {
  readonly decoderId: string;
  readonly supportedVersions: readonly number[];
  decodeEnvelope(raw: Uint8Array): DecodedEnvelope;
}

// --- JSON control messages ---

export type ClientControlMessage =
  | {
      readonly op: 'sub';
      readonly id: number;
      readonly t: string;
      readonly m: string;
      readonly feedEpoch?: bigint;
      readonly seq?: bigint;
      readonly n?: number;
      readonly g?: GroupingMode;
      readonly e?: boolean;
    }
  | {
      readonly op: 'unsub';
      readonly id: number;
    }
  | {
      readonly op: 'ping';
      readonly id: number;
      readonly ts?: string;
    };

export type ServerControlMessage =
  | {
      readonly op: 'ack';
      readonly id: number;
      readonly feedEpoch: bigint;
      readonly topic?: string;
      readonly market?: string;
      readonly seq?: bigint;
    }
  | {
      readonly op: 'pong';
      readonly id: number;
      readonly feedEpoch: bigint;
      readonly ts?: string;
    }
  | {
      readonly op: 'err';
      readonly id?: number;
      readonly code: string;
      readonly message: string;
      readonly feedEpoch: bigint;
    }
  | {
      readonly op: 'resync';
      readonly id?: number;
      readonly t: string;
      readonly m: string;
      readonly reason: string;
      readonly feedEpoch: bigint;
    }
  | {
      readonly op: 'resub';
      readonly id?: number;
      readonly t: string;
      readonly m: string;
      readonly reason: string;
      readonly feedEpoch: bigint;
    };

export interface MarketMetadata {
  readonly address: string;
  readonly symbol: string;
  readonly baseAsset: string;
  readonly quoteAsset: string;
  readonly baseDecimals: number;
  readonly quoteDecimals: number;
  readonly pricePrecision: number;
  readonly sizePrecision: number;
  readonly tickSize: bigint;
  readonly status: string;
}
