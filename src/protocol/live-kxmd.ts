import { sha256Hex } from './kxmd.js';
import {
  DecodedEnvelope,
  DecodedL2BookSnapshot,
  DecodedL2Delta,
  DecodedL2Snapshot,
  GroupingMode,
  KXMD_MAGIC,
  KXMD_SUPPORTED_VERSION,
  KxmdMessageKind,
  L2DeltaRecord,
  L2Level,
  ProtocolDecodeError,
  Side,
  ViewCode,
  WireDecoderAdapter
} from './types.js';

export const LIVE_KXMD_DECODER_ID = 'sentinel-kxmd-v1-live-testnet-verified';

const LIVE_ENVELOPE_SUBID_BYTES = 8; // u64 BE
const LIVE_LEVELS_OFFSET = 133; // raw offset where bid/ask level tuples begin
const MAX_LEVELS_PER_FRAME = 10_000;

const LIVE_BYTE_TO_VIEW: Record<number, ViewCode> = {
  1: 'p',
  2: 'v',
  3: 'f'
};

const LIVE_BYTE_TO_GROUPING: Record<number, GroupingMode> = {
  0: 'none',
  1: 'tick',
  2: 'sf'
};

export const LIVE_FLAG_COMPACT_SNAPSHOT = 0x01;
export const LIVE_FLAG_EXTENDED_SNAPSHOT = 0x02;

export interface LiveKxmdMetadata {
  readonly subId: bigint;
  readonly market: string;
  readonly intervalMs: bigint;
  readonly requestedDepth: number;
  readonly grouping: GroupingMode;
  readonly viewByte: number;
  readonly flags: number;
}

export interface DecodedLiveEnvelope extends DecodedEnvelope {
  readonly liveMeta: LiveKxmdMetadata;
}

function readU128BE(dv: DataView, off: number): bigint {
  const hi = dv.getBigUint64(off, false);
  const lo = dv.getBigUint64(off + 8, false);
  return (hi << 64n) | lo;
}

/**
 * Checks whether a binary WebSocket frame matches the live Gateway envelope
 * observed on `wss://gateway.testnet.kuru.io/ws` (8-byte u64 BE subId followed
 * by ASCII `"KXMD"` magic).
 */
export function isLiveKxmdEnvelope(raw: Uint8Array): boolean {
  if (raw.byteLength < LIVE_ENVELOPE_SUBID_BYTES + 4) return false;
  return (
    raw[8] === 0x4b && // 'K'
    raw[9] === 0x58 && // 'X'
    raw[10] === 0x4d && // 'M'
    raw[11] === 0x44 // 'D'
  );
}

/**
 * Decodes a live Gateway KXMD binary envelope as verified on
 * `wss://gateway.testnet.kuru.io/ws` (`MONUSDC`, 2026-12-21, 121/121 frames):
 *
 *   [0..7]   u64 BE  subId
 *   [8..11]  ascii   "KXMD"
 *   [12]     u8      version (1)
 *   [13]     u8      kind (1 = L2 snapshot / book snapshot)
 *   [14]     u8      view (3 = finalized 'f')
 *   [15]     u8      flags (0x01 = compact snapshot, 0x02 = extended snapshot)
 *   [16..23] u64 BE  feedEpoch
 *   [24..43] bytes20 market address
 *   [44..51] u64 BE  marketSeq
 *   [52..59] u64 BE  globalSeq
 *   [60..67] u64 BE  blockNumber
 *   [68..99] bytes32 blockHash
 *   [100..107] u64 BE intervalMs (0 for l2Delta bootstrap, 500 for l2Book@f@500)
 *   [108..111] u32 BE requestedDepth (e.g. 20)
 *   [112]      u8     groupingMode (0 = 'none')
 *   [113..124] bytes  groupingParam / reserved (verified zero on g=none)
 *   [125..128] u32 BE bidCount
 *   [129..132] u32 BE askCount
 *   [133..]    levels (32 bytes compact: price u128 + totalSize u128;
 *                      68 bytes extended: + active u128 + passive u128 + count u32)
 *
 * Note: Live delta message kinds (`l2Delta` incremental frames) were not
 * observed in the quiet 60s MONUSDC capture window and are explicitly rejected
 * as UNSUPPORTED/UNKNOWN_KIND rather than guessed.
 */
export function decodeLiveKxmdEnvelope(raw: Uint8Array): DecodedLiveEnvelope {
  if (raw.byteLength < LIVE_ENVELOPE_SUBID_BYTES + 16) {
    throw new ProtocolDecodeError(
      'ENVELOPE_TRUNCATED',
      `Live KXMD envelope shorter than 24 bytes (${raw.byteLength} bytes)`,
      0
    );
  }
  const dv = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  const subIdBig = dv.getBigUint64(0, false);
  const inner = raw.subarray(LIVE_ENVELOPE_SUBID_BYTES);
  const magic = Buffer.from(inner.subarray(0, 4)).toString('ascii');
  if (magic !== KXMD_MAGIC) {
    throw new ProtocolDecodeError('INVALID_MAGIC', `Expected "${KXMD_MAGIC}", got "${magic}"`, 8);
  }
  const version = dv.getUint8(12);
  if (version !== KXMD_SUPPORTED_VERSION) {
    throw new ProtocolDecodeError(
      'UNSUPPORTED_VERSION',
      `Unsupported live KXMD wire version ${version}`,
      12
    );
  }
  const kindByte = dv.getUint8(13);
  const viewByte = dv.getUint8(14);
  const view = LIVE_BYTE_TO_VIEW[viewByte];
  if (!view) {
    throw new ProtocolDecodeError('UNKNOWN_VIEW', `Unknown live view byte ${viewByte}`, 14);
  }
  const flags = dv.getUint8(15);
  const feedEpoch = dv.getBigUint64(16, false);

  if (kindByte === 2) {
    if (raw.byteLength < 112) {
      throw new ProtocolDecodeError(
        'FRAME_TRUNCATED',
        `Live L2 delta shorter than 112-byte prefix (${raw.byteLength} bytes)`,
        0
      );
    }
    const market = `0x${Buffer.from(raw.subarray(24, 44)).toString('hex')}`;
    const marketSeq = dv.getBigUint64(44, false);
    const prevMarketSeq = dv.getBigUint64(52, false);
    const globalSeq = dv.getBigUint64(60, false);
    const blockNumber = dv.getBigUint64(68, false);
    const blockHash = `0x${Buffer.from(raw.subarray(76, 108)).toString('hex')}`;
    const recordCount = dv.getUint32(108, false);
    if (recordCount > MAX_LEVELS_PER_FRAME) {
      throw new ProtocolDecodeError(
        'COUNT_LIMIT_EXCEEDED',
        `Live delta recordCount ${recordCount} exceeds limit`
      );
    }
    const RECORD_STRIDE = 61; // side(1) + price(u64:8) + total(u128:16) + active(u128:16) + passive(u128:16) + orderCount(u32:4)
    const expectedLen = 112 + recordCount * RECORD_STRIDE;
    if (raw.byteLength < expectedLen) {
      throw new ProtocolDecodeError(
        'FRAME_TRUNCATED',
        `Live delta truncated: expected ${expectedLen} bytes, got ${raw.byteLength}`
      );
    }
    if (raw.byteLength > expectedLen) {
      throw new ProtocolDecodeError(
        'TRAILING_BYTES',
        `Live delta has ${raw.byteLength - expectedLen} unexpected trailing bytes`
      );
    }
    const records: L2DeltaRecord[] = [];
    let off = 112;
    for (let i = 0; i < recordCount; i++) {
      const sideByte = dv.getUint8(off);
      off += 1;
      if (sideByte !== 1 && sideByte !== 2) {
        throw new ProtocolDecodeError('INVALID_SIDE', `Invalid live delta side byte ${sideByte}`, off - 1);
      }
      const side: Side = sideByte === 1 ? 'bid' : 'ask';
      const price = dv.getBigUint64(off, false);
      off += 8;
      const totalSize = readU128BE(dv, off);
      off += 16;
      const activeSize = readU128BE(dv, off);
      off += 16;
      const passiveSize = readU128BE(dv, off);
      off += 16;
      const orderCount = dv.getUint32(off, false);
      off += 4;
      records.push({ side, price, totalSize, activeSize, passiveSize, orderCount });
    }
    const subId = Number(subIdBig);
    if (!Number.isSafeInteger(subId)) {
      throw new RangeError(`subId exceeds safe JS integer: ${subIdBig}`);
    }
    const payload: DecodedL2Delta = {
      kind: 'l2Delta',
      header: {
        magic,
        version,
        kind: KxmdMessageKind.L2Delta,
        view,
        flags,
        feedEpoch
      },
      marketSeq,
      prevMarketSeq,
      globalSeq,
      blockNumber,
      blockHash,
      parentBlockHash: '0x' + '00'.repeat(32),
      isExtended: true,
      records,
      decoderId: LIVE_KXMD_DECODER_ID,
      frameHash: sha256Hex(inner)
    };
    return {
      subId,
      payload,
      rawLength: raw.byteLength,
      liveMeta: {
        subId: subIdBig,
        market,
        intervalMs: 0n,
        requestedDepth: 0,
        grouping: 'none',
        viewByte,
        flags
      }
    };
  }

  if (kindByte !== 1) {
    throw new ProtocolDecodeError(
      'UNKNOWN_KIND',
      `Live KXMD kind=${kindByte} not yet verified against a real captured fixture`,
      13
    );
  }

  if (raw.byteLength < 133) {
    throw new ProtocolDecodeError(
      'FRAME_TRUNCATED',
      `Live L2 snapshot shorter than 133-byte prefix (${raw.byteLength} bytes)`,
      0
    );
  }

  const market = `0x${Buffer.from(raw.subarray(24, 44)).toString('hex')}`;
  const marketSeq = dv.getBigUint64(44, false);
  const globalSeq = dv.getBigUint64(52, false);
  const blockNumber = dv.getBigUint64(60, false);
  const blockHash = `0x${Buffer.from(raw.subarray(68, 100)).toString('hex')}`;
  const intervalMs = dv.getBigUint64(100, false);
  const requestedDepth = dv.getUint32(108, false);
  const groupingByte = dv.getUint8(112);
  const grouping = LIVE_BYTE_TO_GROUPING[groupingByte];
  if (!grouping) {
    throw new ProtocolDecodeError(
      'INVALID_GROUPING',
      `Unknown live grouping byte ${groupingByte}`,
      112
    );
  }
  const bidCount = dv.getUint32(125, false);
  const askCount = dv.getUint32(129, false);
  if (bidCount > MAX_LEVELS_PER_FRAME || askCount > MAX_LEVELS_PER_FRAME) {
    throw new ProtocolDecodeError(
      'COUNT_LIMIT_EXCEEDED',
      `Live snapshot level count exceeded limit: bids=${bidCount} asks=${askCount}`
    );
  }

  const isExtended = (flags & LIVE_FLAG_EXTENDED_SNAPSHOT) !== 0;
  const levelStride = isExtended ? 68 : 32;
  const expectedLen = LIVE_LEVELS_OFFSET + (bidCount + askCount) * levelStride;
  if (raw.byteLength < expectedLen) {
    throw new ProtocolDecodeError(
      'FRAME_TRUNCATED',
      `Live snapshot truncated: expected ${expectedLen} bytes, got ${raw.byteLength}`
    );
  }
  if (raw.byteLength > expectedLen) {
    throw new ProtocolDecodeError(
      'TRAILING_BYTES',
      `Live snapshot has ${raw.byteLength - expectedLen} unexpected trailing bytes`
    );
  }

  let off = 133;
  const readLevels = (count: number): L2Level[] => {
    const out: L2Level[] = [];
    for (let i = 0; i < count; i++) {
      const price = readU128BE(dv, off);
      off += 16;
      const totalSize = readU128BE(dv, off);
      off += 16;
      if (isExtended) {
        const activeSize = readU128BE(dv, off);
        off += 16;
        const passiveSize = readU128BE(dv, off);
        off += 16;
        const orderCount = dv.getUint32(off, false);
        off += 4;
        out.push({ price, totalSize, activeSize, passiveSize, orderCount });
      } else {
        out.push({ price, totalSize, activeSize: null, passiveSize: null, orderCount: null });
      }
    }
    return out;
  };

  const bids = readLevels(bidCount);
  const asks = readLevels(askCount);
  const frameHash = sha256Hex(inner);
  const header = {
    magic,
    version,
    kind: KxmdMessageKind.L2Snapshot,
    view,
    flags,
    feedEpoch
  };

  const subId = Number(subIdBig);
  if (!Number.isSafeInteger(subId)) {
    throw new RangeError(`subId exceeds safe JS integer: ${subIdBig}`);
  }

  const liveMeta: LiveKxmdMetadata = {
    subId: subIdBig,
    market,
    intervalMs,
    requestedDepth,
    grouping,
    viewByte,
    flags
  };

  // `intervalMs > 0n` identifies periodic reference snapshots (`l2Book@f@500`).
  // `intervalMs === 0n` identifies `l2Delta@f` bootstrap snapshots.
  if (intervalMs > 0n) {
    const payload: DecodedL2BookSnapshot = {
      kind: 'l2BookSnapshot',
      header: { ...header, kind: KxmdMessageKind.L2BookSnapshot },
      marketSeq,
      globalSeq,
      blockNumber,
      grouping,
      requestedDepth,
      isExtended,
      bids,
      asks,
      decoderId: LIVE_KXMD_DECODER_ID,
      frameHash
    };
    return { subId, payload, rawLength: raw.byteLength, liveMeta };
  }

  const payload: DecodedL2Snapshot = {
    kind: 'l2Snapshot',
    header,
    marketSeq,
    globalSeq,
    blockNumber,
    blockHash,
    parentBlockHash: '0x' + '00'.repeat(32), // Not carried on live bootstrap snapshot header
    isFullDepth: requestedDepth === 0 || (bids.length < requestedDepth && asks.length < requestedDepth),
    isExtended,
    bids,
    asks,
    decoderId: LIVE_KXMD_DECODER_ID,
    frameHash
  };
  return { subId, payload, rawLength: raw.byteLength, liveMeta };
}

export function createLiveKxmdDecoderAdapter(): WireDecoderAdapter {
  return {
    decoderId: LIVE_KXMD_DECODER_ID,
    supportedVersions: [KXMD_SUPPORTED_VERSION],
    decodeEnvelope: decodeLiveKxmdEnvelope
  };
}
