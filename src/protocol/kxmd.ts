import { createHash } from 'node:crypto';
import {
  BYTE_TO_VIEW,
  DecodedBranchDropped,
  DecodedEnvelope,
  DecodedKxmdPayload,
  DecodedL2BookSnapshot,
  DecodedL2Delta,
  DecodedL2Snapshot,
  GroupingMode,
  KXMD_FLAG_ALL_KNOWN,
  KXMD_FLAG_EXTENDED,
  KXMD_FLAG_FULL_DEPTH,
  KXMD_FLAG_HAS_PREV_SEQ,
  KXMD_HEADER_SIZE,
  KXMD_MAGIC,
  KXMD_SUPPORTED_VERSION,
  KxmdHeader,
  KxmdMessageKind,
  L2DeltaRecord,
  L2Level,
  ProtocolDecodeError,
  Side,
  U128_MAX,
  U64_MAX,
  VIEW_TO_BYTE,
  ViewCode,
  WireDecoderAdapter
} from './types.js';

export const SYNTHETIC_DECODER_ID = 'sentinel-kxmd-v1-synthetic';
const MAX_LEVELS_PER_FRAME = 10_000;
const HASH_BYTES = 32;

const GROUPING_TO_BYTE: Record<GroupingMode, number> = {
  none: 0,
  tick: 1,
  sf: 2
};

const BYTE_TO_GROUPING: Record<number, GroupingMode> = {
  0: 'none',
  1: 'tick',
  2: 'sf'
};

export function sha256Hex(bytes: Uint8Array): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function assertU64(v: bigint, label: string): void {
  if (v < 0n || v > U64_MAX) {
    throw new RangeError(`${label} out of u64 range: ${v}`);
  }
}

function assertU128(v: bigint, label: string): void {
  if (v < 0n || v > U128_MAX) {
    throw new RangeError(`${label} out of u128 range: ${v}`);
  }
}

function hexToBytes32(hex: string): Uint8Array {
  const clean = hex.startsWith('0x') ? hex.slice(2) : hex;
  if (!/^[0-9a-fA-F]{64}$/.test(clean)) {
    throw new RangeError(`Expected 32-byte hex hash, got "${hex}"`);
  }
  return Buffer.from(clean, 'hex');
}

function bytes32ToHex(bytes: Uint8Array): string {
  return `0x${Buffer.from(bytes).toString('hex')}`;
}

class BinaryWriter {
  private chunks: Buffer[] = [];
  private total = 0;

  writeU8(v: number): void {
    const b = Buffer.allocUnsafe(1);
    b.writeUInt8(v, 0);
    this.push(b);
  }

  writeU32BE(v: number): void {
    const b = Buffer.allocUnsafe(4);
    b.writeUInt32BE(v, 0);
    this.push(b);
  }

  writeU64BE(v: bigint): void {
    assertU64(v, 'u64');
    const b = Buffer.allocUnsafe(8);
    b.writeBigUInt64BE(v, 0);
    this.push(b);
  }

  writeU128BE(v: bigint): void {
    assertU128(v, 'u128');
    const b = Buffer.allocUnsafe(16);
    b.writeBigUInt64BE(v >> 64n, 0);
    b.writeBigUInt64BE(v & U64_MAX, 8);
    this.push(b);
  }

  writeAscii(str: string): void {
    this.push(Buffer.from(str, 'ascii'));
  }

  writeBytes(bytes: Uint8Array): void {
    this.push(Buffer.from(bytes));
  }

  private push(b: Buffer): void {
    this.chunks.push(b);
    this.total += b.length;
  }

  finish(): Uint8Array {
    return Buffer.concat(this.chunks, this.total);
  }
}

class BinaryReader {
  private readonly view: DataView;
  private readonly bytes: Uint8Array;
  private offset = 0;

  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  get position(): number {
    return this.offset;
  }

  get remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  private ensure(n: number): void {
    if (this.remaining < n) {
      throw new ProtocolDecodeError(
        'FRAME_TRUNCATED',
        `Needed ${n} bytes at offset ${this.offset}, only ${this.remaining} remaining`,
        this.offset
      );
    }
  }

  readU8(): number {
    this.ensure(1);
    const v = this.view.getUint8(this.offset);
    this.offset += 1;
    return v;
  }

  readU32BE(): number {
    this.ensure(4);
    const v = this.view.getUint32(this.offset, false);
    this.offset += 4;
    return v;
  }

  readU64BE(): bigint {
    this.ensure(8);
    const v = this.view.getBigUint64(this.offset, false);
    this.offset += 8;
    return v;
  }

  readU128BE(): bigint {
    this.ensure(16);
    const hi = this.view.getBigUint64(this.offset, false);
    const lo = this.view.getBigUint64(this.offset + 8, false);
    this.offset += 16;
    return (hi << 64n) | lo;
  }

  readBytes(n: number): Uint8Array {
    this.ensure(n);
    const slice = this.bytes.subarray(this.offset, this.offset + n);
    this.offset += n;
    return slice;
  }

  readAscii(n: number): string {
    return Buffer.from(this.readBytes(n)).toString('ascii');
  }

  assertEnd(): void {
    if (this.remaining !== 0) {
      throw new ProtocolDecodeError(
        'TRAILING_BYTES',
        `Unexpected ${this.remaining} trailing bytes at offset ${this.offset}`,
        this.offset
      );
    }
  }
}

function writeHeader(
  w: BinaryWriter,
  kind: KxmdMessageKind,
  view: ViewCode,
  flags: number,
  feedEpoch: bigint
): void {
  w.writeAscii(KXMD_MAGIC);
  w.writeU8(KXMD_SUPPORTED_VERSION);
  w.writeU8(kind);
  w.writeU8(VIEW_TO_BYTE[view]);
  w.writeU8(flags);
  w.writeU64BE(feedEpoch);
}

function writeLevel(w: BinaryWriter, level: L2Level, extended: boolean): void {
  w.writeU128BE(level.price);
  w.writeU128BE(level.totalSize);
  if (extended) {
    w.writeU128BE(level.activeSize ?? 0n);
    w.writeU128BE(level.passiveSize ?? 0n);
    w.writeU32BE(level.orderCount ?? 0);
  }
}

function readLevel(r: BinaryReader, extended: boolean): L2Level {
  const price = r.readU128BE();
  const totalSize = r.readU128BE();
  if (!extended) {
    return {
      price,
      totalSize,
      activeSize: null,
      passiveSize: null,
      orderCount: null
    };
  }
  const activeSize = r.readU128BE();
  const passiveSize = r.readU128BE();
  const orderCount = r.readU32BE();
  return { price, totalSize, activeSize, passiveSize, orderCount };
}

function validateSnapshotLevels(side: Side, levels: readonly L2Level[]): void {
  let prevPrice: bigint | null = null;
  for (let i = 0; i < levels.length; i++) {
    const level = levels[i]!;
    if (level.totalSize === 0n) {
      throw new ProtocolDecodeError(
        'ZERO_SNAPSHOT_LEVEL',
        `Snapshot ${side} level at price ${level.price} has zero totalSize`
      );
    }
    if (prevPrice !== null) {
      if (level.price === prevPrice) {
        throw new ProtocolDecodeError(
          'DUPLICATE_LEVEL_IN_FRAME',
          `Duplicate ${side} price ${level.price} in snapshot`
        );
      }
      if (side === 'bid' && level.price > prevPrice) {
        throw new ProtocolDecodeError(
          'UNORDERED_SNAPSHOT_LEVELS',
          `Bid levels must be descending: ${level.price} after ${prevPrice}`
        );
      }
      if (side === 'ask' && level.price < prevPrice) {
        throw new ProtocolDecodeError(
          'UNORDERED_SNAPSHOT_LEVELS',
          `Ask levels must be ascending: ${level.price} after ${prevPrice}`
        );
      }
    }
    prevPrice = level.price;
  }
}

export interface EncodeL2SnapshotInput {
  readonly view: ViewCode;
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly blockHash: string;
  readonly parentBlockHash: string;
  readonly isFullDepth: boolean;
  readonly isExtended: boolean;
  readonly bids: readonly L2Level[];
  readonly asks: readonly L2Level[];
}

export function encodeL2SnapshotFrame(input: EncodeL2SnapshotInput): Uint8Array {
  const w = new BinaryWriter();
  const flags =
    (input.isExtended ? KXMD_FLAG_EXTENDED : 0) |
    (input.isFullDepth ? KXMD_FLAG_FULL_DEPTH : 0);
  writeHeader(w, KxmdMessageKind.L2Snapshot, input.view, flags, input.feedEpoch);
  w.writeU64BE(input.marketSeq);
  w.writeU64BE(input.globalSeq);
  w.writeU64BE(input.blockNumber);
  w.writeBytes(hexToBytes32(input.blockHash));
  w.writeBytes(hexToBytes32(input.parentBlockHash));
  w.writeU32BE(input.bids.length);
  for (const b of input.bids) writeLevel(w, b, input.isExtended);
  w.writeU32BE(input.asks.length);
  for (const a of input.asks) writeLevel(w, a, input.isExtended);
  return w.finish();
}

export interface EncodeL2DeltaInput {
  readonly view: ViewCode;
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly prevMarketSeq: bigint | null;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly blockHash: string;
  readonly parentBlockHash: string;
  readonly isExtended: boolean;
  readonly records: readonly L2DeltaRecord[];
}

export function encodeL2DeltaFrame(input: EncodeL2DeltaInput): Uint8Array {
  const w = new BinaryWriter();
  const flags =
    (input.isExtended ? KXMD_FLAG_EXTENDED : 0) |
    (input.prevMarketSeq !== null ? KXMD_FLAG_HAS_PREV_SEQ : 0);
  writeHeader(w, KxmdMessageKind.L2Delta, input.view, flags, input.feedEpoch);
  w.writeU64BE(input.marketSeq);
  if (input.prevMarketSeq !== null) {
    w.writeU64BE(input.prevMarketSeq);
  }
  w.writeU64BE(input.globalSeq);
  w.writeU64BE(input.blockNumber);
  w.writeBytes(hexToBytes32(input.blockHash));
  w.writeBytes(hexToBytes32(input.parentBlockHash));
  w.writeU32BE(input.records.length);
  for (const rec of input.records) {
    w.writeU8(rec.side === 'bid' ? 0 : 1);
    writeLevel(w, rec, input.isExtended);
  }
  return w.finish();
}

export interface EncodeL2BookSnapshotInput {
  readonly view: ViewCode;
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly globalSeq: bigint;
  readonly blockNumber: bigint;
  readonly grouping: GroupingMode;
  readonly requestedDepth: number;
  readonly isExtended: boolean;
  readonly bids: readonly L2Level[];
  readonly asks: readonly L2Level[];
}

export function encodeL2BookSnapshotFrame(input: EncodeL2BookSnapshotInput): Uint8Array {
  const w = new BinaryWriter();
  const flags = input.isExtended ? KXMD_FLAG_EXTENDED : 0;
  writeHeader(w, KxmdMessageKind.L2BookSnapshot, input.view, flags, input.feedEpoch);
  w.writeU64BE(input.marketSeq);
  w.writeU64BE(input.globalSeq);
  w.writeU64BE(input.blockNumber);
  w.writeU8(GROUPING_TO_BYTE[input.grouping]);
  w.writeU32BE(input.requestedDepth);
  w.writeU32BE(input.bids.length);
  for (const b of input.bids) writeLevel(w, b, input.isExtended);
  w.writeU32BE(input.asks.length);
  for (const a of input.asks) writeLevel(w, a, input.isExtended);
  return w.finish();
}

export interface EncodeBranchDroppedInput {
  readonly view: ViewCode;
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly prevMarketSeq: bigint | null;
  readonly globalSeq: bigint;
  readonly droppedBlockNumber: bigint;
  readonly droppedBlockHash: string;
  readonly survivingHeadBlockNumber: bigint;
  readonly survivingHeadBlockHash: string;
}

export function encodeBranchDroppedFrame(input: EncodeBranchDroppedInput): Uint8Array {
  const w = new BinaryWriter();
  const flags = input.prevMarketSeq !== null ? KXMD_FLAG_HAS_PREV_SEQ : 0;
  writeHeader(w, KxmdMessageKind.BranchDropped, input.view, flags, input.feedEpoch);
  w.writeU64BE(input.marketSeq);
  if (input.prevMarketSeq !== null) {
    w.writeU64BE(input.prevMarketSeq);
  }
  w.writeU64BE(input.globalSeq);
  w.writeU64BE(input.droppedBlockNumber);
  w.writeBytes(hexToBytes32(input.droppedBlockHash));
  w.writeU64BE(input.survivingHeadBlockNumber);
  w.writeBytes(hexToBytes32(input.survivingHeadBlockHash));
  return w.finish();
}

export function wrapEnvelope(subId: number, kxmdPayload: Uint8Array): Uint8Array {
  if (!Number.isInteger(subId) || subId < 0 || subId > 0xffffffff) {
    throw new RangeError(`subId out of u32 range: ${subId}`);
  }
  const out = new Uint8Array(4 + kxmdPayload.byteLength);
  const dv = new DataView(out.buffer, out.byteOffset, out.byteLength);
  dv.setUint32(0, subId, false);
  out.set(kxmdPayload, 4);
  return out;
}

export function decodeKxmdPayload(
  frame: Uint8Array,
  decoderId = SYNTHETIC_DECODER_ID
): DecodedKxmdPayload {
  if (frame.byteLength < KXMD_HEADER_SIZE) {
    throw new ProtocolDecodeError(
      'FRAME_TRUNCATED',
      `KXMD frame shorter than ${KXMD_HEADER_SIZE}-byte header (${frame.byteLength} bytes)`,
      0
    );
  }
  const r = new BinaryReader(frame);
  const magic = r.readAscii(4);
  if (magic !== KXMD_MAGIC) {
    throw new ProtocolDecodeError(
      'INVALID_MAGIC',
      `Expected magic "${KXMD_MAGIC}", got "${magic}"`,
      0
    );
  }
  const version = r.readU8();
  if (version !== KXMD_SUPPORTED_VERSION) {
    throw new ProtocolDecodeError(
      'UNSUPPORTED_VERSION',
      `Unsupported KXMD wire version ${version} (supported: ${KXMD_SUPPORTED_VERSION})`,
      4
    );
  }
  const kindByte = r.readU8();
  const viewByte = r.readU8();
  const view = BYTE_TO_VIEW[viewByte];
  if (view === undefined) {
    throw new ProtocolDecodeError('UNKNOWN_VIEW', `Unknown view code ${viewByte}`, 6);
  }
  const flags = r.readU8();
  if ((flags & ~KXMD_FLAG_ALL_KNOWN) !== 0) {
    throw new ProtocolDecodeError(
      'UNKNOWN_FLAGS',
      `Unsupported KXMD header flags 0x${flags.toString(16)}`,
      7
    );
  }
  const feedEpoch = r.readU64BE();
  const header: KxmdHeader = {
    magic,
    version,
    kind: kindByte as KxmdMessageKind,
    view,
    flags,
    feedEpoch
  };
  const frameHash = sha256Hex(frame);

  switch (kindByte) {
    case KxmdMessageKind.L2Snapshot: {
      const isExtended = (flags & KXMD_FLAG_EXTENDED) !== 0;
      const isFullDepth = (flags & KXMD_FLAG_FULL_DEPTH) !== 0;
      const marketSeq = r.readU64BE();
      const globalSeq = r.readU64BE();
      const blockNumber = r.readU64BE();
      const blockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      const parentBlockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      const bidCount = r.readU32BE();
      if (bidCount > MAX_LEVELS_PER_FRAME) {
        throw new ProtocolDecodeError(
          'COUNT_LIMIT_EXCEEDED',
          `Snapshot bidCount ${bidCount} exceeds limit ${MAX_LEVELS_PER_FRAME}`
        );
      }
      const bids: L2Level[] = [];
      for (let i = 0; i < bidCount; i++) bids.push(readLevel(r, isExtended));
      const askCount = r.readU32BE();
      if (askCount > MAX_LEVELS_PER_FRAME) {
        throw new ProtocolDecodeError(
          'COUNT_LIMIT_EXCEEDED',
          `Snapshot askCount ${askCount} exceeds limit ${MAX_LEVELS_PER_FRAME}`
        );
      }
      const asks: L2Level[] = [];
      for (let i = 0; i < askCount; i++) asks.push(readLevel(r, isExtended));
      r.assertEnd();
      validateSnapshotLevels('bid', bids);
      validateSnapshotLevels('ask', asks);
      const decoded: DecodedL2Snapshot = {
        kind: 'l2Snapshot',
        header,
        marketSeq,
        globalSeq,
        blockNumber,
        blockHash,
        parentBlockHash,
        isFullDepth,
        isExtended,
        bids,
        asks,
        decoderId,
        frameHash
      };
      return decoded;
    }

    case KxmdMessageKind.L2Delta: {
      const isExtended = (flags & KXMD_FLAG_EXTENDED) !== 0;
      const hasPrev = (flags & KXMD_FLAG_HAS_PREV_SEQ) !== 0;
      const marketSeq = r.readU64BE();
      const prevMarketSeq = hasPrev ? r.readU64BE() : null;
      const globalSeq = r.readU64BE();
      const blockNumber = r.readU64BE();
      const blockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      const parentBlockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      const recordCount = r.readU32BE();
      if (recordCount > MAX_LEVELS_PER_FRAME) {
        throw new ProtocolDecodeError(
          'COUNT_LIMIT_EXCEEDED',
          `Delta recordCount ${recordCount} exceeds limit ${MAX_LEVELS_PER_FRAME}`
        );
      }
      const records: L2DeltaRecord[] = [];
      const seen = new Set<string>();
      for (let i = 0; i < recordCount; i++) {
        const sideOffset = r.position;
        const sideByte = r.readU8();
        if (sideByte !== 0 && sideByte !== 1) {
          throw new ProtocolDecodeError(
            'INVALID_SIDE',
            `Invalid side byte ${sideByte} at offset ${sideOffset}`,
            sideOffset
          );
        }
        const side: Side = sideByte === 0 ? 'bid' : 'ask';
        const level = readLevel(r, isExtended);
        const key = `${side}:${level.price.toString(10)}`;
        if (seen.has(key)) {
          throw new ProtocolDecodeError(
            'DUPLICATE_LEVEL_IN_FRAME',
            `Duplicate delta key ${key} within a single frame`
          );
        }
        seen.add(key);
        records.push({ side, ...level });
      }
      r.assertEnd();
      const decoded: DecodedL2Delta = {
        kind: 'l2Delta',
        header,
        marketSeq,
        prevMarketSeq,
        globalSeq,
        blockNumber,
        blockHash,
        parentBlockHash,
        isExtended,
        records,
        decoderId,
        frameHash
      };
      return decoded;
    }

    case KxmdMessageKind.L2BookSnapshot: {
      const isExtended = (flags & KXMD_FLAG_EXTENDED) !== 0;
      const marketSeq = r.readU64BE();
      const globalSeq = r.readU64BE();
      const blockNumber = r.readU64BE();
      const groupingOffset = r.position;
      const groupingByte = r.readU8();
      const grouping = BYTE_TO_GROUPING[groupingByte];
      if (grouping === undefined) {
        throw new ProtocolDecodeError(
          'INVALID_GROUPING',
          `Invalid grouping byte ${groupingByte}`,
          groupingOffset
        );
      }
      const requestedDepth = r.readU32BE();
      const bidCount = r.readU32BE();
      if (bidCount > MAX_LEVELS_PER_FRAME) {
        throw new ProtocolDecodeError(
          'COUNT_LIMIT_EXCEEDED',
          `Book snapshot bidCount ${bidCount} exceeds limit ${MAX_LEVELS_PER_FRAME}`
        );
      }
      const bids: L2Level[] = [];
      for (let i = 0; i < bidCount; i++) bids.push(readLevel(r, isExtended));
      const askCount = r.readU32BE();
      if (askCount > MAX_LEVELS_PER_FRAME) {
        throw new ProtocolDecodeError(
          'COUNT_LIMIT_EXCEEDED',
          `Book snapshot askCount ${askCount} exceeds limit ${MAX_LEVELS_PER_FRAME}`
        );
      }
      const asks: L2Level[] = [];
      for (let i = 0; i < askCount; i++) asks.push(readLevel(r, isExtended));
      r.assertEnd();
      validateSnapshotLevels('bid', bids);
      validateSnapshotLevels('ask', asks);
      const decoded: DecodedL2BookSnapshot = {
        kind: 'l2BookSnapshot',
        header,
        marketSeq,
        globalSeq,
        blockNumber,
        grouping,
        requestedDepth,
        isExtended,
        bids,
        asks,
        decoderId,
        frameHash
      };
      return decoded;
    }

    case KxmdMessageKind.BranchDropped: {
      const hasPrev = (flags & KXMD_FLAG_HAS_PREV_SEQ) !== 0;
      const marketSeq = r.readU64BE();
      const prevMarketSeq = hasPrev ? r.readU64BE() : null;
      const globalSeq = r.readU64BE();
      const droppedBlockNumber = r.readU64BE();
      const droppedBlockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      const survivingHeadBlockNumber = r.readU64BE();
      const survivingHeadBlockHash = bytes32ToHex(r.readBytes(HASH_BYTES));
      r.assertEnd();
      const decoded: DecodedBranchDropped = {
        kind: 'branchDropped',
        header,
        marketSeq,
        prevMarketSeq,
        globalSeq,
        droppedBlockNumber,
        droppedBlockHash,
        survivingHeadBlockNumber,
        survivingHeadBlockHash,
        decoderId,
        frameHash
      };
      return decoded;
    }

    default:
      throw new ProtocolDecodeError('UNKNOWN_KIND', `Unknown KXMD message kind ${kindByte}`, 5);
  }
}

export function decodeEnvelope(
  raw: Uint8Array,
  decoderId = SYNTHETIC_DECODER_ID
): DecodedEnvelope {
  if (raw.byteLength < 4) {
    throw new ProtocolDecodeError(
      'ENVELOPE_TRUNCATED',
      `Envelope shorter than 4-byte subId prefix (${raw.byteLength} bytes)`,
      0
    );
  }
  const dv = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  const subId = dv.getUint32(0, false);
  const inner = raw.subarray(4);
  const payload = decodeKxmdPayload(inner, decoderId);
  return {
    subId,
    payload,
    rawLength: raw.byteLength
  };
}

export function createDefaultDecoderAdapter(): WireDecoderAdapter {
  return {
    decoderId: SYNTHETIC_DECODER_ID,
    supportedVersions: [KXMD_SUPPORTED_VERSION],
    decodeEnvelope: (raw: Uint8Array) => decodeEnvelope(raw, SYNTHETIC_DECODER_ID)
  };
}
