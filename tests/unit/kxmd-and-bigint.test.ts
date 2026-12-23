import { describe, expect, it } from 'vitest';
import {
  KxmdMessageKind,
  ProtocolDecodeError,
  U128_MAX,
  U64_MAX,
  decodeEnvelope,
  decodeKxmdPayload,
  encodeBranchDroppedFrame,
  encodeL2BookSnapshotFrame,
  encodeL2DeltaFrame,
  encodeL2SnapshotFrame,
  parseBigIntStrict,
  parseExactJson,
  stringifyBigIntAsString,
  stringifyExactControlJson,
  wrapEnvelope
} from '../../src/protocol/index.js';
import {
  appendTrailingGarbage,
  corruptMagic,
  deterministicBlockHash,
  makeExtendedLevel,
  setWireVersion,
  truncateFrame
} from '../../src/scenarios/index.js';

describe('exact-bigint JSON codecs', () => {
  it('parses integers above MAX_SAFE_INTEGER and named cursor keys as bigint', () => {
    const raw = `{"op":"ack","id":7,"feedEpoch":0,"seq":${U64_MAX.toString(10)},"price":${U128_MAX.toString(10)}}`;
    const parsed = parseExactJson(raw) as Record<string, unknown>;
    expect(parsed['id']).toBe(7);
    expect(parsed['feedEpoch']).toBe(0n);
    expect(parsed['seq']).toBe(U64_MAX);
    expect(parsed['price']).toBe(U128_MAX);
  });

  it('serializes control JSON with unquoted exact integers and report JSON with strings', () => {
    const msg = { op: 'sub', id: 3, feedEpoch: 0n, seq: 9_007_199_254_740_995n };
    expect(stringifyExactControlJson(msg)).toBe(
      '{"op":"sub","id":3,"feedEpoch":0,"seq":9007199254740995}'
    );
    expect(stringifyBigIntAsString(msg)).toBe(
      '{"op":"sub","id":3,"feedEpoch":"0","seq":"9007199254740995"}'
    );
  });

  it('refuses unsafe JS numbers in parseBigIntStrict', () => {
    expect(() => parseBigIntStrict(Number.MAX_SAFE_INTEGER + 1, 'cursor')).toThrow(RangeError);
    expect(parseBigIntStrict('9007199254740999', 'cursor')).toBe(9_007_199_254_740_999n);
  });
});

describe('KXMD binary framing and strict validation', () => {
  const bHash = deterministicBlockHash('b1');
  const pHash = deterministicBlockHash('p1');

  it('round-trips extended L2Snapshot preserving u128 prices and sizes', () => {
    const payload = encodeL2SnapshotFrame({
      view: 'f',
      feedEpoch: 0n,
      marketSeq: U64_MAX - 10n,
      globalSeq: U64_MAX,
      blockNumber: 55_000_000n,
      blockHash: bHash,
      parentBlockHash: pHash,
      isFullDepth: true,
      isExtended: true,
      bids: [makeExtendedLevel(U128_MAX, 100n, 50n, 4)],
      asks: []
    });
    const env = decodeEnvelope(wrapEnvelope(42, payload));
    expect(env.subId).toBe(42);
    expect(env.payload.kind).toBe('l2Snapshot');
    if (env.payload.kind === 'l2Snapshot') {
      expect(env.payload.header.kind).toBe(KxmdMessageKind.L2Snapshot);
      expect(env.payload.header.feedEpoch).toBe(0n);
      expect(env.payload.marketSeq).toBe(U64_MAX - 10n);
      expect(env.payload.bids[0]?.price).toBe(U128_MAX);
      expect(env.payload.bids[0]?.activeSize).toBe(100n);
      expect(env.payload.bids[0]?.passiveSize).toBe(50n);
      expect(env.payload.bids[0]?.orderCount).toBe(4);
    }
  });

  it('round-trips compact L2Delta with null extended fields and null prevMarketSeq', () => {
    const payload = encodeL2DeltaFrame({
      view: 'f',
      feedEpoch: 3n,
      marketSeq: 205n,
      prevMarketSeq: null,
      globalSeq: 900n,
      blockNumber: 123n,
      blockHash: bHash,
      parentBlockHash: pHash,
      isExtended: false,
      records: [
        { side: 'bid', price: 1000n, totalSize: 0n, activeSize: null, passiveSize: null, orderCount: null }
      ]
    });
    const decoded = decodeKxmdPayload(payload);
    expect(decoded.kind).toBe('l2Delta');
    if (decoded.kind === 'l2Delta') {
      expect(decoded.prevMarketSeq).toBeNull();
      expect(decoded.isExtended).toBe(false);
      expect(decoded.records[0]?.activeSize).toBeNull();
      expect(decoded.records[0]?.passiveSize).toBeNull();
      expect(decoded.records[0]?.orderCount).toBeNull();
    }
  });

  it('round-trips L2BookSnapshot and BranchDropped', () => {
    const refPayload = encodeL2BookSnapshotFrame({
      view: 'f',
      feedEpoch: 1n,
      marketSeq: 50n,
      globalSeq: 500n,
      blockNumber: 10n,
      grouping: 'none',
      requestedDepth: 20,
      isExtended: false,
      bids: [{ price: 100n, totalSize: 5n, activeSize: null, passiveSize: null, orderCount: null }],
      asks: [{ price: 101n, totalSize: 7n, activeSize: null, passiveSize: null, orderCount: null }]
    });
    const refDecoded = decodeKxmdPayload(refPayload);
    expect(refDecoded.kind).toBe('l2BookSnapshot');

    const dropPayload = encodeBranchDroppedFrame({
      view: 'p',
      feedEpoch: 1n,
      marketSeq: 51n,
      prevMarketSeq: 50n,
      globalSeq: 501n,
      droppedBlockNumber: 11n,
      droppedBlockHash: bHash,
      survivingHeadBlockNumber: 10n,
      survivingHeadBlockHash: pHash
    });
    const dropDecoded = decodeKxmdPayload(dropPayload);
    expect(dropDecoded.kind).toBe('branchDropped');
  });

  it('rejects malformed envelopes, versions, trailing bytes, bad order, and duplicate keys', () => {
    const valid = wrapEnvelope(
      1,
      encodeL2SnapshotFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: 1n,
        globalSeq: 1n,
        blockNumber: 1n,
        blockHash: bHash,
        parentBlockHash: pHash,
        isFullDepth: true,
        isExtended: false,
        bids: [
          { price: 200n, totalSize: 10n, activeSize: null, passiveSize: null, orderCount: null },
          { price: 100n, totalSize: 10n, activeSize: null, passiveSize: null, orderCount: null }
        ],
        asks: []
      })
    );

    expect(() => decodeEnvelope(new Uint8Array([1, 2]))).toThrow(ProtocolDecodeError);
    expect(() => decodeEnvelope(truncateFrame(valid, 10))).toThrow(/FRAME_TRUNCATED/);
    expect(() => decodeEnvelope(corruptMagic(valid))).toThrow(/INVALID_MAGIC/);
    expect(() => decodeEnvelope(setWireVersion(valid, 2))).toThrow(/UNSUPPORTED_VERSION/);
    expect(() => decodeEnvelope(appendTrailingGarbage(valid, 2))).toThrow(/TRAILING_BYTES/);

    // Unordered bids in snapshot
    const unordered = encodeL2SnapshotFrame({
      view: 'f',
      feedEpoch: 0n,
      marketSeq: 1n,
      globalSeq: 1n,
      blockNumber: 1n,
      blockHash: bHash,
      parentBlockHash: pHash,
      isFullDepth: true,
      isExtended: false,
      bids: [
        { price: 100n, totalSize: 10n, activeSize: null, passiveSize: null, orderCount: null },
        { price: 200n, totalSize: 10n, activeSize: null, passiveSize: null, orderCount: null }
      ],
      asks: []
    });
    expect(() => decodeKxmdPayload(unordered)).toThrow(/UNORDERED_SNAPSHOT_LEVELS/);

    // Duplicate key in delta
    const dupDelta = encodeL2DeltaFrame({
      view: 'f',
      feedEpoch: 0n,
      marketSeq: 2n,
      prevMarketSeq: 1n,
      globalSeq: 2n,
      blockNumber: 2n,
      blockHash: bHash,
      parentBlockHash: pHash,
      isExtended: false,
      records: [
        { side: 'bid', price: 100n, totalSize: 5n, activeSize: null, passiveSize: null, orderCount: null },
        { side: 'bid', price: 100n, totalSize: 8n, activeSize: null, passiveSize: null, orderCount: null }
      ]
    });
    expect(() => decodeKxmdPayload(dupDelta)).toThrow(/DUPLICATE_LEVEL_IN_FRAME/);

    // Zero level in snapshot
    const zeroSnap = encodeL2SnapshotFrame({
      view: 'f',
      feedEpoch: 0n,
      marketSeq: 1n,
      globalSeq: 1n,
      blockNumber: 1n,
      blockHash: bHash,
      parentBlockHash: pHash,
      isFullDepth: true,
      isExtended: false,
      bids: [{ price: 100n, totalSize: 0n, activeSize: null, passiveSize: null, orderCount: null }],
      asks: []
    });
    expect(() => decodeKxmdPayload(zeroSnap)).toThrow(/ZERO_SNAPSHOT_LEVEL/);
  });
});
