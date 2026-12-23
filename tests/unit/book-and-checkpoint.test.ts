import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  L2Book,
  loadCheckpointVerified,
  saveCheckpointAtomic
} from '../../src/book/index.js';
import {
  StreamScope,
  decodeKxmdPayload,
  encodeL2DeltaFrame,
  encodeL2SnapshotFrame
} from '../../src/protocol/index.js';
import { deterministicBlockHash, makeExtendedLevel } from '../../src/scenarios/index.js';

const SCOPE: StreamScope = {
  network: 'local',
  market: '0x8121ee960066e4344a213f9ac7502395502aee7a',
  view: 'f',
  topic: 'l2Delta@f'
};

describe('L2Book atomic invariants and checkpoints', () => {
  it('rejects uninitialized delta and rolls back invalid multi-record frames atomically', () => {
    const book = new L2Book();
    const d0 = decodeKxmdPayload(
      encodeL2DeltaFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: 1n,
        prevMarketSeq: null,
        globalSeq: 1n,
        blockNumber: 1n,
        blockHash: deterministicBlockHash('b1'),
        parentBlockHash: deterministicBlockHash('b0'),
        isExtended: true,
        records: [{ side: 'bid', ...makeExtendedLevel(100n, 5n, 5n, 1) }]
      })
    );
    if (d0.kind === 'l2Delta') {
      expect(book.applyDelta(d0)?.code).toBe('UNINITIALIZED_BOOK');
    }

    const snap = decodeKxmdPayload(
      encodeL2SnapshotFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: 10n,
        globalSeq: 100n,
        blockNumber: 5n,
        blockHash: deterministicBlockHash('b5'),
        parentBlockHash: deterministicBlockHash('b4'),
        isFullDepth: true,
        isExtended: true,
        bids: [makeExtendedLevel(1000n, 10n, 20n, 2)],
        asks: [makeExtendedLevel(1010n, 15n, 5n, 1)]
      })
    );
    if (snap.kind === 'l2Snapshot') {
      expect(book.applySnapshot(snap)).toBeNull();
    }
    const priorHash = book.computeHash();

    const badMulti = decodeKxmdPayload(
      encodeL2DeltaFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: 11n,
        prevMarketSeq: 10n,
        globalSeq: 101n,
        blockNumber: 6n,
        blockHash: deterministicBlockHash('b6'),
        parentBlockHash: deterministicBlockHash('b5'),
        isExtended: true,
        records: [
          { side: 'bid', ...makeExtendedLevel(990n, 10n, 10n, 1) },
          { side: 'ask', price: 1020n, totalSize: 10n, activeSize: 8n, passiveSize: 8n, orderCount: 1 }
        ]
      })
    );
    if (badMulti.kind === 'l2Delta') {
      expect(book.applyDelta(badMulti)?.code).toBe('COMPONENT_SUM_MISMATCH');
    }
    expect(book.computeHash()).toBe(priorHash);
    expect(book.getLevel('bid', 990n)).toBeUndefined();
    expect(book.marketSeq).toBe(10n);
  });

  it('saves and loads atomic checkpoint, rejects mismatched cursor or scope', () => {
    const book = new L2Book();
    const snap = decodeKxmdPayload(
      encodeL2SnapshotFrame({
        view: 'f',
        feedEpoch: 2n,
        marketSeq: 9_007_199_254_741_000n,
        globalSeq: 9_007_199_254_742_000n,
        blockNumber: 42n,
        blockHash: deterministicBlockHash('b42'),
        parentBlockHash: deterministicBlockHash('b41'),
        isFullDepth: true,
        isExtended: true,
        bids: [makeExtendedLevel(5000n, 100n, 50n, 3)],
        asks: [makeExtendedLevel(5010n, 20n, 30n, 2)]
      })
    );
    if (snap.kind === 'l2Snapshot') {
      book.applySnapshot(snap);
    }

    const dir = mkdtempSync(join(tmpdir(), 'kuru-ckpt-unit-'));
    try {
      const path = join(dir, 'book.ckpt.json');
      saveCheckpointAtomic(path, SCOPE, book);

      const okRes = loadCheckpointVerified(path, SCOPE);
      expect(okRes.ok).toBe(true);
      if (okRes.ok) {
        expect(okRes.marketSeq).toBe(9_007_199_254_741_000n);
        expect(okRes.book.computeHash()).toBe(book.computeHash());
      }

      // Scope mismatch rejected
      expect(loadCheckpointVerified(path, { ...SCOPE, market: '0xother' }).ok).toBe(false);

      // Tamper cursor ahead of state
      const json = JSON.parse(readFileSync(path, 'utf8')) as { cursor: { marketSeq: string } };
      json.cursor.marketSeq = '9999999999999999';
      writeFileSync(path, JSON.stringify(json), 'utf8');
      expect(loadCheckpointVerified(path, SCOPE).ok).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
