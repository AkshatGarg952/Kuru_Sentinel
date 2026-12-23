import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import { loadCheckpointVerified, saveCheckpointAtomic } from '../../src/book/index.js';
import { checkBookInvariants, compareBookToReference } from '../../src/conformance/index.js';
import {
  Side,
  U128_MAX,
  U64_MAX,
  decodeEnvelope,
  encodeL2DeltaFrame,
  parseExactJson,
  stringifyExactControlJson,
  wrapEnvelope
} from '../../src/protocol/index.js';
import {
  DEFAULT_MARKET,
  IndependentOracleBook,
  deterministicBlockHash,
  makeExtendedLevel
} from '../../src/scenarios/index.js';
import { StreamSession } from '../../src/session/index.js';

const opArb = fc.record({
  side: fc.constantFrom<Side>('bid', 'ask'),
  priceOffset: fc.integer({ min: 0, max: 15 }),
  active: fc.bigInt({ min: 0n, max: 10_000_000_000_000n }),
  passive: fc.bigInt({ min: 0n, max: 10_000_000_000_000n }),
  orderCount: fc.integer({ min: 0, max: 25 }),
  seqStep: fc.bigInt({ min: 1n, max: 12n }),
  deleteLevel: fc.boolean()
});

describe('property-based conformance tests (fast-check)', () => {
  it('maintains exact parity with independent oracle across arbitrary sparse insert/update/delete sequences', () => {
    fc.assert(
      fc.property(fc.array(opArb, { minLength: 1, maxLength: 40 }), (ops) => {
        const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 1n, isExtended: true });
        const session = new StreamSession({
          scope: { network: 'local', market: DEFAULT_MARKET, view: 'f', topic: 'l2Delta@f' }
        });
        const sub = session.beginConnection();
        session.handleBinaryFrame(oracle.encodeSnapshot(sub.id, true).envelope);

        for (const op of ops) {
          const base = op.side === 'bid' ? 1_000_000n : 2_000_000n;
          const price = base + BigInt(op.priceOffset) * 100n;
          const rec = op.deleteLevel
            ? { side: op.side, price, totalSize: 0n, activeSize: 0n, passiveSize: 0n, orderCount: 0 }
            : { side: op.side, ...makeExtendedLevel(price, op.active, op.passive, op.orderCount) };
          if (rec.totalSize === 0n && !op.deleteLevel) continue;
          const frame = oracle.applyAndEncodeDelta(sub.id, [rec], op.seqStep);
          const res = session.handleBinaryFrame(frame.envelope);
          expect(res.accepted).toBe(true);
          expect(session.isHealthy).toBe(true);
        }

        const inv = checkBookInvariants(session.currentBook);
        expect(inv.ok).toBe(true);
        expect(session.currentBook.computeHash()).toBe(oracle.computeCanonicalHash());

        const ref = oracle.encodeReferenceBookSnapshot(sub.id, 50, 'none');
        expect(compareBookToReference(session.currentBook, ref.decoded).status).toBe('match');
      }),
      { numRuns: 60 }
    );
  });

  it('binary encode/decode round-trips arbitrary u64/u128 delta fields losslessly', () => {
    fc.assert(
      fc.property(
        fc.bigInt({ min: 0n, max: U64_MAX }),
        fc.bigInt({ min: 1n, max: U64_MAX }),
        fc.bigInt({ min: 0n, max: U128_MAX }),
        fc.bigInt({ min: 0n, max: U128_MAX >> 1n }),
        fc.bigInt({ min: 0n, max: U128_MAX >> 1n }),
        (epoch, seq, price, active, passive) => {
          const payload = encodeL2DeltaFrame({
            view: 'f',
            feedEpoch: epoch,
            marketSeq: seq,
            prevMarketSeq: seq - 1n,
            globalSeq: seq,
            blockNumber: 1n,
            blockHash: deterministicBlockHash('prop-b'),
            parentBlockHash: deterministicBlockHash('prop-p'),
            isExtended: true,
            records: [{ side: 'bid', ...makeExtendedLevel(price, active, passive, 3) }]
          });
          const decoded = decodeEnvelope(wrapEnvelope(7, payload));
          expect(decoded.subId).toBe(7);
          expect(decoded.payload.kind).toBe('l2Delta');
          if (decoded.payload.kind === 'l2Delta') {
            expect(decoded.payload.header.feedEpoch).toBe(epoch);
            expect(decoded.payload.marketSeq).toBe(seq);
            expect(decoded.payload.records[0]?.price).toBe(price);
            expect(decoded.payload.records[0]?.totalSize).toBe(active + passive);
          }
        }
      ),
      { numRuns: 80 }
    );
  });

  it('dropping any single middle frame always marks unhealthy without advancing cursor past the gap', () => {
    fc.assert(
      fc.property(
        fc.array(opArb, { minLength: 3, maxLength: 15 }),
        fc.integer({ min: 0, max: 12 }),
        (ops, dropSeed) => {
          const dropIdx = dropSeed % (ops.length - 1);
          const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 10n });
          const session = new StreamSession({
            scope: { network: 'local', market: DEFAULT_MARKET, view: 'f', topic: 'l2Delta@f' }
          });
          const sub = session.beginConnection();
          session.handleBinaryFrame(oracle.encodeSnapshot(sub.id, true).envelope);

          const frames = ops.map((op) => {
            const base = op.side === 'bid' ? 1_000_000n : 2_000_000n;
            const price = base + BigInt(op.priceOffset) * 100n;
            const rec =
              op.deleteLevel || (op.active === 0n && op.passive === 0n)
                ? { side: op.side, price, totalSize: 0n, activeSize: 0n, passiveSize: 0n, orderCount: 0 }
                : { side: op.side, ...makeExtendedLevel(price, op.active, op.passive, op.orderCount) };
            return oracle.applyAndEncodeDelta(sub.id, [rec], op.seqStep);
          });

          let cursorAtDrop = 10n;
          for (let i = 0; i < frames.length; i++) {
            const f = frames[i]!;
            if (i === dropIdx) {
              cursorAtDrop = session.durableCursor!.marketSeq;
              continue; // Drop this frame!
            }
            const res = session.handleBinaryFrame(f.envelope);
            if (i === dropIdx + 1) {
              expect(res.accepted).toBe(false);
              expect(session.isHealthy).toBe(false);
              expect(session.durableCursor?.marketSeq).toBe(cursorAtDrop);
              break;
            }
          }
        }
      ),
      { numRuns: 50 }
    );
  });

  it('byte-identical duplicate replay never changes canonical book hash', () => {
    fc.assert(
      fc.property(fc.array(opArb, { minLength: 1, maxLength: 12 }), (ops) => {
        const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 1n });
        const session = new StreamSession({
          scope: { network: 'local', market: DEFAULT_MARKET, view: 'f', topic: 'l2Delta@f' }
        });
        const sub = session.beginConnection();
        session.handleBinaryFrame(oracle.encodeSnapshot(sub.id, true).envelope);

        for (const op of ops) {
          const base = op.side === 'bid' ? 1_000_000n : 2_000_000n;
          const price = base + BigInt(op.priceOffset) * 100n;
          const rec =
            op.deleteLevel || (op.active === 0n && op.passive === 0n)
              ? { side: op.side, price, totalSize: 0n, activeSize: 0n, passiveSize: 0n, orderCount: 0 }
              : { side: op.side, ...makeExtendedLevel(price, op.active, op.passive, op.orderCount) };
          const f = oracle.applyAndEncodeDelta(sub.id, [rec], op.seqStep);
          session.handleBinaryFrame(f.envelope);
          const before = session.currentBook.computeHash();
          const dup = session.handleBinaryFrame(f.envelope);
          expect(dup.outcome).toBe('ignored_duplicate');
          expect(session.currentBook.computeHash()).toBe(before);
        }
      }),
      { numRuns: 40 }
    );
  });

  it('exact control JSON round-trips arbitrary u64 values losslessly', () => {
    fc.assert(
      fc.property(fc.bigInt({ min: 0n, max: U64_MAX }), fc.bigInt({ min: 0n, max: U64_MAX }), (epoch, seq) => {
        const json = stringifyExactControlJson({ op: 'sub', id: 1, feedEpoch: epoch, seq });
        const parsed = parseExactJson(json) as { feedEpoch: bigint; seq: bigint };
        expect(parsed.feedEpoch).toBe(epoch);
        expect(parsed.seq).toBe(seq);
      }),
      { numRuns: 80 }
    );
  });

  it('checkpointing at any intermediate step + replaying remaining deltas equals unbroken run', () => {
    const dir = mkdtempSync(join(tmpdir(), 'kuru-prop-ckpt-'));
    try {
      fc.assert(
        fc.property(
          fc.array(opArb, { minLength: 2, maxLength: 16 }),
          fc.integer({ min: 0, max: 14 }),
          (ops, splitSeed) => {
            const split = (splitSeed % (ops.length - 1)) + 1;
            const scope = { network: 'local' as const, market: DEFAULT_MARKET, view: 'f' as const, topic: 'l2Delta@f' };
            const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 1n });
            const unbroken = new StreamSession({ scope });
            const sub = unbroken.beginConnection();
            unbroken.handleBinaryFrame(oracle.encodeSnapshot(sub.id, true).envelope);

            const ckptPath = join(dir, 'mid.ckpt.json');
            let restarted: StreamSession | null = null;
            let restartedSubId = 0;

            for (let i = 0; i < ops.length; i++) {
              const op = ops[i]!;
              const base = op.side === 'bid' ? 1_000_000n : 2_000_000n;
              const price = base + BigInt(op.priceOffset) * 100n;
              const rec =
                op.deleteLevel || (op.active === 0n && op.passive === 0n)
                  ? { side: op.side, price, totalSize: 0n, activeSize: 0n, passiveSize: 0n, orderCount: 0 }
                  : { side: op.side, ...makeExtendedLevel(price, op.active, op.passive, op.orderCount) };
              const f = oracle.applyAndEncodeDelta(sub.id, [rec], op.seqStep);
              unbroken.handleBinaryFrame(f.envelope);

              if (restarted !== null) {
                const retagged = new Uint8Array(f.envelope);
                new DataView(retagged.buffer).setUint32(0, restartedSubId, false);
                restarted.handleBinaryFrame(retagged);
              }
              if (i + 1 === split) {
                saveCheckpointAtomic(ckptPath, scope, unbroken.currentBook);
                const loaded = loadCheckpointVerified(ckptPath, scope);
                expect(loaded.ok).toBe(true);
                if (loaded.ok) {
                  restarted = new StreamSession({ scope });
                  restarted.restoreFromCheckpoint(loaded.book, {
                    feedEpoch: loaded.feedEpoch,
                    marketSeq: loaded.marketSeq,
                    globalSeq: loaded.globalSeq
                  });
                  restartedSubId = restarted.beginConnection(false).id;
                }
              }
            }

            expect(restarted?.currentBook.computeHash()).toBe(unbroken.currentBook.computeHash());
          }
        ),
        { numRuns: 25 }
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
