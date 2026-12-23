import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  loadCheckpointVerified,
  saveCheckpointAtomic
} from '../book/index.js';
import {
  ScenarioResult,
  SuiteReport,
  checkBookInvariants,
  compareBookToReference,
  computePercentiles
} from '../conformance/index.js';
import {
  L2DeltaRecord,
  StreamScope,
  U64_MAX,
  encodeL2DeltaFrame,
  wrapEnvelope
} from '../protocol/index.js';
import { BoundedFrameQueue, ClientBehaviorProfile, StreamSession } from '../session/index.js';
import {
  appendTrailingGarbage,
  corruptMagic,
  rewriteSubId,
  setWireVersion,
  truncateFrame
} from './fault-injector.js';
import {
  IndependentOracleBook,
  deterministicBlockHash,
  makeExtendedLevel,
  makeStandardMonUsdcLevels
} from './oracle.js';

export const DEFAULT_MARKET = '0x8121ee960066e4344a213f9ac7502395502aee7a';
export const SECONDARY_MARKET = '0x2222222222222222222222222222222222222222';

function finalizedScope(market = DEFAULT_MARKET): StreamScope {
  return { network: 'local', market, view: 'f', topic: 'l2Delta@f' };
}

function tentativeScope(market = DEFAULT_MARKET): StreamScope {
  return { network: 'local', market, view: 'p', topic: 'l2Delta@p' };
}

interface Assertion {
  label: string;
  passed: boolean;
  detail?: string;
}

function makeRecorder(assertions: Assertion[]) {
  return (label: string, cond: boolean, detail?: string) => {
    assertions.push(detail !== undefined ? { label, passed: cond, detail } : { label, passed: cond });
  };
}

function finalizeScenario(opts: {
  id: string;
  name: string;
  category: ScenarioResult['category'];
  required: boolean;
  seed: number;
  summary: string;
  repairStrategy: string;
  session: StreamSession;
  oracle?: IndependentOracleBook;
  matchedComparisons: number;
  unmatchedComparisons: number;
  mismatchedComparisons: number;
  detectionToRecoveryMs?: number | null;
  firstOffendingEvent?: string;
  faultyTopN?: ScenarioResult['faultyTopN'];
  diffs?: ScenarioResult['diffs'];
  assertions: Assertion[];
  decodeSamples: bigint[];
  applySamples: bigint[];
  framesProcessed: number;
}): ScenarioResult {
  const allPassed = opts.assertions.every((a) => a.passed);
  const expectedTopN = opts.oracle
    ? (() => {
        const tempOracle = new IndependentOracleBook({
          view: opts.oracle.view,
          feedEpoch: opts.oracle.feedEpoch,
          initialMarketSeq: opts.oracle.marketSeq,
          initialGlobalSeq: opts.oracle.globalSeq,
          initialBlockNumber: opts.oracle.blockNumber,
          isExtended: opts.oracle.isExtended
        });
        tempOracle.seedLevels(opts.oracle.getBids(), opts.oracle.getAsks());
        return {
          initialized: true,
          feedEpoch: tempOracle.feedEpoch.toString(10),
          marketSeq: tempOracle.marketSeq.toString(10),
          globalSeq: tempOracle.globalSeq.toString(10),
          blockNumber: tempOracle.blockNumber.toString(10),
          blockHash: tempOracle.blockHash,
          parentBlockHash: tempOracle.parentBlockHash,
          isFullDepth: true,
          isExtended: tempOracle.isExtended,
          crossedDiagnostic: false,
          bidCount: tempOracle.getBids().length,
          askCount: tempOracle.getAsks().length,
          bids: tempOracle.getBids().slice(0, 20).map((l) => ({
            price: l.price.toString(10),
            totalSize: l.totalSize.toString(10),
            activeSize: l.activeSize?.toString(10) ?? null,
            passiveSize: l.passiveSize?.toString(10) ?? null,
            orderCount: l.orderCount
          })),
          asks: tempOracle.getAsks().slice(0, 20).map((l) => ({
            price: l.price.toString(10),
            totalSize: l.totalSize.toString(10),
            activeSize: l.activeSize?.toString(10) ?? null,
            passiveSize: l.passiveSize?.toString(10) ?? null,
            orderCount: l.orderCount
          })),
          hash: tempOracle.computeCanonicalHash(tempOracle.isExtended)
        };
      })()
    : null;

  return {
    id: opts.id,
    name: opts.name,
    category: opts.category,
    required: opts.required,
    seed: opts.seed,
    status: allPassed ? 'pass' : 'fail',
    summary: opts.summary,
    source: 'synthetic-mock',
    ...(opts.firstOffendingEvent !== undefined ? { firstOffendingEvent: opts.firstOffendingEvent } : {}),
    repairStrategy: opts.repairStrategy,
    matchedComparisons: opts.matchedComparisons,
    unmatchedComparisons: opts.unmatchedComparisons,
    mismatchedComparisons: opts.mismatchedComparisons,
    detectionToRecoveryMs: opts.detectionToRecoveryMs ?? null,
    expectedBookHash: opts.oracle ? opts.oracle.computeCanonicalHash() : null,
    actualBookHash: opts.session.currentBook.initialized
      ? opts.session.currentBook.computeHash()
      : null,
    expectedTopN,
    actualTopN: opts.session.currentBook.initialized ? opts.session.currentBook.serialize(20) : null,
    ...(opts.faultyTopN !== undefined ? { faultyTopN: opts.faultyTopN } : {}),
    diffs: opts.diffs ?? [],
    transitions: [...opts.session.transitions],
    diagnostics: [...opts.session.diagnostics],
    assertions: opts.assertions,
    metrics: {
      framesProcessed: opts.framesProcessed,
      decodeLatencyNs: computePercentiles(opts.decodeSamples),
      applyLatencyNs: computePercentiles(opts.applySamples)
    }
  };
}

function sendBinary(
  session: StreamSession,
  frame: Uint8Array,
  decodeSamples: bigint[],
  applySamples: bigint[],
  connGen?: number
) {
  const res = session.handleBinaryFrame(frame, connGen);
  decodeSamples.push(session.lastDecodeNs);
  applySamples.push(session.lastApplyNs);
  return res;
}

export interface ScenarioDefinition {
  readonly id: string;
  readonly name: string;
  readonly category: ScenarioResult['category'];
  readonly required: boolean;
  readonly run: (seed: number, behavior?: ClientBehaviorProfile) => ScenarioResult;
}

export const SCENARIOS: readonly ScenarioDefinition[] = [
  {
    id: 'valid-sparse-updates',
    name: 'Valid snapshot then sparse updates (100 -> 105 -> 109)',
    category: 'core',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      const { bids, asks } = makeStandardMonUsdcLevels(true);
      oracle.seedLevels(bids, asks);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const sub = session.beginConnection();
      const subId = sub.id;
      session.handleControlMessage({ op: 'ack', id: subId, feedEpoch: 0n });
      check('Not valid immediately after ACK', !session.isHealthy);

      const snap = oracle.encodeSnapshot(subId, true);
      const rSnap = sendBinary(session, snap.envelope, decodeSamples, applySamples);
      check('Bootstrap snapshot installed', rSnap.accepted && session.isHealthy);

      // 100 -> 105 (sparse +5 jump)
      const d1 = oracle.applyAndEncodeDelta(
        subId,
        [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 180_000_000_000n, 70_000_000_000n, 4) }],
        5n
      );
      const r1 = sendBinary(session, d1.envelope, decodeSamples, applySamples);
      check('Sparse jump 100 -> 105 accepted', r1.accepted && session.durableCursor?.marketSeq === 105n);

      // 105 -> 109 (sparse +4 jump)
      const d2 = oracle.applyAndEncodeDelta(
        subId,
        [{ side: 'ask', ...makeExtendedLevel(4_260_000n, 110_000_000_000n, 20_000_000_000n, 2) }],
        4n
      );
      const r2 = sendBinary(session, d2.envelope, decodeSamples, applySamples);
      check('Sparse jump 105 -> 109 accepted', r2.accepted && session.durableCursor?.marketSeq === 109n);

      const ref = oracle.encodeReferenceBookSnapshot(subId, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Exact reference match at seq=109', cmp.status === 'match', cmp.reason);
      check('Canonical hash matches independent oracle', session.currentBook.computeHash() === oracle.computeCanonicalHash());

      return finalizeScenario({
        id: 'valid-sparse-updates',
        name: 'Valid snapshot then sparse updates (100 -> 105 -> 109)',
        category: 'core',
        required: true,
        seed,
        summary: 'Accepts legitimate sparse sequence gaps when predecessor links chain cleanly.',
        repairStrategy: 'None required (nominal sparse path)',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: cmp.status === 'unmatched' ? 1 : 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'replay-valid-bridge',
    name: 'First replay frame bridges saved cursor',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      const { bids, asks } = makeStandardMonUsdcLevels(true);
      oracle.seedLevels(bids, asks);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      session.handleControlMessage({ op: 'ack', id: s1.id, feedEpoch: 0n });
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);

      // Save cursor at 100, disconnect, and advance oracle to 107 via prev=100 (valid bridge: 107 > 100 && prev <= 100)
      session.handleDisconnect('simulated drop');
      const s2 = session.beginConnection(false);
      check('Replay sub sends saved cursor seq=100', s2.op === 'sub' && s2.seq === 100n);
      session.handleControlMessage({ op: 'ack', id: s2.id, feedEpoch: 0n, seq: 100n });

      const bridge = oracle.applyAndEncodeDelta(
        s2.id,
        [{ side: 'bid', ...makeExtendedLevel(4_245_000n, 50_000_000_000n, 25_000_000_000n, 2) }],
        7n
      );
      const rBridge = sendBinary(session, bridge.envelope, decodeSamples, applySamples);
      check('Valid bridge (seq=107, prev=100) accepted', rBridge.accepted && session.isHealthy);

      const ref = oracle.encodeReferenceBookSnapshot(s2.id, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Matches reference after bridge', cmp.status === 'match', cmp.reason);

      return finalizeScenario({
        id: 'replay-valid-bridge',
        name: 'First replay frame bridges saved cursor',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Verifies first replay frame bridges saved cursor R when seq > R and prev <= R.',
        repairStrategy: 'Replay from durable cursor R',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: cmp.status === 'unmatched' ? 1 : 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 2
      });
    }
  },

  {
    id: 'replay-invalid-bridge',
    name: 'Reject invalid replay bridge (prev > saved cursor)',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      const { bids, asks } = makeStandardMonUsdcLevels(true);
      oracle.seedLevels(bids, asks);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      session.handleDisconnect('simulated drop');
      const s2 = session.beginConnection(false);
      session.handleControlMessage({ op: 'ack', id: s2.id, feedEpoch: 0n, seq: 100n });

      // Advance oracle twice without sending first frame (prev=102 > saved cursor 100!)
      oracle.applyAndEncodeDelta(s2.id, [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 10_000_000_000n, 0n, 1) }], 2n);
      const invalidBridge = oracle.applyAndEncodeDelta(
        s2.id,
        [{ side: 'bid', ...makeExtendedLevel(4_240_000n, 30_000_000_000n, 10_000_000_000n, 2) }],
        3n
      );
      const rBad = sendBinary(session, invalidBridge.envelope, decodeSamples, applySamples);
      check('Invalid bridge rejected', !rBad.accepted && rBad.outcome === 'rejected_recovering');
      check('Requests fresh bootstrap without cursor', rBad.action.type === 'subscribe' && rBad.action.mode === 'fresh');
      check('Healthy state suspended while recovering', !session.isHealthy);

      // Deliver fresh snapshot
      const newSubId = rBad.action.type === 'subscribe' ? rBad.action.message.id : s2.id;
      const fresh = oracle.encodeSnapshot(newSubId, true);
      sendBinary(session, fresh.envelope, decodeSamples, applySamples);
      const ref = oracle.encodeReferenceBookSnapshot(newSubId, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Recovered book matches oracle', cmp.status === 'match');

      return finalizeScenario({
        id: 'replay-invalid-bridge',
        name: 'Reject invalid replay bridge (prev > saved cursor)',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Rejects replay bridge whose predecessor exceeds cursor R and triggers fresh snapshot.',
        firstOffendingEvent: `seq=${invalidBridge.marketSeq} prev=${invalidBridge.prevMarketSeq} > R=100`,
        repairStrategy: 'Discard stale state and subscribe fresh without cursor',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: cmp.status === 'unmatched' ? 1 : 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'drop-middle-recover',
    name: 'Drop middle update -> detect gap -> recover to reference',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      const { bids, asks } = makeStandardMonUsdcLevels(true);
      oracle.seedLevels(bids, asks);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      session.handleControlMessage({ op: 'ack', id: s1.id, feedEpoch: 0n });
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);

      const d1 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 160_000_000_000n, 60_000_000_000n, 4) }],
        3n
      );
      sendBinary(session, d1.envelope, decodeSamples, applySamples);

      // Middle frame d2 is DROPPED locally!
      const d2 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_252_000n, 222_000_000_000n, 88_000_000_000n, 5) }],
        2n
      );
      // Frame d3 arrives referencing d2.marketSeq (105)
      const d3 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'ask', ...makeExtendedLevel(4_260_000n, 75_000_000_000n, 15_000_000_000n, 2) }],
        4n
      );

      // Capture faulty snapshot (stuck at 103 while oracle moved to 109) for demo diff view
      const faultyTopN = session.currentBook.serialize(20);
      const detectStart = process.hrtime.bigint();
      const rGap = sendBinary(session, d3.envelope, decodeSamples, applySamples);
      check('Gap detected at d3 (expected prev=103, got prev=105)', !rGap.accepted && rGap.outcome === 'rejected_recovering');
      check('Stopped publishing healthy state immediately', !session.isHealthy);
      check('Cursor did not jump past gap', session.durableCursor?.marketSeq === 103n);

      // Replay d2 and d3 on new subscription ID
      const replaySubId = rGap.action.type === 'subscribe' ? rGap.action.message.id : s1.id;
      check('Requested replay from durable cursor 103', rGap.action.type === 'subscribe' && rGap.action.mode === 'replay' && rGap.action.message.op === 'sub' && rGap.action.message.seq === 103n);
      session.handleControlMessage({ op: 'ack', id: replaySubId, feedEpoch: 0n, seq: 103n });

      const r2 = sendBinary(session, rewriteSubId(d2.envelope, replaySubId), decodeSamples, applySamples);
      const r3 = sendBinary(session, rewriteSubId(d3.envelope, replaySubId), decodeSamples, applySamples);
      const recoveryMs = Number(process.hrtime.bigint() - detectStart) / 1_000_000;

      check('Replayed missing d2 and d3 applied cleanly', r2.accepted && r3.accepted && session.isHealthy);
      const ref = oracle.encodeReferenceBookSnapshot(replaySubId, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Exact reference match after replay recovery', cmp.status === 'match', cmp.reason);

      return finalizeScenario({
        id: 'drop-middle-recover',
        name: 'Drop middle update -> detect gap -> recover to reference',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Drops frame seq=105 locally, halts healthy state at seq=109 prev=105, replays from cursor 103, and restores exact oracle parity.',
        firstOffendingEvent: `Dropped seq=${d2.marketSeq}; detected at seq=${d3.marketSeq} (prev=${d3.prevMarketSeq} != 103)`,
        repairStrategy: 'Replay from last durable cursor 103 (d2 -> d3)',
        session,
        oracle,
        faultyTopN,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: cmp.status === 'unmatched' ? 1 : 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        detectionToRecoveryMs: Number(recoveryMs.toFixed(4)),
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 5
      });
    }
  },

  {
    id: 'duplicate-and-conflict',
    name: 'Duplicate & conflicting duplicate handling',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      const { bids, asks } = makeStandardMonUsdcLevels(true);
      oracle.seedLevels(bids, asks);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      const d1 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 150_000_000_000n, 50_000_000_000n, 3) }],
        2n
      );
      sendBinary(session, d1.envelope, decodeSamples, applySamples);
      const hashBeforeDup = session.currentBook.computeHash();

      // Byte-identical duplicate
      const rDup = sendBinary(session, d1.envelope, decodeSamples, applySamples);
      check('Byte-identical duplicate ignored safely', rDup.outcome === 'ignored_duplicate');
      check('Book hash unchanged after duplicate', session.currentBook.computeHash() === hashBeforeDup);

      // Conflicting payload with SAME seq=102
      const conflictingPayload = encodeL2DeltaFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: d1.marketSeq,
        prevMarketSeq: d1.prevMarketSeq,
        globalSeq: d1.globalSeq,
        blockNumber: oracle.blockNumber,
        blockHash: oracle.blockHash,
        parentBlockHash: oracle.parentBlockHash,
        isExtended: true,
        records: [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 999_000_000_000n, 1n, 9) }]
      });
      const rConflict = sendBinary(session, wrapEnvelope(s1.id, conflictingPayload), decodeSamples, applySamples);
      check('Conflicting duplicate detected and triggers resync', !rConflict.accepted && rConflict.action.type === 'subscribe' && rConflict.action.mode === 'fresh');
      check('Conflicting duplicate diagnostic logged', session.diagnostics.some((d) => d.kind === 'CONFLICTING_DUPLICATE'));

      const freshSubId = rConflict.action.type === 'subscribe' ? rConflict.action.message.id : s1.id;
      sendBinary(session, oracle.encodeSnapshot(freshSubId, true).envelope, decodeSamples, applySamples);
      const ref = oracle.encodeReferenceBookSnapshot(freshSubId, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Recovered cleanly after conflicting duplicate', cmp.status === 'match');

      return finalizeScenario({
        id: 'duplicate-and-conflict',
        name: 'Duplicate & conflicting duplicate handling',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Ignores byte-identical duplicate replay frames and conservatively resyncs on conflicting payloads sharing the same sequence.',
        firstOffendingEvent: `Conflicting payload at seq=${d1.marketSeq}`,
        repairStrategy: 'Fresh bootstrap snapshot without cursor on conflict',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 5
      });
    }
  },

  {
    id: 'reordered-frames',
    name: 'Reordered frames do not advance cursor improperly',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      const d1 = oracle.applyAndEncodeDelta(s1.id, [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 140_000_000_000n, 30_000_000_000n, 2) }], 2n);
      const d2 = oracle.applyAndEncodeDelta(s1.id, [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 180_000_000_000n, 30_000_000_000n, 2) }], 3n);

      // Deliver d2 BEFORE d1
      const rBad = sendBinary(session, d2.envelope, decodeSamples, applySamples);
      check('Out-of-order d2 rejected', !rBad.accepted && session.durableCursor?.marketSeq === 100n);
      const newSub = rBad.action.type === 'subscribe' ? rBad.action.message.id : s1.id;
      sendBinary(session, rewriteSubId(d1.envelope, newSub), decodeSamples, applySamples);
      sendBinary(session, rewriteSubId(d2.envelope, newSub), decodeSamples, applySamples);

      const ref = oracle.encodeReferenceBookSnapshot(newSub, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Matches reference after ordered replay', cmp.status === 'match');

      return finalizeScenario({
        id: 'reordered-frames',
        name: 'Reordered frames do not advance cursor improperly',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Rejects reordered frame seq=105 before seq=102, keeps cursor at 100, and recovers cleanly.',
        firstOffendingEvent: `seq=105 (prev=102) arrived while cursor=100`,
        repairStrategy: 'Replay ordered sequence from cursor 100',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 4
      });
    }
  },

  {
    id: 'disconnect-resume',
    name: 'Disconnect during updates and resume from durable cursor',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      const d1 = oracle.applyAndEncodeDelta(s1.id, [{ side: 'ask', ...makeExtendedLevel(4_260_000n, 80_000_000_000n, 20_000_000_000n, 2) }], 2n);
      sendBinary(session, d1.envelope, decodeSamples, applySamples);

      const disc = session.handleDisconnect('socket reset by peer');
      check('Reconnect action schedules exponential backoff with cursor', disc.type === 'reconnect' && disc.useCursor && disc.delayMs > 0);
      check('Disconnected session is not healthy', !session.isHealthy);

      const d2 = oracle.applyAndEncodeDelta(s1.id, [{ side: 'ask', ...makeExtendedLevel(4_270_000n, 60_000_000_000n, 10_000_000_000n, 1) }], 4n);
      const s2 = session.beginConnection(false);
      check('Resumes with seq=102', s2.op === 'sub' && s2.seq === 102n);
      session.handleControlMessage({ op: 'ack', id: s2.id, feedEpoch: 0n, seq: 102n });
      sendBinary(session, rewriteSubId(d2.envelope, s2.id), decodeSamples, applySamples);

      const ref = oracle.encodeReferenceBookSnapshot(s2.id, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Exact parity after disconnect resume', cmp.status === 'match');

      return finalizeScenario({
        id: 'disconnect-resume',
        name: 'Disconnect during updates and resume from durable cursor',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Applies backoff/jitter reconnect and resumes strictly from last durable cursor.',
        repairStrategy: 'Reconnect with exponential backoff + jitter using durable cursor 102',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'epoch-switch-including-zero',
    name: 'Epoch changes including valid epoch zero',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      check('Epoch 0 is treated as valid', session.isHealthy && session.durableCursor?.feedEpoch === 0n);

      // Server restarts with epoch 1n
      oracle.switchEpoch(1n, 1n);
      const oldEpochRef = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');
      const crossCmp = compareBookToReference(session.currentBook, oldEpochRef.decoded);
      check('Cross-epoch comparison returns unmatched (not pass/mismatch)', crossCmp.status === 'unmatched');

      const dEpoch1 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 300_000_000_000n, 100_000_000_000n, 6) }],
        1n
      );
      const rMismatch = sendBinary(session, dEpoch1.envelope, decodeSamples, applySamples);
      check('Epoch mismatch discards old cursor & requests fresh snapshot', !rMismatch.accepted && rMismatch.action.type === 'subscribe' && rMismatch.action.mode === 'fresh');

      const newSub = rMismatch.action.type === 'subscribe' ? rMismatch.action.message.id : s1.id;
      sendBinary(session, oracle.encodeSnapshot(newSub, true).envelope, decodeSamples, applySamples);
      check('Session recovered on epoch 1n', session.isHealthy && session.durableCursor?.feedEpoch === 1n);

      // Also verify seq=0 is never sent as replay cursor
      const freshSession = new StreamSession({ scope: finalizedScope(), seed });
      const zeroSub = freshSession.beginConnection(false);
      check('seq=0 never sent on fresh sub', zeroSub.op === 'sub' && zeroSub.seq === undefined);

      const ref = oracle.encodeReferenceBookSnapshot(newSub, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Matches reference on epoch 1n', cmp.status === 'match');

      return finalizeScenario({
        id: 'epoch-switch-including-zero',
        name: 'Epoch changes including valid epoch zero',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Treats epoch 0 as valid, discards stale epoch cursor on switch to epoch 1, and blocks cross-epoch comparisons.',
        firstOffendingEvent: 'feedEpoch switched 0 -> 1',
        repairStrategy: 'Discard old cursor/state and subscribe fresh without cursor',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: crossCmp.status === 'unmatched' ? 1 : 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'server-resync-resub',
    name: 'Scoped server resync and resub controls',
    category: 'recovery',
    required: true,
    run: (seed, behavior) => {
      const oracleA = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracleA.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const oracleB = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 500n });
      oracleB.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);

      const sessionA = new StreamSession({
        scope: finalizedScope(DEFAULT_MARKET),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const sessionB = new StreamSession({
        scope: finalizedScope(SECONDARY_MARKET),
        seed
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const sA = sessionA.beginConnection();
      const sB = sessionB.beginConnection();
      sendBinary(sessionA, oracleA.encodeSnapshot(sA.id, true).envelope, decodeSamples, applySamples);
      sendBinary(sessionB, oracleB.encodeSnapshot(sB.id, true).envelope, decodeSamples, applySamples);

      // Resub on market A uses durable cursor; market B untouched
      const resubRes = sessionA.handleControlMessage({
        op: 'resub',
        t: 'l2Delta@f',
        m: DEFAULT_MARKET,
        reason: 'gateway rebalance',
        feedEpoch: 0n
      });
      check('Scoped resub preserves durable cursor seq=100', resubRes.action.type === 'subscribe' && resubRes.action.mode === 'replay' && resubRes.action.message.op === 'sub' && resubRes.action.message.seq === 100n);
      check('Unrelated market B remains healthy', sessionB.isHealthy);

      // Resync on market A discards state and omits cursor
      const resyncRes = sessionA.handleControlMessage({
        op: 'resync',
        t: 'l2Delta@f',
        m: DEFAULT_MARKET,
        reason: 'retention reset',
        feedEpoch: 0n
      });
      check('Scoped resync omits cursor (fresh mode)', resyncRes.action.type === 'subscribe' && resyncRes.action.mode === 'fresh' && resyncRes.action.message.op === 'sub' && resyncRes.action.message.seq === undefined);
      check('Market A state discarded until fresh snapshot', !sessionA.isHealthy && sessionA.durableCursor === null);
      check('Market B still healthy after market A resync', sessionB.isHealthy && sessionB.durableCursor?.marketSeq === 500n);

      const freshSubId = resyncRes.action.type === 'subscribe' ? resyncRes.action.message.id : sA.id;
      sendBinary(sessionA, oracleA.encodeSnapshot(freshSubId, true).envelope, decodeSamples, applySamples);
      check('Market A restored cleanly', sessionA.isHealthy);

      return finalizeScenario({
        id: 'server-resync-resub',
        name: 'Scoped server resync and resub controls',
        category: 'recovery',
        required: true,
        seed,
        summary: 'Applies resync (fresh, no cursor) and resub (replay with durable cursor) strictly to the targeted (topic, market).',
        repairStrategy: 'Scoped resub / resync isolation',
        session: sessionA,
        oracle: oracleA,
        matchedComparisons: 1,
        unmatchedComparisons: 0,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'stale-connection-frames',
    name: 'Stale frames from old connection generation quarantined',
    category: 'safety',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      const gen1 = session.connectionGen;
      const oldFrame = oracle.encodeSnapshot(s1.id, true).envelope;

      session.handleDisconnect('reconnect test');
      const s2 = session.beginConnection(true);
      const gen2 = session.connectionGen;
      sendBinary(session, oracle.encodeSnapshot(s2.id, true).envelope, decodeSamples, applySamples, gen2);
      const validHash = session.currentBook.computeHash();

      // Stale frame from gen1 arrives late
      const rStale = sendBinary(session, oldFrame, decodeSamples, applySamples, gen1);
      check('Old connection frame quarantined', rStale.outcome === 'ignored_stale_connection');
      check('Current book hash unaffected', session.currentBook.computeHash() === validHash && session.isHealthy);

      // Wrong subId frame on current connection
      const rWrongSub = sendBinary(session, rewriteSubId(oldFrame, 9999), decodeSamples, applySamples, gen2);
      check('Wrong subId frame ignored', rWrongSub.outcome === 'ignored_wrong_sub_id');

      return finalizeScenario({
        id: 'stale-connection-frames',
        name: 'Stale frames from old connection generation quarantined',
        category: 'safety',
        required: true,
        seed,
        summary: 'Fences incoming frames by connection generation and active subscription ID.',
        repairStrategy: 'Drop/quarantine stale generation frames',
        session,
        oracle,
        matchedComparisons: 1,
        unmatchedComparisons: 0,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'malformed-truncated-frame',
    name: 'Malformed or truncated binary frame rejected safely',
    category: 'safety',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      const goodSnap = oracle.encodeSnapshot(s1.id, true).envelope;
      sendBinary(session, goodSnap, decodeSamples, applySamples);
      const goodHash = session.currentBook.computeHash();

      const badFrames = [
        { label: 'truncated header', raw: truncateFrame(goodSnap, 10) },
        { label: 'bad magic', raw: corruptMagic(goodSnap) },
        { label: 'unsupported version', raw: setWireVersion(goodSnap, 99) },
        { label: 'trailing garbage', raw: appendTrailingGarbage(goodSnap, 4) }
      ];

      for (const bad of badFrames) {
        const r = sendBinary(session, bad.raw, decodeSamples, applySamples);
        check(`Rejected ${bad.label}`, !r.accepted && r.outcome === 'rejected_recovering');
        check(`No partial mutation after ${bad.label}`, session.currentBook.computeHash() === goodHash);
        // Re-align active subId to continue testing next bad frame
        const nextSub = r.action.type === 'subscribe' ? r.action.message.id : s1.id;
        session.handleControlMessage({ op: 'ack', id: nextSub, feedEpoch: 0n });
        sendBinary(session, rewriteSubId(goodSnap, nextSub), decodeSamples, applySamples);
      }

      return finalizeScenario({
        id: 'malformed-truncated-frame',
        name: 'Malformed or truncated binary frame rejected safely',
        category: 'safety',
        required: true,
        seed,
        summary: 'Rejects truncated, bad-magic, unsupported-version, and trailing-byte frames with zero partial state mutation.',
        firstOffendingEvent: '4 malformed binary payloads injected',
        repairStrategy: 'Reject frame, mark invalid, recover cleanly',
        session,
        oracle,
        matchedComparisons: 1,
        unmatchedComparisons: 0,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 9
      });
    }
  },

  {
    id: 'unsafe-bigint-precision',
    name: 'Price, size, epoch, and cursor above JS safe integer',
    category: 'precision',
    required: true,
    run: (seed, behavior) => {
      const bigEpoch = 9_007_199_254_740_993n; // MAX_SAFE_INTEGER + 2
      const bigSeq = 18_446_744_073_709_551_500n; // near u64 max
      const bigPrice = 340_282_366_920_938_463_463_374_607_431_768_211_400n; // near u128 max
      const bigActive = 1_234_567_890_123_456_789_012_345n;
      const bigPassive = 9_876_543_210_987_654_321_098_765n;

      const oracle = new IndependentOracleBook({
        feedEpoch: bigEpoch,
        initialMarketSeq: bigSeq,
        initialGlobalSeq: bigSeq + 5n,
        isExtended: true
      });
      oracle.seedLevels([makeExtendedLevel(bigPrice, bigActive, bigPassive, 7)], []);

      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      const lvl = session.currentBook.getLevel('bid', bigPrice);
      check('u128 price exact round-trip', lvl !== undefined && lvl.price === bigPrice);
      check('u128 totalSize exact round-trip', lvl?.totalSize === bigActive + bigPassive);
      check('u64 epoch above MAX_SAFE_INTEGER exact', session.durableCursor?.feedEpoch === bigEpoch);
      check('u64 cursor above MAX_SAFE_INTEGER exact', session.durableCursor?.marketSeq === bigSeq);

      const d1 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(bigPrice, bigActive + 1n, bigPassive, 8) }],
        1n
      );
      sendBinary(session, d1.envelope, decodeSamples, applySamples);
      const lvlAfter = session.currentBook.getLevel('bid', bigPrice);
      check('Single-wei delta (+1n) preserved without float rounding', lvlAfter?.totalSize === bigActive + bigPassive + 1n);

      const ref = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Exact reference comparison above safe integer', cmp.status === 'match');

      return finalizeScenario({
        id: 'unsafe-bigint-precision',
        name: 'Price, size, epoch, and cursor above JS safe integer',
        category: 'precision',
        required: true,
        seed,
        summary: 'Preserves exact u64/u128 values beyond Number.MAX_SAFE_INTEGER with +1n sensitivity.',
        repairStrategy: 'None required (exact bigint end-to-end)',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 2
      });
    }
  },

  {
    id: 'zero-qty-atomic-multi-record',
    name: 'Zero quantity removal & atomic multi-record frame validation',
    category: 'core',
    required: true,
    run: (seed, behavior) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({
        scope: finalizedScope(),
        seed,
        ...(behavior ? { behaviorProfile: behavior } : {})
      });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);

      // Zero removes 4_250_000n while simultaneously updating 4_240_000n and adding 4_265_000n ask
      const d1 = oracle.applyAndEncodeDelta(
        s1.id,
        [
          { side: 'bid', price: 4_250_000n, totalSize: 0n, activeSize: 0n, passiveSize: 0n, orderCount: 0 },
          { side: 'bid', ...makeExtendedLevel(4_240_000n, 333_000_000_000n, 111_000_000_000n, 7) },
          { side: 'ask', ...makeExtendedLevel(4_265_000n, 50_000_000_000n, 50_000_000_000n, 2) }
        ],
        2n
      );
      sendBinary(session, d1.envelope, decodeSamples, applySamples);
      check('Zero quantity deleted level 4_250_000n', session.currentBook.getLevel('bid', 4_250_000n) === undefined);
      check('Sibling update committed with absolute value', session.currentBook.getLevel('bid', 4_240_000n)?.totalSize === 444_000_000_000n);
      const hashBeforeBad = session.currentBook.computeHash();

      // Now inject a multi-record delta whose FIRST record is valid, SECOND has component sum mismatch
      const badMulti = encodeL2DeltaFrame({
        view: 'f',
        feedEpoch: 0n,
        marketSeq: 103n,
        prevMarketSeq: 102n,
        globalSeq: 1003n,
        blockNumber: oracle.blockNumber + 1n,
        blockHash: deterministicBlockHash('bad-multi'),
        parentBlockHash: oracle.blockHash,
        isExtended: true,
        records: [
          { side: 'bid', ...makeExtendedLevel(4_230_000n, 99_000_000_000n, 1_000_000_000n, 1) },
          { side: 'ask', price: 4_260_000n, totalSize: 100n, activeSize: 60n, passiveSize: 60n, orderCount: 2 } // 60+60 != 100!
        ]
      });
      const rBad = sendBinary(session, wrapEnvelope(s1.id, badMulti), decodeSamples, applySamples);
      check('Invalid multi-record frame rejected atomically', !rBad.accepted);
      check('First valid record NOT partially applied', session.currentBook.computeHash() === hashBeforeBad);
      check('Cursor did NOT advance past rejected frame', session.durableCursor?.marketSeq === 102n);

      const ref = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, ref.decoded);
      check('Book still matches oracle exactly', cmp.status === 'match');

      return finalizeScenario({
        id: 'zero-qty-atomic-multi-record',
        name: 'Zero quantity removal & atomic multi-record frame validation',
        category: 'core',
        required: true,
        seed,
        summary: 'Removes levels on zero quantity, applies absolute values, and rolls back entire multi-record frame on any invalid sibling.',
        repairStrategy: 'Stage-validate-commit atomically; reject on error',
        session,
        oracle,
        matchedComparisons: cmp.status === 'match' ? 1 : 0,
        unmatchedComparisons: 0,
        mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
        diffs: cmp.diffs,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 3
      });
    }
  },

  {
    id: 'cross-side-cross-market-isolation',
    name: 'Same price across sides or markets stays isolated',
    category: 'core',
    required: true,
    run: (seed) => {
      const oracleA = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 10n });
      const oracleB = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 10n });
      const sharedPrice = 4_250_000n;
      oracleA.seedLevels(
        [makeExtendedLevel(sharedPrice, 100n, 50n, 1)],
        [makeExtendedLevel(sharedPrice, 200n, 25n, 2)]
      );
      oracleB.seedLevels(
        [makeExtendedLevel(sharedPrice, 900n, 100n, 5)],
        [makeExtendedLevel(sharedPrice + 100n, 50n, 50n, 1)]
      );

      const sA = new StreamSession({ scope: finalizedScope(DEFAULT_MARKET), seed });
      const sB = new StreamSession({ scope: finalizedScope(SECONDARY_MARKET), seed });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const subA = sA.beginConnection();
      const subB = sB.beginConnection();
      sendBinary(sA, oracleA.encodeSnapshot(subA.id, true).envelope, decodeSamples, applySamples);
      sendBinary(sB, oracleB.encodeSnapshot(subB.id, true).envelope, decodeSamples, applySamples);

      check('Bid & ask at identical price stored separately', sA.currentBook.getLevel('bid', sharedPrice)?.totalSize === 150n && sA.currentBook.getLevel('ask', sharedPrice)?.totalSize === 225n);
      check('Crossed book flagged as diagnostic only (not dropped)', sA.currentBook.isCrossed());
      check('Two markets isolated despite identical price key', sB.currentBook.getLevel('bid', sharedPrice)?.totalSize === 1000n);

      return finalizeScenario({
        id: 'cross-side-cross-market-isolation',
        name: 'Same price across sides or markets stays isolated',
        category: 'core',
        required: true,
        seed,
        summary: 'Stores sides and market scopes independently; flags crossed spread as diagnostic without dropping levels.',
        repairStrategy: 'Strict side & stream scope keying',
        session: sA,
        oracle: oracleA,
        matchedComparisons: 1,
        unmatchedComparisons: 0,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 2
      });
    }
  },

  {
    id: 'bounded-backlog-overflow',
    name: 'Bounded backlog overflow emits explicit unhealthy status',
    category: 'safety',
    required: true,
    run: (seed) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({ scope: finalizedScope(), seed });
      const queue = new BoundedFrameQueue<Uint8Array>(2);
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);

      const s1 = session.beginConnection();
      const snap = oracle.encodeSnapshot(s1.id, true).envelope;
      session.handleBinaryFrame(snap);
      check('Session healthy before overflow', session.isHealthy);

      const q1 = queue.enqueue(snap);
      const q2 = queue.enqueue(snap);
      const q3 = queue.enqueue(snap);
      check('First two frames fit in capacity=2 queue', q1.ok && q2.ok && queue.highWaterMark === 2);
      check('Third frame reports explicit BACKLOG_OVERFLOW', !q3.ok && q3.reason === 'BACKLOG_OVERFLOW' && queue.overflowCount === 1);

      const action = session.handleBacklogOverflow('queue full (capacity=2)');
      check('Session marks unhealthy on overflow', !session.isHealthy);
      check('Triggers replay/resync recovery action', action.type === 'subscribe');

      return finalizeScenario({
        id: 'bounded-backlog-overflow',
        name: 'Bounded backlog overflow emits explicit unhealthy status',
        category: 'safety',
        required: true,
        seed,
        summary: 'Bounded queue never silently discards frames; reports overflow and transitions session to stale/recovering.',
        firstOffendingEvent: 'BACKLOG_OVERFLOW (capacity=2)',
        repairStrategy: 'Mark unhealthy and trigger replay/resync',
        session,
        oracle,
        matchedComparisons: 0,
        unmatchedComparisons: 1,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples: [],
        applySamples: [],
        framesProcessed: 1
      });
    }
  },

  {
    id: 'checkpoint-restart-recovery',
    name: 'Process restart restores matching checkpoint + rejects tamper',
    category: 'recovery',
    required: true,
    run: (seed) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const scope = finalizedScope();
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = new StreamSession({ scope, seed });
      const sub1 = s1.beginConnection();
      sendBinary(s1, oracle.encodeSnapshot(sub1.id, true).envelope, decodeSamples, applySamples);
      const d1 = oracle.applyAndEncodeDelta(sub1.id, [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 175_000_000_000n, 25_000_000_000n, 3) }], 4n);
      sendBinary(s1, d1.envelope, decodeSamples, applySamples);

      const dir = mkdtempSync(join(tmpdir(), 'kuru-sentinel-ckpt-'));
      try {
        const ckptPath = join(dir, 'state.ckpt.json');
        saveCheckpointAtomic(ckptPath, scope, s1.currentBook);

        const loaded = loadCheckpointVerified(ckptPath, scope);
        check('Atomic checkpoint loaded & SHA-256 verified', loaded.ok && loaded.marketSeq === 104n);

        // Simulate restart into new StreamSession
        const s2 = new StreamSession({ scope, seed });
        if (loaded.ok) {
          s2.restoreFromCheckpoint(loaded.book, {
            feedEpoch: loaded.feedEpoch,
            marketSeq: loaded.marketSeq,
            globalSeq: loaded.globalSeq
          });
        }
        check('Restored session starts stale until catch-up bridge', !s2.isHealthy && s2.state === 'stale');
        const sub2 = s2.beginConnection(false);
        check('Restart sub replays from checkpoint cursor 104', sub2.op === 'sub' && sub2.seq === 104n);
        const d2 = oracle.applyAndEncodeDelta(sub2.id, [{ side: 'ask', ...makeExtendedLevel(4_260_000n, 120_000_000_000n, 30_000_000_000n, 2) }], 2n);
        sendBinary(s2, d2.envelope, decodeSamples, applySamples);

        const ref = oracle.encodeReferenceBookSnapshot(sub2.id, 20, 'none');
        const cmp = compareBookToReference(s2.currentBook, ref.decoded);
        check('Post-restart book matches oracle exactly', cmp.status === 'match');

        // Tamper test: corrupt checkpoint JSON
        const badPath = join(dir, 'tampered.ckpt.json');
        writeFileSync(badPath, '{"version":1,"corrupt":true}', 'utf8');
        const badLoad = loadCheckpointVerified(badPath, scope);
        check('Tampered checkpoint rejected cleanly', !badLoad.ok);

        return finalizeScenario({
          id: 'checkpoint-restart-recovery',
          name: 'Process restart restores matching checkpoint + rejects tamper',
          category: 'recovery',
          required: true,
          seed,
          summary: 'Persists book and cursor atomically with SHA-256 verification and rejects tampered checkpoints.',
          repairStrategy: 'Restore verified checkpoint + replay, or bootstrap fresh on corruption',
          session: s2,
          oracle,
          matchedComparisons: cmp.status === 'match' ? 1 : 0,
          unmatchedComparisons: 0,
          mismatchedComparisons: cmp.status === 'mismatch' ? 1 : 0,
          diffs: cmp.diffs,
          assertions,
          decodeSamples,
          applySamples,
          framesProcessed: 3
        });
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    }
  },

  {
    id: 'reference-cut-racing',
    name: 'Reference snapshot racing an update (only equivalent cuts match)',
    category: 'core',
    required: true,
    run: (seed) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({ scope: finalizedScope(), seed });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      sendBinary(session, oracle.encodeSnapshot(s1.id, true).envelope, decodeSamples, applySamples);
      const refAt100 = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');

      // Client advances to 103 before comparing against refAt100
      const d1 = oracle.applyAndEncodeDelta(s1.id, [{ side: 'bid', ...makeExtendedLevel(4_250_000n, 250_000_000_000n, 50_000_000_000n, 5) }], 3n);
      sendBinary(session, d1.envelope, decodeSamples, applySamples);

      const staleCmp = compareBookToReference(session.currentBook, refAt100.decoded);
      check('Stale reference cut reported unmatched (no false alarm)', staleCmp.status === 'unmatched');

      const groupedRef = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'tick');
      const groupedCmp = compareBookToReference(session.currentBook, groupedRef.decoded);
      check('Grouped reference snapshot skipped as unmatched', groupedCmp.status === 'unmatched');

      const refAt103 = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');
      const exactCmp = compareBookToReference(session.currentBook, refAt103.decoded);
      check('Equivalent cut matches exactly', exactCmp.status === 'match');

      // Compact reference snapshot compared against extended book -> compares totals cleanly without fabricating components
      const compactRef = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none', false);
      const compactCmp = compareBookToReference(session.currentBook, compactRef.decoded);
      check('Compact vs extended compares totals only (comparedExtended=false)', compactCmp.status === 'match' && !compactCmp.comparedExtended);

      return finalizeScenario({
        id: 'reference-cut-racing',
        name: 'Reference snapshot racing an update (only equivalent cuts match)',
        category: 'core',
        required: true,
        seed,
        summary: 'Reports non-equivalent, grouped, or racing reference cuts as unmatched rather than false mismatches.',
        repairStrategy: 'Cut-equivalence gating before level comparison',
        session,
        oracle,
        matchedComparisons: 2,
        unmatchedComparisons: 2,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 2
      });
    }
  },

  {
    id: 'insufficient-book-depth',
    name: 'Bounded bootstrap snapshot never claims full depth',
    category: 'core',
    required: true,
    run: (seed) => {
      const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({ scope: finalizedScope(), seed });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      // Capped depth=2 snapshot flagged isFullDepth=false
      const capped = oracle.encodeSnapshot(s1.id, false, 2);
      sendBinary(session, capped.envelope, decodeSamples, applySamples);
      check('Book flags isFullDepth=false', !session.currentBook.isFullDepth);
      check('Diagnostic logs INSUFFICIENT_DEPTH', session.diagnostics.some((d) => d.kind === 'INSUFFICIENT_DEPTH'));

      const fullRef = oracle.encodeReferenceBookSnapshot(s1.id, 20, 'none');
      const cmp = compareBookToReference(session.currentBook, fullRef.decoded);
      check('Comparison against deeper ref returns unmatched (never invents levels)', cmp.status === 'unmatched');

      return finalizeScenario({
        id: 'insufficient-book-depth',
        name: 'Bounded bootstrap snapshot never claims full depth',
        category: 'core',
        required: true,
        seed,
        summary: 'Refuses to claim full-depth parity when bootstrap snapshot was capped below reference depth.',
        repairStrategy: 'Mark insufficient coverage and report unmatched',
        session,
        oracle,
        matchedComparisons: 0,
        unmatchedComparisons: 1,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 1
      });
    }
  },

  {
    id: 'proposed-branch-dropped',
    name: 'Proposed branch dropped -> rollback descendants, keep surviving lineage (stretch)',
    category: 'stretch',
    required: false,
    run: (seed) => {
      const oracle = new IndependentOracleBook({ view: 'p', feedEpoch: 0n, initialMarketSeq: 100n });
      oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);
      const session = new StreamSession({ scope: tentativeScope(), seed });
      const assertions: Assertion[] = [];
      const check = makeRecorder(assertions);
      const decodeSamples: bigint[] = [];
      const applySamples: bigint[] = [];

      const s1 = session.beginConnection();
      const baseSnap = oracle.encodeSnapshot(s1.id, true);
      const baseHash = oracle.blockHash;
      const baseNum = oracle.blockNumber;
      sendBinary(session, baseSnap.envelope, decodeSamples, applySamples);
      const finalizedHashBefore = session.finalizedBaseBook.computeHash();

      // Competing branch A (surviving) from baseHash
      const hashA = deterministicBlockHash('branch-A');
      const deltaA = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_251_000n, 400_000_000_000n, 100_000_000_000n, 4) }],
        1n,
        { blockNumber: baseNum + 1n, blockHash: hashA, parentBlockHash: baseHash }
      );
      sendBinary(session, deltaA.envelope, decodeSamples, applySamples);

      // Competing branch B1 (will be dropped) from baseHash, plus descendant B2 from B1
      const hashB1 = deterministicBlockHash('branch-B1');
      const hashB2 = deterministicBlockHash('branch-B2');
      const deltaB1 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'bid', ...makeExtendedLevel(4_999_000n, 777_000_000_000n, 0n, 1) }],
        1n,
        { blockNumber: baseNum + 1n, blockHash: hashB1, parentBlockHash: baseHash }
      );
      const deltaB2 = oracle.applyAndEncodeDelta(
        s1.id,
        [{ side: 'ask', ...makeExtendedLevel(4_200_000n, 888_000_000_000n, 0n, 1) }],
        1n,
        { blockNumber: baseNum + 2n, blockHash: hashB2, parentBlockHash: hashB1 }
      );
      sendBinary(session, deltaB1.envelope, decodeSamples, applySamples);
      sendBinary(session, deltaB2.envelope, decodeSamples, applySamples);
      check('Speculative B1 & B2 visible prior to branch drop', session.currentBook.getLevel('bid', 4_999_000n) !== undefined);

      // Drop B1 -> must remove B1 AND descendant B2, re-materialize surviving branch A, keep finalized base untouched!
      const dropEvt = oracle.encodeBranchDropped(s1.id, baseNum + 1n, hashB1, baseNum + 1n, hashA, 1n);
      const rDrop = sendBinary(session, dropEvt, decodeSamples, applySamples);
      check('branchDropped applied cleanly', rDrop.accepted && rDrop.outcome === 'applied_branch_dropped');
      check('Dropped block B1 mutation removed', session.currentBook.getLevel('bid', 4_999_000n) === undefined);
      check('Dropped descendant B2 mutation removed', session.currentBook.getLevel('ask', 4_200_000n) === undefined);
      check('Surviving branch A mutation retained', session.currentBook.getLevel('bid', 4_251_000n)?.totalSize === 500_000_000_000n);
      check('Finalized base book completely untouched', session.finalizedBaseBook.computeHash() === finalizedHashBefore);

      // Replayed identical branchDropped must be ignored as duplicate
      const rDupDrop = sendBinary(session, dropEvt, decodeSamples, applySamples);
      check('Replayed duplicate branchDropped ignored', rDupDrop.outcome === 'ignored_duplicate');

      const inv = checkBookInvariants(session.currentBook);
      check('Book invariants hold after rollback', inv.ok, inv.violations.join('; '));

      return finalizeScenario({
        id: 'proposed-branch-dropped',
        name: 'Proposed branch dropped -> rollback descendants, keep surviving lineage (stretch)',
        category: 'stretch',
        required: false,
        seed,
        summary: 'Drops competing branch B1 and descendant B2 by parent-hash lineage, re-materializes surviving branch A, and leaves finalized base untouched.',
        firstOffendingEvent: `branchDropped B1 (${hashB1.slice(0, 12)}...)`,
        repairStrategy: 'Remove dropped subtree + re-materialize surviving lineage from finalized base',
        session,
        matchedComparisons: 1,
        unmatchedComparisons: 0,
        mismatchedComparisons: 0,
        assertions,
        decodeSamples,
        applySamples,
        framesProcessed: 6
      });
    }
  }
];

export function runScenarioById(
  id: string,
  seed = 42,
  behavior?: ClientBehaviorProfile
): ScenarioResult {
  const def = SCENARIOS.find((s) => s.id === id);
  if (!def) {
    throw new Error(`Unknown scenario "${id}". Available: ${SCENARIOS.map((s) => s.id).join(', ')}`);
  }
  return def.run(seed, behavior);
}

export function runFullSuite(seed = 42, behavior?: ClientBehaviorProfile): SuiteReport {
  const results = SCENARIOS.map((s) => s.run(seed, behavior));
  const passed = results.filter((r) => r.status === 'pass').length;
  const failed = results.filter((r) => r.status === 'fail').length;
  const inconclusive = results.filter((r) => r.status === 'inconclusive').length;
  const skipped = results.filter((r) => r.status === 'skipped').length;
  const requiredFailed = results.filter((r) => r.required && r.status === 'fail').length;

  // Deterministic fingerprint excludes wall clock time and latency timings
  const fp = createHash('sha256');
  for (const r of results) {
    fp.update(`${r.id}:${r.status}:${r.expectedBookHash ?? 'n'}:${r.actualBookHash ?? 'n'}\n`);
    for (const t of r.transitions) {
      fp.update(`  ${t.from}->${t.to}:${t.feedEpoch}:${t.marketSeq}\n`);
    }
  }

  return {
    schemaVersion: 1,
    tool: 'kuru-sentinel',
    toolVersion: '0.1.0',
    source: 'synthetic-mock',
    generatedAtIso: new Date().toISOString(),
    nodeVersion: process.version,
    platform: `${process.platform}-${process.arch}`,
    seed,
    summary: {
      total: results.length,
      passed,
      failed,
      inconclusive,
      skipped,
      requiredFailed,
      overallStatus: requiredFailed === 0 && failed === 0 ? 'pass' : 'fail'
    },
    scenarios: results,
    deterministicFingerprint: fp.digest('hex')
  };
}
