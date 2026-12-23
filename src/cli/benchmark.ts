import { computePercentiles } from '../conformance/index.js';
import {
  decodeEnvelope,
  encodeL2DeltaFrame,
  wrapEnvelope
} from '../protocol/index.js';
import {
  IndependentOracleBook,
  createSeededRng,
  deterministicBlockHash,
  makeExtendedLevel,
  makeStandardMonUsdcLevels
} from '../scenarios/index.js';
import { StreamSession } from '../session/index.js';

export interface BenchmarkReport {
  readonly schemaVersion: number;
  readonly source: 'synthetic-local-benchmark';
  readonly nodeVersion: string;
  readonly platform: string;
  readonly warmupUpdates: number;
  readonly measuredUpdates: number;
  readonly framesPerSec: number;
  readonly totalWallMs: number;
  readonly decodeLatencyNs: ReturnType<typeof computePercentiles>;
  readonly applyLatencyNs: ReturnType<typeof computePercentiles>;
  readonly rssBytes: number;
  readonly heapUsedBytes: number;
  readonly note: string;
}

/**
 * Local bounded decode+apply replay benchmark.
 * Measures strictly client-side overhead (NOT venue or network latency).
 */
export function runLocalBenchmark(
  measuredUpdates = 50_000,
  warmupUpdates = 5_000,
  seed = 42
): BenchmarkReport {
  const rng = createSeededRng(seed);
  const oracle = new IndependentOracleBook({ feedEpoch: 0n, initialMarketSeq: 1n });
  oracle.seedLevels(makeStandardMonUsdcLevels(true).bids, makeStandardMonUsdcLevels(true).asks);

  const session = new StreamSession({
    scope: { network: 'local', market: '0xbench', view: 'f', topic: 'l2Delta@f' },
    seed
  });
  const sub = session.beginConnection();
  const snap = oracle.encodeSnapshot(sub.id, true);
  session.handleBinaryFrame(snap.envelope);

  // Pre-encode frames so benchmark isolates decode + validate + apply cost
  const total = warmupUpdates + measuredUpdates;
  const frames: Uint8Array[] = [];
  let seq = oracle.marketSeq;
  let globalSeq = oracle.globalSeq;
  let blockNum = oracle.blockNumber;
  let prevHash = oracle.blockHash;

  for (let i = 0; i < total; i++) {
    const prevSeq = seq;
    const step = 1n + BigInt(Math.floor(rng() * 4));
    seq += step;
    globalSeq += step;
    blockNum += 1n;
    const nextHash = deterministicBlockHash(`bench:${i}`);
    const side = rng() < 0.5 ? 'bid' : 'ask';
    const price = side === 'bid'
      ? 4_250_000n - BigInt(Math.floor(rng() * 50)) * 1_000n
      : 4_260_000n + BigInt(Math.floor(rng() * 50)) * 1_000n;
    const active = BigInt(1 + Math.floor(rng() * 500)) * 1_000_000_000n;
    const passive = BigInt(Math.floor(rng() * 200)) * 1_000_000_000n;
    const payload = encodeL2DeltaFrame({
      view: 'f',
      feedEpoch: 0n,
      marketSeq: seq,
      prevMarketSeq: prevSeq,
      globalSeq,
      blockNumber: blockNum,
      blockHash: nextHash,
      parentBlockHash: prevHash,
      isExtended: true,
      records: [{ side, ...makeExtendedLevel(price, active, passive, 1 + Math.floor(rng() * 5)) }]
    });
    prevHash = nextHash;
    frames.push(wrapEnvelope(sub.id, payload));
  }

  // Warmup (discard timings)
  for (let i = 0; i < warmupUpdates; i++) {
    session.handleBinaryFrame(frames[i]!);
  }

  // Measured window
  const decodeSamples: bigint[] = [];
  const applySamples: bigint[] = [];
  const startAll = process.hrtime.bigint();
  for (let i = warmupUpdates; i < total; i++) {
    const raw = frames[i]!;
    const t0 = process.hrtime.bigint();
    const env = decodeEnvelope(raw);
    const t1 = process.hrtime.bigint();
    session.handleBinaryFrame(raw);
    const t2 = process.hrtime.bigint();
    void env;
    decodeSamples.push(t1 - t0);
    applySamples.push(t2 - t1);
  }
  const totalWallNs = process.hrtime.bigint() - startAll;
  const totalWallMs = Number(totalWallNs) / 1_000_000;
  const framesPerSec = Math.round((measuredUpdates / totalWallMs) * 1000);
  const mem = process.memoryUsage();

  return {
    schemaVersion: 1,
    source: 'synthetic-local-benchmark',
    nodeVersion: process.version,
    platform: `${process.platform}-${process.arch}`,
    warmupUpdates,
    measuredUpdates,
    framesPerSec,
    totalWallMs: Number(totalWallMs.toFixed(2)),
    decodeLatencyNs: computePercentiles(decodeSamples),
    applyLatencyNs: computePercentiles(applySamples),
    rssBytes: mem.rss,
    heapUsedBytes: mem.heapUsed,
    note: 'Client-side local synthetic decode+apply throughput only. Does NOT measure Kuru server or network latency.'
  };
}
