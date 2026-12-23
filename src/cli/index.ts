#!/usr/bin/env node
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import WebSocket from 'ws';
import { TranscriptWriter, loadTranscript } from '../capture/index.js';
import { SuiteReport, compareBookToReference } from '../conformance/index.js';
import {
  GATEWAY_ENDPOINTS,
  NetworkName,
  ServerControlMessage,
  createDefaultDecoderAdapter,
  createLiveKxmdDecoderAdapter,
  decodeLiveKxmdEnvelope,
  fetchActiveMarkets,
  findMarket,
  isLiveKxmdEnvelope,
  parseExactJson,
  stringifyBigIntAsString,
  stringifyExactControlJson
} from '../protocol/index.js';
import { SCENARIOS, runFullSuite, runScenarioById } from '../scenarios/index.js';
import { StreamSession } from '../session/index.js';
import { runLocalBenchmark } from './benchmark.js';
import { generateSyntheticFixtures } from './fixtures.js';
import { renderHtmlReport } from './html-report.js';

function parseArgs(argv: string[]): { cmd: string; flags: Map<string, string> } {
  const cmd = argv[0] ?? 'help';
  const flags = new Map<string, string>();
  for (let i = 1; i < argv.length; i++) {
    const token = argv[i]!;
    if (token.startsWith('--')) {
      const key = token.slice(2);
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        flags.set(key, next);
        i++;
      } else {
        flags.set(key, 'true');
      }
    }
  }
  return { cmd, flags };
}

function parseDurationMs(input: string): number {
  const m = /^(\d+)(ms|s|m)$/.exec(input.trim());
  if (!m) return 60_000;
  const n = Number(m[1]);
  const unit = m[2];
  if (unit === 'ms') return n;
  if (unit === 's') return n * 1000;
  return n * 60_000;
}

async function cmdMarkets(flags: Map<string, string>): Promise<number> {
  const network = (flags.get('network') ?? 'testnet') as Exclude<NetworkName, 'local'>;
  if (network !== 'mainnet' && network !== 'testnet') {
    console.error(`Invalid --network "${network}". Use mainnet or testnet.`);
    return 1;
  }
  const catalog = await fetchActiveMarkets(network);
  console.log(`Active markets on ${network} (${catalog.markets.length}) from ${catalog.sourceUrl}:`);
  for (const m of catalog.markets) {
    console.log(
      `  ${m.symbol.padEnd(12)} ${m.baseAsset}/${m.quoteAsset}`.padEnd(28) +
        ` ${m.address}  tick=${m.tickSize.toString(10)}`
    );
  }
  return 0;
}

async function cmdCapture(flags: Map<string, string>): Promise<number> {
  const network = (flags.get('network') ?? 'testnet') as Exclude<NetworkName, 'local'>;
  if (network !== 'mainnet' && network !== 'testnet') {
    console.error(`Invalid --network "${network}". Use mainnet or testnet.`);
    return 1;
  }
  const marketQuery = flags.get('market') ?? 'MON/USDC';
  const durationMs = parseDurationMs(flags.get('duration') ?? '60s');
  const maxBytes = Number(flags.get('max-bytes') ?? String(16 * 1024 * 1024));
  const outPath = flags.get('out') ?? `fixtures/recorded/${network}-${Date.now()}.ndjson`;

  console.log(`[sentinel capture] Discovering market "${marketQuery}" on ${network}...`);
  const catalog = await fetchActiveMarkets(network);
  const market = findMarket(catalog.markets, marketQuery);
  if (!market) {
    console.error(
      `Market "${marketQuery}" not found in ${catalog.markets.length} active markets from ${catalog.sourceUrl}\nAvailable:`
    );
    for (const m of catalog.markets) {
      console.error(`  - ${m.symbol} (${m.baseAsset}/${m.quoteAsset}) ${m.address}`);
    }
    return 1;
  }

  const wsUrl = GATEWAY_ENDPOINTS[network].wsUrl;
  console.log(`[sentinel capture] Connecting read-only to ${wsUrl} for ${market.symbol} (${market.address}) for ${durationMs}ms...`);

  const writer = new TranscriptWriter(
    outPath,
    {
      network,
      market: market.address,
      view: 'f',
      topic: 'l2Delta@f',
      decoderId: 'raw-unverified-live',
      synthetic: false,
      startedAtIso: new Date().toISOString(),
      note: `Read-only live capture of ${market.symbol}; verify decoder compatibility before asserting live parity.`
    },
    maxBytes
  );

  await new Promise<void>((resolvePromise, rejectPromise) => {
    const ws = new WebSocket(wsUrl);
    const timer = setTimeout(() => ws.close(), durationMs);

    ws.on('open', () => {
      const subDelta = stringifyExactControlJson({ op: 'sub', id: 1, t: 'l2Delta@f', m: market.address });
      const subBook = stringifyExactControlJson({
        op: 'sub',
        id: 2,
        t: 'l2Book@f@500',
        m: market.address,
        n: 20,
        g: 'none',
        e: true
      });
      writer.appendText(subDelta, { direction: 'out', connectionGen: 1, subId: 1 });
      writer.appendText(subBook, { direction: 'out', connectionGen: 1, subId: 2 });
      ws.send(subDelta);
      ws.send(subBook);
    });

    ws.on('message', (data, isBinary) => {
      if (isBinary) {
        const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);
        const subId = isLiveKxmdEnvelope(buf)
          ? Number(buf.readBigUInt64BE(0))
          : buf.byteLength >= 4
            ? buf.readUInt32BE(0)
            : null;
        if (!writer.appendBinary(buf, { direction: 'in', connectionGen: 1, subId })) {
          console.warn('[sentinel capture] Hit maxBytes cap; stopping capture.');
          ws.close();
        }
      } else {
        writer.appendText(data.toString('utf8'), { direction: 'in', connectionGen: 1, subId: null });
      }
    });

    ws.on('close', () => {
      clearTimeout(timer);
      resolvePromise();
    });

    ws.on('error', (err) => {
      clearTimeout(timer);
      rejectPromise(err);
    });
  });

  console.log(
    `[sentinel capture] Saved ${writer.frameCount} frames (${writer.totalBytes} bytes) to ${outPath}`
  );
  return 0;
}

function cmdReplay(flags: Map<string, string>): number {
  const input = flags.get('input');
  if (!input) {
    console.error('Usage: sentinel replay --input <transcript.ndjson> [--decoder auto|live|synthetic]');
    return 1;
  }
  const decoderMode = flags.get('decoder') ?? 'auto';
  const transcript = loadTranscript(input);
  const firstBin = transcript.frames.find((f) => f.direction === 'in' && f.frameKind === 'binary' && f.payloadBase64);
  const detectedLive =
    firstBin?.payloadBase64 !== undefined
      ? isLiveKxmdEnvelope(Buffer.from(firstBin.payloadBase64, 'base64'))
      : false;
  const useLive = decoderMode === 'live' || (decoderMode === 'auto' && detectedLive);
  const decoder = useLive ? createLiveKxmdDecoderAdapter() : createDefaultDecoderAdapter();

  const session = new StreamSession({
    scope: {
      network: transcript.header.network,
      market: transcript.header.market,
      view: transcript.header.view,
      topic: transcript.header.topic
    },
    decoder
  });

  // Track which subscription ID belongs to the delta stream vs reference stream
  let deltaSubId: number | null = null;
  let refSubId: number | null = null;
  let rejected = 0;
  let refMatched = 0;
  let refUnmatched = 0;
  let refMismatched = 0;
  let firstSubSent = false;

  for (const frame of transcript.frames) {
    if (frame.direction === 'out' && frame.frameKind === 'text' && frame.text) {
      const parsed = parseExactJson(frame.text) as Record<string, unknown>;
      if (parsed['op'] === 'sub') {
        const topic = typeof parsed['t'] === 'string' ? parsed['t'] : '';
        const id = typeof parsed['id'] === 'number' ? parsed['id'] : null;
        if (topic.startsWith('l2Book')) {
          refSubId = id;
        } else if (!firstSubSent) {
          deltaSubId = id;
          firstSubSent = true;
          session.beginConnection(parsed['seq'] === undefined);
        }
      }
      continue;
    }
    if (frame.direction !== 'in') continue;
    if (frame.frameKind === 'text' && frame.text) {
      const msg = parseExactJson(frame.text) as ServerControlMessage;
      // Only route ack/control matching the delta stream into the delta session
      if (msg.op === 'ack' && refSubId !== null && msg.id === refSubId) continue;
      session.handleControlMessage(msg, frame.connectionGen);
    } else if (frame.frameKind === 'binary' && frame.payloadBase64) {
      const bytes = Buffer.from(frame.payloadBase64, 'base64');
      if (useLive && isLiveKxmdEnvelope(bytes)) {
        const decoded = decodeLiveKxmdEnvelope(bytes);
        if (refSubId !== null && decoded.subId === refSubId && decoded.payload.kind === 'l2BookSnapshot') {
          const cmp = compareBookToReference(session.currentBook, decoded.payload);
          if (cmp.status === 'match') refMatched++;
          else if (cmp.status === 'mismatch') refMismatched++;
          else refUnmatched++;
          continue;
        }
        if (deltaSubId !== null && decoded.subId !== deltaSubId) continue;
      }
      const res = session.handleBinaryFrame(bytes, frame.connectionGen);
      if (!res.accepted) rejected++;
    }
  }

  const output = {
    input,
    decoderUsed: decoder.decoderId,
    synthetic: transcript.header.synthetic,
    header: transcript.header,
    finalState: session.state,
    healthy: session.isHealthy,
    rejectedFrames: rejected,
    referenceComparisons: {
      matched: refMatched,
      unmatched: refUnmatched,
      mismatched: refMismatched
    },
    durableCursor: session.durableCursor
      ? {
          feedEpoch: session.durableCursor.feedEpoch.toString(10),
          marketSeq: session.durableCursor.marketSeq.toString(10),
          globalSeq: session.durableCursor.globalSeq.toString(10)
        }
      : null,
    bookHash: session.currentBook.initialized ? session.currentBook.computeHash() : null,
    topBids: session.currentBook.initialized
      ? session.currentBook.getSortedBids(5).map((l) => ({
          price: l.price.toString(10),
          totalSize: l.totalSize.toString(10),
          activeSize: l.activeSize?.toString(10) ?? null,
          passiveSize: l.passiveSize?.toString(10) ?? null,
          orderCount: l.orderCount
        }))
      : [],
    topAsks: session.currentBook.initialized
      ? session.currentBook.getSortedAsks(5).map((l) => ({
          price: l.price.toString(10),
          totalSize: l.totalSize.toString(10),
          activeSize: l.activeSize?.toString(10) ?? null,
          passiveSize: l.passiveSize?.toString(10) ?? null,
          orderCount: l.orderCount
        }))
      : [],
    transitions: session.transitions,
    diagnostics: session.diagnostics
  };
  console.log(stringifyBigIntAsString(output, 2));
  return refMismatched > 0 ? 1 : 0;
}

function cmdScenario(flags: Map<string, string>): number {
  const name = flags.get('name');
  if (!name) {
    console.error(`Usage: sentinel scenario --name <id> [--seed 42]\nAvailable:\n  ${SCENARIOS.map((s) => s.id).join('\n  ')}`);
    return 1;
  }
  const seed = Number(flags.get('seed') ?? '42');
  const result = runScenarioById(name, seed);
  console.log(stringifyBigIntAsString(result, 2));
  return result.required && result.status === 'fail' ? 1 : 0;
}

function cmdSuite(flags: Map<string, string>): number {
  const seed = Number(flags.get('seed') ?? '42');
  const outDir = flags.get('out') ?? 'reports/latest';
  mkdirSync(outDir, { recursive: true });
  const report = runFullSuite(seed);
  const jsonPath = join(outDir, 'report.json');
  writeFileSync(jsonPath, stringifyBigIntAsString(report, 2), 'utf8');
  console.log(
    `[sentinel suite] ${report.summary.passed}/${report.summary.total} passed (failed=${report.summary.failed}, requiredFailed=${report.summary.requiredFailed})`
  );
  console.log(`[sentinel suite] Fingerprint: ${report.deterministicFingerprint}`);
  console.log(`[sentinel suite] Report JSON: ${resolve(jsonPath)}`);
  return report.summary.requiredFailed > 0 || report.summary.failed > 0 ? 1 : 0;
}

function cmdReport(flags: Map<string, string>): number {
  const runDir = flags.get('run') ?? 'reports/latest';
  const format = flags.get('format') ?? 'html';
  const jsonPath = join(runDir, 'report.json');
  const report = JSON.parse(readFileSync(jsonPath, 'utf8')) as SuiteReport;
  if (format === 'html') {
    const html = renderHtmlReport(report);
    const outPath = join(runDir, 'report.html');
    writeFileSync(outPath, html, 'utf8');
    console.log(`[sentinel report] HTML report written to ${resolve(outPath)}`);
    return 0;
  }
  console.log(stringifyBigIntAsString(report, 2));
  return 0;
}

function cmdBenchmark(flags: Map<string, string>): number {
  const updates = Number(flags.get('updates') ?? '50000');
  const warmup = Number(flags.get('warmup') ?? '5000');
  const seed = Number(flags.get('seed') ?? '42');
  const outPath = flags.get('out');
  const result = runLocalBenchmark(updates, warmup, seed);
  const text = stringifyBigIntAsString(result, 2);
  if (outPath) {
    mkdirSync(join(outPath, '..'), { recursive: true });
    writeFileSync(outPath, text, 'utf8');
  }
  console.log(text);
  return 0;
}

function cmdFixtures(flags: Map<string, string>): number {
  const outDir = flags.get('out') ?? 'fixtures/synthetic';
  const files = generateSyntheticFixtures(outDir);
  console.log(`[sentinel fixtures] Generated:\n${files.map((f) => `  - ${f}`).join('\n')}`);
  return 0;
}

function printHelp(): void {
  console.log(`Kuru Sentinel v0.1.0 — Read-only KXMD protocol conformance & recovery harness

Commands:
  sentinel markets   --network testnet|mainnet
  sentinel capture   --network testnet|mainnet --market MON/USDC --duration 60s [--out path.ndjson]
  sentinel replay    --input fixtures/synthetic/mon-usdc-sparse-nominal.ndjson
  sentinel scenario  --name drop-middle-recover [--seed 42]
  sentinel suite     [--seed 42] [--out reports/latest]
  sentinel report    --run reports/latest --format html|json
  sentinel benchmark [--updates 50000] [--warmup 5000] [--seed 42] [--out path.json]
  sentinel fixtures  [--out fixtures/synthetic]
`);
}

async function main(): Promise<void> {
  const { cmd, flags } = parseArgs(process.argv.slice(2));
  let exitCode = 0;
  switch (cmd) {
    case 'markets':
      exitCode = await cmdMarkets(flags);
      break;
    case 'capture':
      exitCode = await cmdCapture(flags);
      break;
    case 'replay':
      exitCode = cmdReplay(flags);
      break;
    case 'scenario':
      exitCode = cmdScenario(flags);
      break;
    case 'suite':
      exitCode = cmdSuite(flags);
      break;
    case 'report':
      exitCode = cmdReport(flags);
      break;
    case 'benchmark':
      exitCode = cmdBenchmark(flags);
      break;
    case 'fixtures':
      exitCode = cmdFixtures(flags);
      break;
    case 'help':
    case '--help':
    case '-h':
      printHelp();
      exitCode = 0;
      break;
    default:
      console.error(`Unknown command: ${cmd}`);
      printHelp();
      exitCode = 1;
  }
  process.exitCode = exitCode;
}

main().catch((err) => {
  console.error('[sentinel fatal]', err);
  process.exitCode = 1;
});
