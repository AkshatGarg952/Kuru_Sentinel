import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { describe, expect, it } from 'vitest';
import { TranscriptWriter, loadTranscript } from '../../src/capture/index.js';
import {
  SYNTHETIC_DECODER_ID,
  ServerControlMessage,
  parseExactJson,
  stringifyExactControlJson
} from '../../src/protocol/index.js';
import {
  DEFAULT_MARKET,
  MockWsGateway,
  runFullSuite,
  runScenarioById
} from '../../src/scenarios/index.js';
import { StreamSession } from '../../src/session/index.js';

describe('full conformance suite and determinism', () => {
  it('passes all 19 scenarios including stretch branch-dropped test', () => {
    const report = runFullSuite(42);
    expect(report.summary.failed).toBe(0);
    expect(report.summary.requiredFailed).toBe(0);
    expect(report.summary.passed).toBe(report.summary.total);
    expect(report.summary.overallStatus).toBe('pass');
  });

  it('produces identical deterministic fingerprint across repeated runs with same seed', () => {
    const r1 = runFullSuite(42);
    const r2 = runFullSuite(42);
    expect(r1.deterministicFingerprint).toBe(r2.deterministicFingerprint);
  });
});

describe('mutation tests (deliberate client bugs must FAIL the suite)', () => {
  it('catches arithmetic +1 sequence assumption', () => {
    const res = runScenarioById('valid-sparse-updates', 42, { assumePlusOneSeq: true });
    expect(res.status).toBe('fail');
  });

  it('catches adding relative quantities instead of absolute replacement', () => {
    const res = runScenarioById('zero-qty-atomic-multi-record', 42, { addRelativeQuantities: true });
    expect(res.status).toBe('fail');
  });

  it('catches advancing cursor before validating/applying frame', () => {
    const res = runScenarioById('zero-qty-atomic-multi-record', 42, { advanceCursorBeforeApply: true });
    expect(res.status).toBe('fail');
  });

  it('catches reusing stale epoch cursor across epoch switch', () => {
    const res = runScenarioById('epoch-switch-including-zero', 42, { reuseStaleEpochCursor: true });
    expect(res.status).toBe('fail');
  });
});

describe('local MockWsGateway end-to-end WebSocket integration', () => {
  it('bootstraps, detects dropped middle frame over live local WS, replays from cursor, and matches oracle', async () => {
    const gw = new MockWsGateway(DEFAULT_MARKET, 0n);
    const url = await gw.start();
    const session = new StreamSession({
      scope: { network: 'local', market: DEFAULT_MARKET, view: 'f', topic: 'l2Delta@f' }
    });

    try {
      const ws = new WebSocket(url);
      const events: string[] = [];
      let waitResolve: (() => void) | null = null;
      const waitNext = () =>
        new Promise<void>((resolve) => {
          waitResolve = resolve;
        });

      await new Promise<void>((resolve) => ws.once('open', () => resolve()));

      ws.on('message', (data, isBinary) => {
        if (!isBinary) {
          const msg = parseExactJson(data.toString('utf8')) as ServerControlMessage;
          events.push(`ctrl:${msg.op}`);
          const res = session.handleControlMessage(msg);
          if (res.action.type === 'subscribe') {
            ws.send(stringifyExactControlJson(res.action.message));
          }
        } else {
          const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);
          const res = session.handleBinaryFrame(buf);
          events.push(`bin:${res.outcome}`);
          if (res.action.type === 'subscribe') {
            ws.send(stringifyExactControlJson(res.action.message));
          }
        }
        if (waitResolve) {
          const fn = waitResolve;
          waitResolve = null;
          fn();
        }
      });

      const sub1 = session.beginConnection();
      ws.send(stringifyExactControlJson(sub1));

      // Wait until bootstrap snapshot applied
      while (!session.isHealthy) {
        await waitNext();
      }
      expect(session.durableCursor?.marketSeq).toBe(100n);

      // Ping/pong check
      ws.send(stringifyExactControlJson({ op: 'ping', id: 99, ts: '1' }));
      while (!events.includes('ctrl:pong')) await waitNext();

      const currentSeq = () => session.durableCursor?.marketSeq;

      // Normal sparse tick
      gw.broadcastSyntheticTick(sub1.id, 3n);
      while (currentSeq() !== 103n) await waitNext();

      // Script local drop of middle delta, then broadcast next delta referencing dropped seq
      gw.scriptDropNextDelta();
      gw.broadcastSyntheticTick(sub1.id, 2n); // dropped (seq=105)
      gw.broadcastSyntheticTick(sub1.id, 4n); // sent (seq=109, prev=105 -> triggers replay from 103!)

      // Wait for automatic gap detection -> replay -> parity recovery
      while (currentSeq() !== 109n || !session.isHealthy) {
        await waitNext();
      }
      expect(session.currentBook.computeHash()).toBe(gw.oracle.computeCanonicalHash());

      ws.close();
    } finally {
      await gw.close();
    }
  });
});

describe('NDJSON transcript bounded capture and replay', () => {
  it('enforces maxBytes cap and replays deterministically', () => {
    const dir = mkdtempSync(join(tmpdir(), 'kuru-cap-'));
    try {
      const path = join(dir, 'cap.ndjson');
      const writer = new TranscriptWriter(
        path,
        {
          network: 'local',
          market: DEFAULT_MARKET,
          view: 'f',
          topic: 'l2Delta@f',
          decoderId: SYNTHETIC_DECODER_ID,
          synthetic: true,
          startedAtIso: '2026-12-21T00:00:00.000Z'
        },
        600 // fits header + first frame, rejects large second frame
      );
      const first = writer.appendText('{"op":"ack","id":1,"feedEpoch":0}', {
        direction: 'in',
        connectionGen: 1,
        subId: 1
      });
      const second = writer.appendText('x'.repeat(500), {
        direction: 'in',
        connectionGen: 1,
        subId: 1
      });
      expect(first).toBe(true);
      expect(second).toBe(false);
      expect(writer.isTruncated).toBe(true);

      const loaded = loadTranscript(path);
      expect(loaded.header.synthetic).toBe(true);
      expect(loaded.frames.length).toBe(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
