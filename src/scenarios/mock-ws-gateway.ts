import { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import {
  ClientControlMessage,
  ServerControlMessage,
  parseExactJson,
  stringifyExactControlJson
} from '../protocol/index.js';
import { IndependentOracleBook, makeExtendedLevel, makeStandardMonUsdcLevels } from './oracle.js';

export interface ScriptedReplayFrame {
  readonly feedEpoch: bigint;
  readonly marketSeq: bigint;
  readonly prevMarketSeq: bigint;
  readonly payload: Uint8Array;
}

/**
 * Local in-process mock Exchange Gateway WebSocket server (binds 127.0.0.1:0).
 * Speaks JSON control frames + binary KXMD envelopes. Used purely for local
 * integration tests and offline demos — never connects externally.
 */
export class MockWsGateway {
  readonly market: string;
  readonly oracle: IndependentOracleBook;
  private wss: WebSocketServer | null = null;
  private port = 0;
  private history: ScriptedReplayFrame[] = [];
  private retentionFloorSeq = 0n;
  private dropNextDeltaOnce = false;
  private clients = new Set<WebSocket>();

  constructor(market = '0x8121ee960066e4344a213f9ac7502395502aee7a', seedEpoch = 0n) {
    this.market = market.toLowerCase();
    this.oracle = new IndependentOracleBook({ feedEpoch: seedEpoch, initialMarketSeq: 100n });
    const { bids, asks } = makeStandardMonUsdcLevels(true);
    this.oracle.seedLevels(bids, asks);
  }

  get url(): string {
    return `ws://127.0.0.1:${this.port}/ws`;
  }

  setRetentionFloor(seq: bigint): void {
    this.retentionFloorSeq = seq;
  }

  scriptDropNextDelta(): void {
    this.dropNextDeltaOnce = true;
  }

  async start(): Promise<string> {
    this.wss = new WebSocketServer({ host: '127.0.0.1', port: 0 });
    await new Promise<void>((resolve, reject) => {
      this.wss!.once('listening', () => resolve());
      this.wss!.once('error', (err) => reject(err));
    });
    const addr = this.wss.address() as AddressInfo;
    this.port = addr.port;

    this.wss.on('connection', (ws) => {
      this.clients.add(ws);
      ws.on('close', () => this.clients.delete(ws));
      ws.on('message', (data, isBinary) => {
        if (isBinary) return;
        const msg = parseExactJson(data.toString('utf8')) as ClientControlMessage;
        this.handleClientMessage(ws, msg);
      });
    });

    return this.url;
  }

  async close(): Promise<void> {
    for (const ws of this.clients) {
      ws.close();
    }
    this.clients.clear();
    if (this.wss) {
      await new Promise<void>((resolve) => this.wss!.close(() => resolve()));
      this.wss = null;
    }
  }

  private sendControl(ws: WebSocket, msg: ServerControlMessage): void {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(stringifyExactControlJson(msg));
    }
  }

  private handleClientMessage(ws: WebSocket, msg: ClientControlMessage): void {
    if (msg.op === 'ping') {
      this.sendControl(ws, {
        op: 'pong',
        id: msg.id,
        feedEpoch: this.oracle.feedEpoch,
        ...(msg.ts !== undefined ? { ts: msg.ts } : {})
      });
      return;
    }
    if (msg.op === 'unsub') {
      this.sendControl(ws, { op: 'ack', id: msg.id, feedEpoch: this.oracle.feedEpoch });
      return;
    }
    if (msg.op === 'sub') {
      // Check epoch mismatch if client supplied one
      if (msg.feedEpoch !== undefined && msg.feedEpoch !== this.oracle.feedEpoch) {
        this.sendControl(ws, {
          op: 'err',
          id: msg.id,
          code: 'EPOCH_MISMATCH',
          message: `Client epoch ${msg.feedEpoch} != server epoch ${this.oracle.feedEpoch}`,
          feedEpoch: this.oracle.feedEpoch
        });
        return;
      }
      // Check cursor 0 rule
      if (msg.seq !== undefined && msg.seq === 0n) {
        this.sendControl(ws, {
          op: 'err',
          id: msg.id,
          code: 'INVALID_CURSOR',
          message: 'seq=0 must not be sent as a replay cursor',
          feedEpoch: this.oracle.feedEpoch
        });
        return;
      }
      // Replay mode
      if (msg.seq !== undefined) {
        if (msg.seq < this.retentionFloorSeq) {
          this.sendControl(ws, {
            op: 'err',
            id: msg.id,
            code: 'RETENTION_EXCEEDED',
            message: `Cursor ${msg.seq} older than retention floor ${this.retentionFloorSeq}`,
            feedEpoch: this.oracle.feedEpoch
          });
          return;
        }
        this.sendControl(ws, {
          op: 'ack',
          id: msg.id,
          feedEpoch: this.oracle.feedEpoch,
          topic: msg.t,
          market: msg.m,
          seq: msg.seq
        });
        const toReplay = this.history.filter(
          (f) => f.feedEpoch === this.oracle.feedEpoch && f.marketSeq > msg.seq!
        );
        for (const f of toReplay) {
          const envelope = new Uint8Array(4 + f.payload.byteLength);
          new DataView(envelope.buffer).setUint32(0, msg.id, false);
          envelope.set(f.payload, 4);
          ws.send(envelope);
        }
        return;
      }

      // Fresh bootstrap snapshot
      this.sendControl(ws, {
        op: 'ack',
        id: msg.id,
        feedEpoch: this.oracle.feedEpoch,
        topic: msg.t,
        market: msg.m
      });
      const snap = this.oracle.encodeSnapshot(msg.id, true);
      ws.send(snap.envelope);
    }
  }

  broadcastDelta(
    subId: number,
    records: Parameters<IndependentOracleBook['applyAndEncodeDelta']>[1],
    seqStep = 1n
  ): { marketSeq: bigint; prevMarketSeq: bigint; dropped: boolean } {
    const encoded = this.oracle.applyAndEncodeDelta(subId, records, seqStep);
    this.history.push({
      feedEpoch: this.oracle.feedEpoch,
      marketSeq: encoded.marketSeq,
      prevMarketSeq: encoded.prevMarketSeq,
      payload: encoded.payload
    });
    if (this.dropNextDeltaOnce) {
      this.dropNextDeltaOnce = false;
      return { marketSeq: encoded.marketSeq, prevMarketSeq: encoded.prevMarketSeq, dropped: true };
    }
    for (const ws of this.clients) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(encoded.envelope);
      }
    }
    return { marketSeq: encoded.marketSeq, prevMarketSeq: encoded.prevMarketSeq, dropped: false };
  }

  broadcastSyntheticTick(subId: number, seqStep = 3n): { marketSeq: bigint; prevMarketSeq: bigint; dropped: boolean } {
    const bidPx = 4_250_000n;
    const active = BigInt(120 + Number(this.oracle.marketSeq % 30n)) * 1_000_000_000n;
    const passive = 40_000_000_000n;
    return this.broadcastDelta(
      subId,
      [{ side: 'bid', ...makeExtendedLevel(bidPx, active, passive, 3) }],
      seqStep
    );
  }
}
