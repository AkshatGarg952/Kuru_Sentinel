import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import {
  NetworkName,
  ViewCode,
  parseExactJson,
  stringifyBigIntAsString
} from '../protocol/index.js';

export const TRANSCRIPT_VERSION = 1;

export interface TranscriptHeader {
  readonly recordType: 'header';
  readonly captureVersion: number;
  readonly network: NetworkName;
  readonly market: string;
  readonly view: ViewCode;
  readonly topic: string;
  readonly decoderId: string;
  readonly synthetic: boolean;
  readonly startedAtIso: string;
  readonly note?: string;
}

export interface TranscriptFrameRecord {
  readonly recordType: 'frame';
  readonly ordinal: number;
  readonly monoNs: string;
  readonly wallIso: string;
  readonly direction: 'in' | 'out';
  readonly frameKind: 'binary' | 'text';
  readonly connectionGen: number;
  readonly subId: number | null;
  readonly payloadBase64?: string;
  readonly text?: string;
  readonly decodedSummary?: Record<string, unknown>;
}

export type TranscriptEntry = TranscriptHeader | TranscriptFrameRecord;

/**
 * Bounded NDJSON transcript writer.
 * Refuses to exceed `maxBytes` so captures cannot exhaust disk space.
 */
export class TranscriptWriter {
  readonly filePath: string;
  readonly maxBytes: number;
  private bytesWritten = 0;
  private ordinal = 0;
  private truncated = false;

  constructor(filePath: string, header: Omit<TranscriptHeader, 'recordType' | 'captureVersion'>, maxBytes = 64 * 1024 * 1024) {
    this.filePath = filePath;
    this.maxBytes = maxBytes;
    mkdirSync(dirname(filePath), { recursive: true });
    const fullHeader: TranscriptHeader = {
      recordType: 'header',
      captureVersion: TRANSCRIPT_VERSION,
      ...header
    };
    const line = `${stringifyBigIntAsString(fullHeader)}\n`;
    writeFileSync(this.filePath, line, 'utf8');
    this.bytesWritten = Buffer.byteLength(line, 'utf8');
  }

  get frameCount(): number {
    return this.ordinal;
  }

  get totalBytes(): number {
    return this.bytesWritten;
  }

  get isTruncated(): boolean {
    return this.truncated;
  }

  appendBinary(
    raw: Uint8Array,
    opts: {
      direction: 'in' | 'out';
      connectionGen: number;
      subId: number | null;
      decodedSummary?: Record<string, unknown>;
    }
  ): boolean {
    const rec: TranscriptFrameRecord = {
      recordType: 'frame',
      ordinal: ++this.ordinal,
      monoNs: process.hrtime.bigint().toString(10),
      wallIso: new Date().toISOString(),
      direction: opts.direction,
      frameKind: 'binary',
      connectionGen: opts.connectionGen,
      subId: opts.subId,
      payloadBase64: Buffer.from(raw).toString('base64'),
      ...(opts.decodedSummary ? { decodedSummary: opts.decodedSummary } : {})
    };
    return this.writeLine(rec);
  }

  appendText(
    text: string,
    opts: {
      direction: 'in' | 'out';
      connectionGen: number;
      subId: number | null;
    }
  ): boolean {
    const rec: TranscriptFrameRecord = {
      recordType: 'frame',
      ordinal: ++this.ordinal,
      monoNs: process.hrtime.bigint().toString(10),
      wallIso: new Date().toISOString(),
      direction: opts.direction,
      frameKind: 'text',
      connectionGen: opts.connectionGen,
      subId: opts.subId,
      text
    };
    return this.writeLine(rec);
  }

  private writeLine(rec: TranscriptFrameRecord): boolean {
    const line = `${stringifyBigIntAsString(rec)}\n`;
    const size = Buffer.byteLength(line, 'utf8');
    if (this.bytesWritten + size > this.maxBytes) {
      this.truncated = true;
      return false;
    }
    appendFileSync(this.filePath, line, 'utf8');
    this.bytesWritten += size;
    return true;
  }
}

export interface LoadedTranscript {
  readonly header: TranscriptHeader;
  readonly frames: readonly TranscriptFrameRecord[];
}

export function loadTranscript(filePath: string): LoadedTranscript {
  const raw = readFileSync(filePath, 'utf8');
  const lines = raw.split(/\r?\n/).filter((l) => l.trim().length > 0);
  if (lines.length === 0) {
    throw new Error(`Transcript is empty: ${filePath}`);
  }
  const first = parseExactJson(lines[0]!, new Set()) as TranscriptEntry;
  if (first.recordType !== 'header') {
    throw new Error(`Transcript missing header record at line 1: ${filePath}`);
  }
  const frames: TranscriptFrameRecord[] = [];
  for (let i = 1; i < lines.length; i++) {
    const entry = parseExactJson(lines[i]!, new Set()) as TranscriptEntry;
    if (entry.recordType === 'frame') {
      frames.push(entry);
    }
  }
  return { header: first, frames };
}
