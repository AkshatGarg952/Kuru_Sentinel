import { createHash } from 'node:crypto';
import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, writeSync } from 'node:fs';
import { dirname } from 'node:path';
import {
  StreamScope,
  parseBigIntStrict,
  parseExactJson,
  stringifyBigIntAsString
} from '../protocol/index.js';
import { BookSnapshotState, L2Book } from './l2-book.js';

export const CHECKPOINT_VERSION = 1;

export interface DurableCheckpoint {
  readonly version: number;
  readonly scope: StreamScope;
  readonly cursor: {
    readonly feedEpoch: string;
    readonly marketSeq: string;
    readonly globalSeq: string;
  };
  readonly book: BookSnapshotState;
  readonly savedAtIso: string;
  readonly sha256: string;
}

function computeCheckpointDigest(
  version: number,
  scope: StreamScope,
  cursor: DurableCheckpoint['cursor'],
  book: BookSnapshotState
): string {
  const payload = stringifyBigIntAsString({ version, scope, cursor, book });
  return createHash('sha256').update(payload).digest('hex');
}

/**
 * Atomically writes book state and matching cursor in a single fsync'd temp-file
 * rename. Guarantees a cursor is never persisted ahead of its book state.
 */
export function saveCheckpointAtomic(
  filePath: string,
  scope: StreamScope,
  book: L2Book
): DurableCheckpoint {
  if (!book.initialized || book.feedEpoch === null || book.marketSeq === null || book.globalSeq === null) {
    throw new Error('Cannot save checkpoint for uninitialized book or missing cursor');
  }
  const bookState = book.serialize();
  const cursor = {
    feedEpoch: book.feedEpoch.toString(10),
    marketSeq: book.marketSeq.toString(10),
    globalSeq: book.globalSeq.toString(10)
  };
  if (
    bookState.feedEpoch !== cursor.feedEpoch ||
    bookState.marketSeq !== cursor.marketSeq ||
    bookState.globalSeq !== cursor.globalSeq
  ) {
    throw new Error('Checkpoint invariant violated: cursor does not match serialized book state');
  }
  const sha256 = computeCheckpointDigest(CHECKPOINT_VERSION, scope, cursor, bookState);
  const checkpoint: DurableCheckpoint = {
    version: CHECKPOINT_VERSION,
    scope,
    cursor,
    book: bookState,
    savedAtIso: new Date().toISOString(),
    sha256
  };

  mkdirSync(dirname(filePath), { recursive: true });
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.tmp`;
  const data = Buffer.from(stringifyBigIntAsString(checkpoint, 2), 'utf8');
  const fd = openSync(tmpPath, 'w');
  try {
    writeSync(fd, data, 0, data.length);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  renameSync(tmpPath, filePath);
  return checkpoint;
}

export type CheckpointLoadResult =
  | {
      readonly ok: true;
      readonly checkpoint: DurableCheckpoint;
      readonly book: L2Book;
      readonly feedEpoch: bigint;
      readonly marketSeq: bigint;
      readonly globalSeq: bigint;
    }
  | {
      readonly ok: false;
      readonly reason: string;
    };

export function loadCheckpointVerified(
  filePath: string,
  expectedScope?: StreamScope
): CheckpointLoadResult {
  let raw: string;
  try {
    raw = readFileSync(filePath, 'utf8');
  } catch (err) {
    return { ok: false, reason: `Checkpoint unreadable: ${(err as Error).message}` };
  }

  let parsed: DurableCheckpoint;
  try {
    parsed = parseExactJson(raw, new Set()) as DurableCheckpoint;
  } catch (err) {
    return { ok: false, reason: `Checkpoint JSON corrupt: ${(err as Error).message}` };
  }

  if (
    !parsed ||
    typeof parsed !== 'object' ||
    !parsed.scope ||
    typeof parsed.scope !== 'object' ||
    !parsed.cursor ||
    typeof parsed.cursor !== 'object' ||
    !parsed.book ||
    typeof parsed.book !== 'object'
  ) {
    return { ok: false, reason: 'Checkpoint missing required scope, cursor, or book section' };
  }

  if (parsed.version !== CHECKPOINT_VERSION) {
    return { ok: false, reason: `Unsupported checkpoint version ${parsed.version}` };
  }

  if (
    expectedScope &&
    (parsed.scope.network !== expectedScope.network ||
      parsed.scope.market.toLowerCase() !== expectedScope.market.toLowerCase() ||
      parsed.scope.view !== expectedScope.view ||
      parsed.scope.topic !== expectedScope.topic)
  ) {
    return { ok: false, reason: 'Checkpoint stream scope mismatch' };
  }

  const expectedDigest = computeCheckpointDigest(
    parsed.version,
    parsed.scope,
    parsed.cursor,
    parsed.book
  );
  if (expectedDigest !== parsed.sha256) {
    return { ok: false, reason: 'Checkpoint SHA-256 integrity mismatch' };
  }

  // Verify cursor === book state cursor (never allow cursor ahead of state)
  if (
    parsed.cursor.feedEpoch !== parsed.book.feedEpoch ||
    parsed.cursor.marketSeq !== parsed.book.marketSeq ||
    parsed.cursor.globalSeq !== parsed.book.globalSeq
  ) {
    return {
      ok: false,
      reason: 'Checkpoint cursor does not match stored book state cursor'
    };
  }

  const book = new L2Book();
  book.restore(parsed.book);
  if (book.computeHash() !== parsed.book.hash) {
    return { ok: false, reason: 'Checkpoint book canonical hash verification failed' };
  }

  return {
    ok: true,
    checkpoint: parsed,
    book,
    feedEpoch: parseBigIntStrict(parsed.cursor.feedEpoch, 'cursor.feedEpoch'),
    marketSeq: parseBigIntStrict(parsed.cursor.marketSeq, 'cursor.marketSeq'),
    globalSeq: parseBigIntStrict(parsed.cursor.globalSeq, 'cursor.globalSeq')
  };
}
