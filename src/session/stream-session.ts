import { L2Book, TentativeBranchBook } from '../book/index.js';
import {
  ClientControlMessage,
  DecodedBranchDropped,
  DecodedL2Delta,
  DecodedL2Snapshot,
  ProtocolDecodeError,
  ServerControlMessage,
  StreamCursor,
  StreamScope,
  WireDecoderAdapter,
  createDefaultDecoderAdapter,
  streamScopeKey
} from '../protocol/index.js';

export type SessionState =
  | 'disconnected'
  | 'bootstrapping'
  | 'valid'
  | 'stale'
  | 'replaying'
  | 'resyncing'
  | 'invalid';

export type DiagnosticEventKind =
  | 'STATE_TRANSITION'
  | 'SUB_REQUESTED'
  | 'ACK_RECEIVED'
  | 'SNAPSHOT_INSTALLED'
  | 'DELTA_APPLIED'
  | 'IGNORED_DUPLICATE'
  | 'CONFLICTING_DUPLICATE'
  | 'GAP_DETECTED'
  | 'OUT_OF_ORDER'
  | 'INVALID_BRIDGE'
  | 'EPOCH_MISMATCH'
  | 'STALE_CONNECTION_FRAME'
  | 'WRONG_SUB_ID'
  | 'WRONG_SCOPE'
  | 'DECODE_ERROR'
  | 'BOOK_VALIDATION_ERROR'
  | 'SERVER_RESYNC'
  | 'SERVER_RESUB'
  | 'SERVER_ERR'
  | 'BACKLOG_OVERFLOW'
  | 'INSUFFICIENT_DEPTH'
  | 'CROSSED_BOOK_DIAGNOSTIC'
  | 'BRANCH_DROPPED'
  | 'BRANCH_ERROR'
  | 'RECONNECT_SCHEDULED';

export interface DiagnosticEvent {
  readonly ordinal: number;
  readonly kind: DiagnosticEventKind;
  readonly monoNs: string;
  readonly state: SessionState;
  readonly connectionGen: number;
  readonly subId: number | null;
  readonly feedEpoch: string | null;
  readonly marketSeq: string | null;
  readonly prevMarketSeq: string | null;
  readonly detail: string;
}

export interface StateTransition {
  readonly ordinal: number;
  readonly from: SessionState;
  readonly to: SessionState;
  readonly reason: string;
  readonly monoNs: string;
  readonly feedEpoch: string | null;
  readonly marketSeq: string | null;
}

export type SessionAction =
  | { readonly type: 'none' }
  | { readonly type: 'subscribe'; readonly message: ClientControlMessage; readonly mode: 'fresh' | 'replay' }
  | { readonly type: 'reconnect'; readonly delayMs: number; readonly attempt: number; readonly useCursor: boolean };

export interface SessionResult {
  readonly accepted: boolean;
  readonly outcome:
    | 'applied_snapshot'
    | 'applied_delta'
    | 'applied_branch_dropped'
    | 'ignored_duplicate'
    | 'ignored_stale_connection'
    | 'ignored_wrong_sub_id'
    | 'ignored_wrong_scope'
    | 'control_handled'
    | 'rejected_recovering';
  readonly action: SessionAction;
  readonly reason?: string;
}

/**
 * Deliberate fault-injection switches used ONLY by negative mutation tests
 * to prove that the conformance suite catches classic L2 client bugs.
 */
export interface ClientBehaviorProfile {
  readonly assumePlusOneSeq?: boolean;
  readonly addRelativeQuantities?: boolean;
  readonly advanceCursorBeforeApply?: boolean;
  readonly reuseStaleEpochCursor?: boolean;
}

export interface StreamSessionOptions {
  readonly scope: StreamScope;
  readonly decoder?: WireDecoderAdapter;
  readonly maxAppliedHistory?: number;
  readonly baseBackoffMs?: number;
  readonly maxBackoffMs?: number;
  readonly maxRetries?: number;
  readonly seed?: number;
  readonly behaviorProfile?: ClientBehaviorProfile;
}

function createMulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class StreamSession {
  readonly scope: StreamScope;
  readonly scopeKey: string;
  private readonly decoder: WireDecoderAdapter;
  private readonly book = new L2Book();
  private readonly tentativeBook: TentativeBranchBook | null;
  private readonly maxAppliedHistory: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly maxRetries: number;
  private readonly rng: () => number;
  private readonly behavior: ClientBehaviorProfile;

  private _state: SessionState = 'disconnected';
  private _connectionGen = 0;
  private _nextSubId = 1;
  private _activeSubId: number | null = null;
  private _durableCursor: StreamCursor | null = null;
  private _awaitingBridgeFrom: bigint | null = null;
  private _justBootstrapped = false;
  private _reconnectAttempt = 0;
  private _ordinal = 0;
  private _lastDecodeNs = 0n;
  private _lastApplyNs = 0n;

  // Bounded history of seq -> frameHash for duplicate/conflict detection
  private readonly appliedHashes = new Map<bigint, string>();
  private readonly appliedOrder: bigint[] = [];

  readonly transitions: StateTransition[] = [];
  readonly diagnostics: DiagnosticEvent[] = [];

  constructor(options: StreamSessionOptions) {
    this.scope = {
      ...options.scope,
      market: options.scope.market.toLowerCase()
    };
    this.scopeKey = streamScopeKey(this.scope);
    this.decoder = options.decoder ?? createDefaultDecoderAdapter();
    this.maxAppliedHistory = options.maxAppliedHistory ?? 2048;
    this.baseBackoffMs = options.baseBackoffMs ?? 200;
    this.maxBackoffMs = options.maxBackoffMs ?? 5000;
    this.maxRetries = options.maxRetries ?? 8;
    this.rng = createMulberry32(options.seed ?? 1);
    this.behavior = options.behaviorProfile ?? {};
    this.tentativeBook =
      this.scope.view === 'p' || this.scope.view === 'v' ? new TentativeBranchBook() : null;
  }

  get state(): SessionState {
    return this._state;
  }

  get connectionGen(): number {
    return this._connectionGen;
  }

  get activeSubId(): number | null {
    return this._activeSubId;
  }

  get durableCursor(): StreamCursor | null {
    return this._durableCursor;
  }

  get currentBook(): L2Book {
    return this.tentativeBook ? this.tentativeBook.viewBook : this.book;
  }

  get finalizedBaseBook(): L2Book {
    return this.book;
  }

  get lastDecodeNs(): bigint {
    return this._lastDecodeNs;
  }

  get lastApplyNs(): bigint {
    return this._lastApplyNs;
  }

  get isHealthy(): boolean {
    return this._state === 'valid';
  }

  /**
   * Restores state and cursor atomically from a verified checkpoint.
   * Never installs a cursor without matching book state.
   */
  restoreFromCheckpoint(book: L2Book, cursor: StreamCursor): void {
    this.book.restore(book.serialize());
    this._durableCursor = { ...cursor };
    this._awaitingBridgeFrom = null;
    this._justBootstrapped = false;
    this.appliedHashes.clear();
    this.appliedOrder.length = 0;
    this.transitionTo('stale', 'Restored from verified checkpoint; awaiting replay catch-up');
  }

  /**
   * Starts a new connection generation and emits a `sub` request.
   * Omits cursor when fresh bootstrap is requested OR when marketSeq === 0n.
   */
  beginConnection(forceFresh = false): ClientControlMessage {
    this._connectionGen += 1;
    const subId = this._nextSubId++;
    this._activeSubId = subId;

    const canReplay =
      !forceFresh &&
      this._durableCursor !== null &&
      this._durableCursor.marketSeq > 0n;

    let msg: ClientControlMessage;
    if (canReplay && this._durableCursor !== null) {
      this._awaitingBridgeFrom = this._durableCursor.marketSeq;
      msg = {
        op: 'sub',
        id: subId,
        t: this.scope.topic,
        m: this.scope.market,
        feedEpoch: this._durableCursor.feedEpoch,
        seq: this._durableCursor.marketSeq
      };
      this.transitionTo('replaying', `Subscribing with replay cursor seq=${msg.seq} epoch=${msg.feedEpoch}`);
    } else {
      this._awaitingBridgeFrom = null;
      msg = {
        op: 'sub',
        id: subId,
        t: this.scope.topic,
        m: this.scope.market
      };
      this.transitionTo('bootstrapping', 'Subscribing fresh without cursor');
    }

    this.logEvent(
      'SUB_REQUESTED',
      `op=sub id=${subId} topic=${this.scope.topic} market=${this.scope.market} mode=${canReplay ? 'replay' : 'fresh'}`,
      subId,
      canReplay && this._durableCursor ? this._durableCursor.feedEpoch : null,
      canReplay && this._durableCursor ? this._durableCursor.marketSeq : null,
      null
    );
    return msg;
  }

  handleDisconnect(reason = 'transport closed'): SessionAction {
    this._activeSubId = null;
    this._reconnectAttempt += 1;
    const attempt = this._reconnectAttempt;
    const exp = Math.min(this.maxBackoffMs, this.baseBackoffMs * Math.pow(2, attempt - 1));
    const jitter = 0.5 + this.rng() * 0.5;
    const delayMs = Math.round(exp * jitter);
    const useCursor = this._durableCursor !== null && this._durableCursor.marketSeq > 0n;
    this.transitionTo('disconnected', reason);
    this.logEvent(
      'RECONNECT_SCHEDULED',
      `attempt=${attempt}/${this.maxRetries} delayMs=${delayMs} useCursor=${useCursor}`,
      null,
      this._durableCursor?.feedEpoch ?? null,
      this._durableCursor?.marketSeq ?? null,
      null
    );
    if (attempt > this.maxRetries) {
      return { type: 'none' };
    }
    return { type: 'reconnect', delayMs, attempt, useCursor };
  }

  handleBacklogOverflow(detail: string): SessionAction {
    this.logEvent(
      'BACKLOG_OVERFLOW',
      detail,
      this._activeSubId,
      this._durableCursor?.feedEpoch ?? null,
      this._durableCursor?.marketSeq ?? null,
      null
    );
    this.transitionTo('stale', `Bounded queue overflow: ${detail}`);
    return this.requestReplayOrResync('backlog overflow');
  }

  handleControlMessage(msg: ServerControlMessage, connectionGen = this._connectionGen): SessionResult {
    if (connectionGen !== this._connectionGen) {
      this.logEvent(
        'STALE_CONNECTION_FRAME',
        `Ignored control op=${msg.op} from stale connectionGen=${connectionGen} (current=${this._connectionGen})`,
        msg.id ?? null,
        msg.feedEpoch,
        null,
        null
      );
      return { accepted: false, outcome: 'ignored_stale_connection', action: { type: 'none' } };
    }

    // Check epoch mismatch on control messages when we already have an established epoch
    if (
      this._durableCursor !== null &&
      msg.feedEpoch !== this._durableCursor.feedEpoch &&
      !this.behavior.reuseStaleEpochCursor
    ) {
      // Only trigger if message pertains to our subscription or is global
      const relevant =
        msg.op === 'ack'
          ? msg.id === this._activeSubId
          : msg.op === 'resync' || msg.op === 'resub'
            ? msg.m.toLowerCase() === this.scope.market && msg.t === this.scope.topic
            : msg.id === undefined || msg.id === this._activeSubId;
      if (relevant) {
        this.logEvent(
          'EPOCH_MISMATCH',
          `Control op=${msg.op} feedEpoch=${msg.feedEpoch} != durable=${this._durableCursor.feedEpoch}`,
          msg.id ?? null,
          msg.feedEpoch,
          null,
          null
        );
        return this.resetAndResync(`Epoch mismatch on ${msg.op}: ${msg.feedEpoch}`);
      }
    }

    switch (msg.op) {
      case 'ack': {
        if (msg.id !== this._activeSubId) {
          this.logEvent(
            'WRONG_SUB_ID',
            `ACK id=${msg.id} != active=${this._activeSubId}`,
            msg.id,
            msg.feedEpoch,
            msg.seq ?? null,
            null
          );
          return { accepted: false, outcome: 'ignored_wrong_sub_id', action: { type: 'none' } };
        }
        this._reconnectAttempt = 0;
        this.logEvent(
          'ACK_RECEIVED',
          `Subscribed id=${msg.id} epoch=${msg.feedEpoch} (waiting for bootstrap/bridge before marking valid)`,
          msg.id,
          msg.feedEpoch,
          msg.seq ?? null,
          null
        );
        // NOTE: Never mark state `valid` merely from ACK!
        return { accepted: true, outcome: 'control_handled', action: { type: 'none' } };
      }

      case 'pong':
        return { accepted: true, outcome: 'control_handled', action: { type: 'none' } };

      case 'err': {
        if (msg.id !== undefined && msg.id !== this._activeSubId) {
          return { accepted: false, outcome: 'ignored_wrong_sub_id', action: { type: 'none' } };
        }
        this.logEvent(
          'SERVER_ERR',
          `code=${msg.code} message=${msg.message}`,
          msg.id ?? null,
          msg.feedEpoch,
          null,
          null
        );
        // If server reports replay retention/cursor error, fall back to fresh bootstrap
        if (
          msg.code === 'RETENTION_EXCEEDED' ||
          msg.code === 'INVALID_CURSOR' ||
          msg.code === 'EPOCH_MISMATCH'
        ) {
          return this.resetAndResync(`Server error ${msg.code}: ${msg.message}`);
        }
        this.transitionTo('invalid', `Server error ${msg.code}: ${msg.message}`);
        return { accepted: false, outcome: 'rejected_recovering', action: { type: 'none' } };
      }

      case 'resync': {
        if (msg.m.toLowerCase() !== this.scope.market || msg.t !== this.scope.topic) {
          this.logEvent(
            'WRONG_SCOPE',
            `Ignored resync for ${msg.t} ${msg.m} (owned: ${this.scope.topic} ${this.scope.market})`,
            msg.id ?? null,
            msg.feedEpoch,
            null,
            null
          );
          return { accepted: false, outcome: 'ignored_wrong_scope', action: { type: 'none' } };
        }
        this.logEvent(
          'SERVER_RESYNC',
          `Server requested resync: ${msg.reason}`,
          msg.id ?? null,
          msg.feedEpoch,
          null,
          null
        );
        return this.resetAndResync(`Server resync: ${msg.reason}`);
      }

      case 'resub': {
        if (msg.m.toLowerCase() !== this.scope.market || msg.t !== this.scope.topic) {
          this.logEvent(
            'WRONG_SCOPE',
            `Ignored resub for ${msg.t} ${msg.m} (owned: ${this.scope.topic} ${this.scope.market})`,
            msg.id ?? null,
            msg.feedEpoch,
            null,
            null
          );
          return { accepted: false, outcome: 'ignored_wrong_scope', action: { type: 'none' } };
        }
        this.logEvent(
          'SERVER_RESUB',
          `Server requested resub: ${msg.reason}`,
          msg.id ?? null,
          msg.feedEpoch,
          this._durableCursor?.marketSeq ?? null,
          null
        );
        this.transitionTo('stale', `Server resub: ${msg.reason}`);
        const subMsg = this.beginConnection(false);
        return {
          accepted: true,
          outcome: 'control_handled',
          action: {
            type: 'subscribe',
            message: subMsg,
            mode: subMsg.op === 'sub' && subMsg.seq !== undefined ? 'replay' : 'fresh'
          }
        };
      }
    }
  }

  handleBinaryFrame(raw: Uint8Array, connectionGen = this._connectionGen): SessionResult {
    if (connectionGen !== this._connectionGen) {
      this.logEvent(
        'STALE_CONNECTION_FRAME',
        `Quarantined ${raw.byteLength}-byte frame from stale connectionGen=${connectionGen}`,
        null,
        null,
        null,
        null
      );
      return {
        accepted: false,
        outcome: 'ignored_stale_connection',
        action: { type: 'none' },
        reason: 'Stale connection generation'
      };
    }

    const t0 = process.hrtime.bigint();
    let envelope;
    try {
      envelope = this.decoder.decodeEnvelope(raw);
    } catch (err) {
      this._lastDecodeNs = process.hrtime.bigint() - t0;
      const reason =
        err instanceof ProtocolDecodeError
          ? `${err.code}: ${err.message}`
          : err instanceof Error
            ? err.message
            : String(err);
      this.logEvent('DECODE_ERROR', reason, this._activeSubId, null, null, null);
      // Do NOT partially mutate book or advance cursor
      this.transitionTo('invalid', `Decode error: ${reason}`);
      return {
        accepted: false,
        outcome: 'rejected_recovering',
        action: this.requestReplayOrResync(`decode error: ${reason}`),
        reason
      };
    }
    this._lastDecodeNs = process.hrtime.bigint() - t0;

    if (this._activeSubId === null || envelope.subId !== this._activeSubId) {
      this.logEvent(
        'WRONG_SUB_ID',
        `Frame subId=${envelope.subId} != active=${this._activeSubId}`,
        envelope.subId,
        envelope.payload.header.feedEpoch,
        null,
        null
      );
      return {
        accepted: false,
        outcome: 'ignored_wrong_sub_id',
        action: { type: 'none' },
        reason: `Unexpected subId ${envelope.subId}`
      };
    }

    const payload = envelope.payload;
    if (payload.header.view !== this.scope.view) {
      this.logEvent(
        'WRONG_SCOPE',
        `Frame view=${payload.header.view} != session view=${this.scope.view}`,
        envelope.subId,
        payload.header.feedEpoch,
        null,
        null
      );
      return {
        accepted: false,
        outcome: 'ignored_wrong_scope',
        action: { type: 'none' },
        reason: `View mismatch ${payload.header.view}`
      };
    }

    const tApply = process.hrtime.bigint();
    let result: SessionResult;
    if (payload.kind === 'l2Snapshot') {
      result = this.handleSnapshot(payload, envelope.subId);
    } else if (payload.kind === 'l2Delta') {
      result = this.handleDelta(payload, envelope.subId);
    } else if (payload.kind === 'branchDropped') {
      result = this.handleBranchDropped(payload, envelope.subId);
    } else {
      // l2BookSnapshot is reference data, not state mutation
      result = {
        accepted: true,
        outcome: 'control_handled',
        action: { type: 'none' }
      };
    }
    this._lastApplyNs = process.hrtime.bigint() - tApply;
    return result;
  }

  private handleSnapshot(snapshot: DecodedL2Snapshot, subId: number): SessionResult {
    // Check epoch change against prior durable cursor
    if (
      this._durableCursor !== null &&
      snapshot.header.feedEpoch !== this._durableCursor.feedEpoch
    ) {
      this.logEvent(
        'EPOCH_MISMATCH',
        `Snapshot installed with new feedEpoch=${snapshot.header.feedEpoch} (old=${this._durableCursor.feedEpoch})`,
        subId,
        snapshot.header.feedEpoch,
        snapshot.marketSeq,
        null
      );
    }

    const err = this.book.applySnapshot(snapshot);
    if (err) {
      this.logEvent(
        'BOOK_VALIDATION_ERROR',
        `Snapshot rejected: ${err.code}: ${err.message}`,
        subId,
        snapshot.header.feedEpoch,
        snapshot.marketSeq,
        null
      );
      this.transitionTo('invalid', `Snapshot validation error: ${err.code}`);
      return {
        accepted: false,
        outcome: 'rejected_recovering',
        action: this.resetAndResyncAction(`snapshot validation error: ${err.code}`),
        reason: err.message
      };
    }

    if (this.tentativeBook) {
      this.tentativeBook.installFinalizedSnapshot(snapshot);
    }

    // Cursor committed ONLY after successful atomic snapshot apply
    this._durableCursor = {
      feedEpoch: snapshot.header.feedEpoch,
      marketSeq: snapshot.marketSeq,
      globalSeq: snapshot.globalSeq
    };
    this._awaitingBridgeFrom = null;
    this._justBootstrapped = true;
    this.appliedHashes.clear();
    this.appliedOrder.length = 0;
    this.recordApplied(snapshot.marketSeq, snapshot.frameHash);

    if (!snapshot.isFullDepth) {
      this.logEvent(
        'INSUFFICIENT_DEPTH',
        `Bootstrap snapshot is bounded (not full depth): bids=${snapshot.bids.length} asks=${snapshot.asks.length}`,
        subId,
        snapshot.header.feedEpoch,
        snapshot.marketSeq,
        null
      );
    }

    if (this.book.isCrossed()) {
      this.logEvent(
        'CROSSED_BOOK_DIAGNOSTIC',
        `Snapshot produced crossed book (diagnostic only): bestBid=${this.book.getBestBid()?.price} bestAsk=${this.book.getBestAsk()?.price}`,
        subId,
        snapshot.header.feedEpoch,
        snapshot.marketSeq,
        null
      );
    }

    this.logEvent(
      'SNAPSHOT_INSTALLED',
      `Installed snapshot epoch=${snapshot.header.feedEpoch} seq=${snapshot.marketSeq} bids=${snapshot.bids.length} asks=${snapshot.asks.length} full=${snapshot.isFullDepth} ext=${snapshot.isExtended}`,
      subId,
      snapshot.header.feedEpoch,
      snapshot.marketSeq,
      null
    );
    this.transitionTo('valid', `Bootstrap snapshot applied at seq=${snapshot.marketSeq}`);
    return { accepted: true, outcome: 'applied_snapshot', action: { type: 'none' } };
  }

  private handleDelta(delta: DecodedL2Delta, subId: number): SessionResult {
    // Reject delta before baseline snapshot
    if (!this.book.initialized || this._durableCursor === null) {
      this.logEvent(
        'INVALID_BRIDGE',
        `Received delta seq=${delta.marketSeq} before bootstrap snapshot`,
        subId,
        delta.header.feedEpoch,
        delta.marketSeq,
        delta.prevMarketSeq
      );
      this.transitionTo('invalid', 'Delta arrived before bootstrap snapshot');
      return {
        accepted: false,
        outcome: 'rejected_recovering',
        action: this.resetAndResyncAction('delta before snapshot'),
        reason: 'Delta arrived before bootstrap snapshot'
      };
    }

    // Epoch check
    if (
      delta.header.feedEpoch !== this._durableCursor.feedEpoch &&
      !this.behavior.reuseStaleEpochCursor
    ) {
      this.logEvent(
        'EPOCH_MISMATCH',
        `Delta feedEpoch=${delta.header.feedEpoch} != durable=${this._durableCursor.feedEpoch}`,
        subId,
        delta.header.feedEpoch,
        delta.marketSeq,
        delta.prevMarketSeq
      );
      return this.resetAndResync(`Delta epoch mismatch: ${delta.header.feedEpoch}`);
    }

    // Duplicate or conflicting duplicate check for seq <= lastSeq
    const lastSeq = this._durableCursor.marketSeq;
    if (delta.marketSeq <= lastSeq) {
      const priorHash = this.appliedHashes.get(delta.marketSeq);
      if (priorHash !== undefined && priorHash === delta.frameHash) {
        this.logEvent(
          'IGNORED_DUPLICATE',
          `Ignored byte-identical duplicate seq=${delta.marketSeq}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        return { accepted: true, outcome: 'ignored_duplicate', action: { type: 'none' } };
      }
      if (priorHash !== undefined && priorHash !== delta.frameHash) {
        this.logEvent(
          'CONFLICTING_DUPLICATE',
          `Conflicting payload for already-applied seq=${delta.marketSeq}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        return this.resetAndResync(`Conflicting duplicate at seq=${delta.marketSeq}`);
      }
      this.logEvent(
        'OUT_OF_ORDER',
        `Out-of-order delta seq=${delta.marketSeq} <= lastSeq=${lastSeq}`,
        subId,
        delta.header.feedEpoch,
        delta.marketSeq,
        delta.prevMarketSeq
      );
      this.transitionTo('stale', `Out-of-order delta seq=${delta.marketSeq}`);
      return {
        accepted: false,
        outcome: 'rejected_recovering',
        action: this.requestReplayOrResync(`out-of-order delta seq=${delta.marketSeq}`),
        reason: `Out-of-order seq=${delta.marketSeq} <= ${lastSeq}`
      };
    }

    // Predecessor chaining check (with deliberate mutation support)
    if (this.behavior.assumePlusOneSeq) {
      if (delta.marketSeq !== lastSeq + 1n) {
        this.logEvent(
          'GAP_DETECTED',
          `[MUTATION: +1 check] seq=${delta.marketSeq} !== ${lastSeq + 1n}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('stale', `Gap under +1 assumption`);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.requestReplayOrResync('plus-one gap'),
          reason: `Expected ${lastSeq + 1n}, got ${delta.marketSeq}`
        };
      }
    } else if (this._awaitingBridgeFrom !== null) {
      // First bridge after requested replay cursor R: seq > R AND (prev === null || prev <= R)
      const R = this._awaitingBridgeFrom;
      const validBridge =
        delta.marketSeq > R &&
        (delta.prevMarketSeq === null || delta.prevMarketSeq <= R);
      if (!validBridge) {
        this.logEvent(
          'INVALID_BRIDGE',
          `Invalid replay bridge after R=${R}: seq=${delta.marketSeq}, prev=${delta.prevMarketSeq}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('stale', `Invalid replay bridge after cursor ${R}`);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.resetAndResyncAction(`invalid bridge after cursor ${R}`),
          reason: `Invalid bridge: seq=${delta.marketSeq}, prev=${delta.prevMarketSeq}, R=${R}`
        };
      }
    } else if (this._justBootstrapped) {
      // First delta joining initial snapshot at S
      const validJoin =
        delta.prevMarketSeq === null || delta.prevMarketSeq <= lastSeq;
      if (!validJoin) {
        this.logEvent(
          'GAP_DETECTED',
          `Missing frame(s) after bootstrap snapshot S=${lastSeq}: delta seq=${delta.marketSeq}, prev=${delta.prevMarketSeq}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('stale', `Gap after snapshot S=${lastSeq}`);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.requestReplayOrResync(`gap after snapshot S=${lastSeq}`),
          reason: `Expected prev <= ${lastSeq}, got ${delta.prevMarketSeq}`
        };
      }
    } else {
      // Normal live delta: strictly require prevMarketSeq === lastSeq
      if (delta.prevMarketSeq !== lastSeq) {
        this.logEvent(
          'GAP_DETECTED',
          `Broken predecessor link: expected prev=${lastSeq}, got prev=${delta.prevMarketSeq} at seq=${delta.marketSeq}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('stale', `Broken predecessor link at seq=${delta.marketSeq}`);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.requestReplayOrResync(`gap before seq=${delta.marketSeq}`),
          reason: `Broken predecessor link: expected prev=${lastSeq}, got ${delta.prevMarketSeq}`
        };
      }
    }

    // Deliberate mutation: advance cursor BEFORE applying frame
    if (this.behavior.advanceCursorBeforeApply) {
      this._durableCursor = {
        feedEpoch: delta.header.feedEpoch,
        marketSeq: delta.marketSeq,
        globalSeq: delta.globalSeq
      };
    }

    // Deliberate mutation: treat absolute quantities as relative additions
    const deltaToApply: DecodedL2Delta = this.behavior.addRelativeQuantities
      ? {
          ...delta,
          records: delta.records.map((rec) => {
            const existing = this.book.getLevel(rec.side, rec.price);
            const summed = (existing?.totalSize ?? 0n) + rec.totalSize;
            return {
              ...rec,
              totalSize: summed,
              activeSize: null,
              passiveSize: null,
              orderCount: null
            };
          })
        }
      : delta;

    // Apply atomically to tentative overlay (if enabled) or finalized book
    if (this.tentativeBook) {
      const tRes = this.tentativeBook.applyTentativeDelta(deltaToApply);
      if (!tRes.ok) {
        this.logEvent(
          'BRANCH_ERROR',
          tRes.reason,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('invalid', tRes.reason);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.resetAndResyncAction(tRes.reason),
          reason: tRes.reason
        };
      }
    } else {
      const err = this.book.applyDelta(deltaToApply);
      if (err) {
        this.logEvent(
          'BOOK_VALIDATION_ERROR',
          `Delta rejected atomically: ${err.code}: ${err.message}`,
          subId,
          delta.header.feedEpoch,
          delta.marketSeq,
          delta.prevMarketSeq
        );
        this.transitionTo('invalid', `Book validation error: ${err.code}`);
        return {
          accepted: false,
          outcome: 'rejected_recovering',
          action: this.requestReplayOrResync(`book validation error: ${err.code}`),
          reason: err.message
        };
      }
    }

    // Commit cursor strictly AFTER successful apply
    this._durableCursor = {
      feedEpoch: delta.header.feedEpoch,
      marketSeq: delta.marketSeq,
      globalSeq: delta.globalSeq
    };
    this._awaitingBridgeFrom = null;
    this._justBootstrapped = false;
    this.recordApplied(delta.marketSeq, delta.frameHash);

    if (this.currentBook.isCrossed()) {
      this.logEvent(
        'CROSSED_BOOK_DIAGNOSTIC',
        `Delta seq=${delta.marketSeq} produced crossed book (diagnostic only)`,
        subId,
        delta.header.feedEpoch,
        delta.marketSeq,
        delta.prevMarketSeq
      );
    }

    this.logEvent(
      'DELTA_APPLIED',
      `Applied delta seq=${delta.marketSeq} prev=${delta.prevMarketSeq ?? 'null'} records=${delta.records.length}`,
      subId,
      delta.header.feedEpoch,
      delta.marketSeq,
      delta.prevMarketSeq
    );

    if (this._state !== 'valid') {
      this.transitionTo('valid', `Caught up at seq=${delta.marketSeq}`);
    }
    return { accepted: true, outcome: 'applied_delta', action: { type: 'none' } };
  }

  private handleBranchDropped(event: DecodedBranchDropped, subId: number): SessionResult {
    if (!this.tentativeBook || !this._durableCursor) {
      return this.resetAndResync('Received branchDropped without tentative branch book');
    }
    if (event.header.feedEpoch !== this._durableCursor.feedEpoch) {
      return this.resetAndResync(`branchDropped epoch mismatch: ${event.header.feedEpoch}`);
    }
    const lastSeq = this._durableCursor.marketSeq;
    if (event.marketSeq <= lastSeq) {
      const priorHash = this.appliedHashes.get(event.marketSeq);
      if (priorHash === event.frameHash) {
        this.logEvent(
          'IGNORED_DUPLICATE',
          `Ignored duplicate branchDropped seq=${event.marketSeq}`,
          subId,
          event.header.feedEpoch,
          event.marketSeq,
          event.prevMarketSeq
        );
        return { accepted: true, outcome: 'ignored_duplicate', action: { type: 'none' } };
      }
      return this.resetAndResync(`Conflicting duplicate branchDropped seq=${event.marketSeq}`);
    }
    if (event.prevMarketSeq !== lastSeq) {
      this.logEvent(
        'GAP_DETECTED',
        `branchDropped broken link: expected prev=${lastSeq}, got ${event.prevMarketSeq}`,
        subId,
        event.header.feedEpoch,
        event.marketSeq,
        event.prevMarketSeq
      );
      this.transitionTo('stale', 'Gap before branchDropped');
      return {
        accepted: false,
        outcome: 'rejected_recovering',
        action: this.requestReplayOrResync('gap before branchDropped'),
        reason: `Broken predecessor link before branchDropped`
      };
    }

    const res = this.tentativeBook.applyBranchDropped(event);
    if (!res.ok) {
      this.logEvent(
        'BRANCH_ERROR',
        res.reason ?? 'branchDropped rollback failed',
        subId,
        event.header.feedEpoch,
        event.marketSeq,
        event.prevMarketSeq
      );
      return this.resetAndResync(res.reason ?? 'branchDropped rollback failed');
    }

    this._durableCursor = {
      feedEpoch: event.header.feedEpoch,
      marketSeq: event.marketSeq,
      globalSeq: event.globalSeq
    };
    this.recordApplied(event.marketSeq, event.frameHash);
    this.logEvent(
      'BRANCH_DROPPED',
      `Rolled back dropped=${event.droppedBlockHash} removed=[${res.removedBlocks.join(',')}] survivingHead=${event.survivingHeadBlockHash}`,
      subId,
      event.header.feedEpoch,
      event.marketSeq,
      event.prevMarketSeq
    );
    return { accepted: true, outcome: 'applied_branch_dropped', action: { type: 'none' } };
  }

  private resetAndResync(reason: string): SessionResult {
    const action = this.resetAndResyncAction(reason);
    return { accepted: false, outcome: 'rejected_recovering', action, reason };
  }

  private resetAndResyncAction(reason: string): SessionAction {
    this.book.reset();
    this._durableCursor = null;
    this._awaitingBridgeFrom = null;
    this._justBootstrapped = false;
    this.appliedHashes.clear();
    this.appliedOrder.length = 0;
    this.transitionTo('resyncing', reason);
    const subMsg = this.beginConnection(true);
    return { type: 'subscribe', message: subMsg, mode: 'fresh' };
  }

  private requestReplayOrResync(reason: string): SessionAction {
    if (this._durableCursor !== null && this._durableCursor.marketSeq > 0n) {
      const subMsg = this.beginConnection(false);
      return { type: 'subscribe', message: subMsg, mode: 'replay' };
    }
    return this.resetAndResyncAction(reason);
  }

  private recordApplied(seq: bigint, frameHash: string): void {
    if (!this.appliedHashes.has(seq)) {
      this.appliedOrder.push(seq);
    }
    this.appliedHashes.set(seq, frameHash);
    while (this.appliedOrder.length > this.maxAppliedHistory) {
      const evicted = this.appliedOrder.shift()!;
      this.appliedHashes.delete(evicted);
    }
  }

  private transitionTo(next: SessionState, reason: string): void {
    if (this._state === next) return;
    const prev = this._state;
    this._state = next;
    this.transitions.push({
      ordinal: ++this._ordinal,
      from: prev,
      to: next,
      reason,
      monoNs: process.hrtime.bigint().toString(10),
      feedEpoch: this._durableCursor?.feedEpoch.toString(10) ?? null,
      marketSeq: this._durableCursor?.marketSeq.toString(10) ?? null
    });
  }

  private logEvent(
    kind: DiagnosticEventKind,
    detail: string,
    subId: number | null,
    feedEpoch: bigint | null,
    marketSeq: bigint | null,
    prevMarketSeq: bigint | null
  ): void {
    this.diagnostics.push({
      ordinal: ++this._ordinal,
      kind,
      monoNs: process.hrtime.bigint().toString(10),
      state: this._state,
      connectionGen: this._connectionGen,
      subId,
      feedEpoch: feedEpoch?.toString(10) ?? null,
      marketSeq: marketSeq?.toString(10) ?? null,
      prevMarketSeq: prevMarketSeq?.toString(10) ?? null,
      detail
    });
  }
}
