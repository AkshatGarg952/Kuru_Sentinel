/**
 * Bounded queue that NEVER silently discards frames.
 * Tracks high-water mark and explicitly reports overflow so the session can
 * mark itself unhealthy and trigger recovery.
 */
export class BoundedFrameQueue<T> {
  private readonly items: T[] = [];
  private head = 0;
  private _highWaterMark = 0;
  private _overflowCount = 0;
  readonly capacity: number;

  constructor(capacity: number) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new RangeError(`Queue capacity must be a positive integer, got ${capacity}`);
    }
    this.capacity = capacity;
  }

  get size(): number {
    return this.items.length - this.head;
  }

  get highWaterMark(): number {
    return this._highWaterMark;
  }

  get overflowCount(): number {
    return this._overflowCount;
  }

  enqueue(item: T): { ok: true } | { ok: false; reason: 'BACKLOG_OVERFLOW' } {
    if (this.size >= this.capacity) {
      this._overflowCount += 1;
      return { ok: false, reason: 'BACKLOG_OVERFLOW' };
    }
    this.items.push(item);
    const current = this.size;
    if (current > this._highWaterMark) {
      this._highWaterMark = current;
    }
    return { ok: true };
  }

  dequeue(): T | undefined {
    if (this.size === 0) return undefined;
    const item = this.items[this.head];
    this.head += 1;
    // Periodically compact array without changing logical FIFO order
    if (this.head > 64 && this.head * 2 >= this.items.length) {
      this.items.splice(0, this.head);
      this.head = 0;
    }
    return item;
  }

  clear(): void {
    this.items.length = 0;
    this.head = 0;
  }
}
