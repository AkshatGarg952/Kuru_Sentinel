import {
  DecodedBranchDropped,
  DecodedL2Delta,
  DecodedL2Snapshot
} from '../protocol/index.js';
import { L2Book } from './l2-book.js';

interface SpeculativeNode {
  readonly blockHash: string;
  readonly parentBlockHash: string;
  readonly blockNumber: bigint;
  readonly marketSeq: bigint;
  readonly delta: DecodedL2Delta;
}

/**
 * Tentative-view (`@p` / `@v`) book overlay manager.
 *
 * Tracks a finalized base book plus a parent-hash linked DAG of speculative blocks.
 * On `branchDropped`, removes the dropped block AND all descendants whose ancestry
 * includes the dropped block, then deterministically re-materializes the surviving
 * lineage on top of the finalized base. Never reverses mutations by arrival order.
 */
export class TentativeBranchBook {
  private readonly finalizedBase = new L2Book();
  private readonly nodes = new Map<string, SpeculativeNode>();
  private headBlockHash: string | null = null;
  private materialized = new L2Book();
  private droppedHashes = new Set<string>();

  installFinalizedSnapshot(snapshot: DecodedL2Snapshot): void {
    const err = this.finalizedBase.applySnapshot(snapshot);
    if (err) {
      throw new Error(`Failed to install finalized snapshot: ${err.message}`);
    }
    this.nodes.clear();
    this.droppedHashes.clear();
    this.headBlockHash = snapshot.blockHash;
    this.materialized = this.finalizedBase.clone();
  }

  get baseBook(): L2Book {
    return this.finalizedBase;
  }

  get viewBook(): L2Book {
    return this.materialized;
  }

  get currentHeadBlockHash(): string | null {
    return this.headBlockHash;
  }

  get activeBranchBlockHashes(): string[] {
    return this.buildLineage(this.headBlockHash).map((n) => n.blockHash);
  }

  applyTentativeDelta(delta: DecodedL2Delta): { ok: true } | { ok: false; reason: string } {
    if (!this.finalizedBase.initialized) {
      return { ok: false, reason: 'Finalized base book not initialized' };
    }
    if (this.droppedHashes.has(delta.parentBlockHash)) {
      return { ok: false, reason: `Parent block ${delta.parentBlockHash} was dropped` };
    }
    const baseHash = this.finalizedBase.blockHash;
    const parentKnown =
      delta.parentBlockHash === baseHash || this.nodes.has(delta.parentBlockHash);
    if (!parentKnown) {
      return {
        ok: false,
        reason: `Unknown parent blockHash ${delta.parentBlockHash}; cannot attach speculative node`
      };
    }

    this.nodes.set(delta.blockHash, {
      blockHash: delta.blockHash,
      parentBlockHash: delta.parentBlockHash,
      blockNumber: delta.blockNumber,
      marketSeq: delta.marketSeq,
      delta
    });

    // Advance head to the new node (competing branches are tracked independently in `nodes`)
    this.headBlockHash = delta.blockHash;
    return this.rematerialize(this.headBlockHash);
  }

  /**
   * Handles a `branchDropped` lifecycle event:
   *  1. Removes the dropped block and all descendants referencing it as ancestor.
   *  2. Sets head to `survivingHeadBlockHash` (must equal finalized base or a surviving node).
   *  3. Re-materializes the exact surviving lineage from the finalized base.
   *  4. Leaves `finalizedBase` untouched.
   */
  applyBranchDropped(event: DecodedBranchDropped): {
    ok: boolean;
    removedBlocks: string[];
    reason?: string;
  } {
    const removed = new Set<string>();
    const queue: string[] = [event.droppedBlockHash];
    this.droppedHashes.add(event.droppedBlockHash);

    while (queue.length > 0) {
      const target = queue.shift()!;
      if (this.nodes.has(target)) {
        this.nodes.delete(target);
        removed.add(target);
      }
      for (const [hash, node] of this.nodes.entries()) {
        if (node.parentBlockHash === target) {
          this.droppedHashes.add(hash);
          queue.push(hash);
        }
      }
    }

    const baseHash = this.finalizedBase.blockHash;
    if (
      event.survivingHeadBlockHash !== baseHash &&
      !this.nodes.has(event.survivingHeadBlockHash)
    ) {
      return {
        ok: false,
        removedBlocks: Array.from(removed),
        reason: `Surviving head ${event.survivingHeadBlockHash} not found in finalized base or surviving lineage`
      };
    }

    this.headBlockHash = event.survivingHeadBlockHash;
    const remat = this.rematerialize(this.headBlockHash);
    if (!remat.ok) {
      return { ok: false, removedBlocks: Array.from(removed), reason: remat.reason };
    }
    return { ok: true, removedBlocks: Array.from(removed) };
  }

  private buildLineage(headHash: string | null): SpeculativeNode[] {
    const baseHash = this.finalizedBase.blockHash;
    const chain: SpeculativeNode[] = [];
    let cursor = headHash;
    const visited = new Set<string>();
    while (cursor !== null && cursor !== baseHash) {
      if (visited.has(cursor)) {
        throw new Error(`Cycle detected in speculative block lineage at ${cursor}`);
      }
      visited.add(cursor);
      const node = this.nodes.get(cursor);
      if (!node) {
        throw new Error(`Broken speculative lineage at missing block ${cursor}`);
      }
      chain.push(node);
      cursor = node.parentBlockHash;
    }
    chain.reverse();
    return chain;
  }

  private rematerialize(headHash: string | null): { ok: true } | { ok: false; reason: string } {
    try {
      const lineage = this.buildLineage(headHash);
      const rebuilt = this.finalizedBase.clone();
      for (const node of lineage) {
        const err = rebuilt.applyDelta(node.delta);
        if (err) {
          return {
            ok: false,
            reason: `Failed re-materializing block ${node.blockHash}: ${err.message}`
          };
        }
      }
      this.materialized = rebuilt;
      return { ok: true };
    } catch (e) {
      return { ok: false, reason: e instanceof Error ? e.message : String(e) };
    }
  }
}
