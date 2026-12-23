import { BookSnapshotState } from '../book/index.js';
import { DiagnosticEvent, StateTransition } from '../session/index.js';
import { LevelDiff } from './comparator.js';

export type ScenarioStatus = 'pass' | 'fail' | 'inconclusive' | 'skipped';

export interface LatencyDistributionNs {
  readonly count: number;
  readonly p50: string;
  readonly p95: string;
  readonly p99: string;
  readonly min: string;
  readonly max: string;
}

export interface ScenarioResult {
  readonly id: string;
  readonly name: string;
  readonly category: 'core' | 'recovery' | 'safety' | 'precision' | 'stretch';
  readonly required: boolean;
  readonly seed: number;
  readonly status: ScenarioStatus;
  readonly summary: string;
  readonly source: 'synthetic-mock' | 'recorded-live' | 'local-ws';
  readonly firstOffendingEvent?: string;
  readonly repairStrategy: string;
  readonly matchedComparisons: number;
  readonly unmatchedComparisons: number;
  readonly mismatchedComparisons: number;
  readonly detectionToRecoveryMs: number | null;
  readonly expectedBookHash: string | null;
  readonly actualBookHash: string | null;
  readonly expectedTopN: BookSnapshotState | null;
  readonly actualTopN: BookSnapshotState | null;
  readonly faultyTopN?: BookSnapshotState | null;
  readonly diffs: readonly LevelDiff[];
  readonly transitions: readonly StateTransition[];
  readonly diagnostics: readonly DiagnosticEvent[];
  readonly assertions: readonly {
    readonly label: string;
    readonly passed: boolean;
    readonly detail?: string;
  }[];
  readonly metrics: {
    readonly framesProcessed: number;
    readonly decodeLatencyNs: LatencyDistributionNs | null;
    readonly applyLatencyNs: LatencyDistributionNs | null;
  };
}

export interface SuiteReport {
  readonly schemaVersion: number;
  readonly tool: 'kuru-sentinel';
  readonly toolVersion: string;
  readonly source: 'synthetic-mock' | 'recorded-live' | 'local-ws';
  readonly generatedAtIso: string;
  readonly nodeVersion: string;
  readonly platform: string;
  readonly seed: number;
  readonly summary: {
    readonly total: number;
    readonly passed: number;
    readonly failed: number;
    readonly inconclusive: number;
    readonly skipped: number;
    readonly requiredFailed: number;
    readonly overallStatus: 'pass' | 'fail';
  };
  readonly scenarios: readonly ScenarioResult[];
  readonly deterministicFingerprint: string;
}

export function computePercentiles(samples: readonly bigint[]): LatencyDistributionNs | null {
  if (samples.length === 0) return null;
  const sorted = [...samples].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const at = (p: number): string => {
    const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
    return sorted[idx]!.toString(10);
  };
  return {
    count: sorted.length,
    p50: at(50),
    p95: at(95),
    p99: at(99),
    min: sorted[0]!.toString(10),
    max: sorted[sorted.length - 1]!.toString(10)
  };
}
