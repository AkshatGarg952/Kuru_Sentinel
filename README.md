# Kuru Sentinel

**Read-only, client-side protocol conformance and recovery harness for Kuru's Exchange Gateway market-data API (`KXMD`).**

Sentinel records or replays Gateway market-data frames, reconstructs the local L2 order book using exact `bigint` arithmetic, deliberately breaks the client-side transport in controlled **local/offline** scenarios, verifies recovery against an independent sorted-array oracle, and produces a reproducible JSON + self-contained interactive HTML failure report.

> **Scope & Honesty Notice:** Sentinel is a black-box client-side conformance harness built strictly from Kuru's public documentation. It does **not** rebuild Kuru's Exchange Server, requires **no** private keys, wallets, funds, or orders, and **never** sends synthetic faults or load tests to Kuru's public infrastructure. All bundled fixtures and benchmark numbers are explicitly labeled `synthetic-mock` / `synthetic-local-benchmark`. Live connectivity validation against `wss://gateway.mainnet.kuru.io/ws` or `testnet` can be run in a network-enabled environment via `sentinel capture` (see [docs/protocol-assumptions.md](docs/protocol-assumptions.md)).

---

## Quick Start (Offline, Zero Credentials)

```bash
npm install
npm run verify
```

`npm run verify` runs:
1. Strict TypeScript typechecking (`tsc --noEmit`)
2. Build (`dist/`)
3. Full Vitest suite (unit, `fast-check` property-based, mutation tests, and live local `MockWsGateway` WebSocket integration)
4. All 19 deterministic conformance scenarios (`reports/latest/report.json`)
5. Self-contained interactive HTML report (`reports/latest/report.html`)

Open `reports/latest/report.html` directly in any browser — no server or CDN required.

---

## CLI Reference

```bash
# Run full deterministic conformance suite
node dist/cli/index.js suite --seed 42 --out reports/latest

# Render interactive HTML report
node dist/cli/index.js report --run reports/latest --format html

# Run a single scenario (e.g., demo drop-middle failure & recovery)
node dist/cli/index.js scenario --name drop-middle-recover --seed 42

# Regenerate offline synthetic NDJSON fixtures
node dist/cli/index.js fixtures --out fixtures/synthetic

# Replay a captured NDJSON transcript
node dist/cli/index.js replay --input fixtures/synthetic/mon-usdc-sparse-nominal.ndjson

# Run local decode+apply benchmark (client-side only)
node dist/cli/index.js benchmark --updates 50000 --warmup 5000 --out reports/latest/benchmark.json

# Optional read-only live capture (requires outbound network access)
node dist/cli/index.js capture --network testnet --market MON/USDC --duration 60s --out fixtures/recorded/mon-usdc.ndjson
```

---

## Architecture

```
src/
  protocol/      # Exact-bigint JSON parser/serializer, KXMD 16-byte header + binary codec, catalog client
  book/          # Exact-integer L2Book, TentativeBranchBook (@p/@v rollback), atomic SHA-256 checkpoints
  session/       # Single-writer StreamSession state machine, sparse prevSeq chaining, BoundedFrameQueue
  capture/       # Bounded NDJSON transcript writer & deterministic ordinal replay loader
  conformance/   # Cut-equivalence reference comparator, invariants, report schema, percentiles
  scenarios/     # IndependentOracleBook (sorted arrays), fault injector, local MockWsGateway, 19 scenarios
  cli/           # capture, replay, scenario, suite, report, benchmark, fixtures, HTML report renderer
tests/
  unit/          # Exact-bigint JSON, KXMD negative decode tests, atomic book & checkpoint tests
  property/      # fast-check fuzzing across sparse deltas, binary round-trips, drops, dupes, checkpoints
  integration/   # Full suite determinism, 4 mutation tests, live local ws:// MockWsGateway test, capture cap
```

### Key Correctness Guarantees

- **Exact `bigint` end-to-end:** Prices (`u128`), quantities (`u128`), epochs (`u64`), cursors (`u64`), and sequence numbers never touch JS `Number`. Saved JSON/UI renders them as decimal strings; outbound control frames emit exact unquoted integers.
- **Sparse predecessor chaining (not `+1`):** First replay bridge after cursor `R` enforces `seq > R && (prev === null || prev <= R)`. Subsequent live deltas enforce `seq > lastSeq && prev === lastSeq`.
- **Atomic frame application:** Multi-record frames stage and validate completely before mutating state. Malformed or invalid frames leave the book and committed cursor untouched.
- **No false-healthy states:** Session never marks `valid` from `ack` alone; gaps, conflicting duplicates, malformed frames, epoch switches, and queue overflows immediately transition out of `valid`.
- **Independent oracle:** `IndependentOracleBook` uses a separate sorted-array implementation (not `L2Book`'s `Map`) so client bugs cannot cancel out.
- **Cut-equivalence comparator:** Grouped, cross-epoch, bounded-depth, or racing reference snapshots are reported as `unmatched` — never false alarms or false passes.
- **Tentative view rollback (stretch):** `TentativeBranchBook` tracks speculative blocks by `(blockHash, parentBlockHash)` DAG. On `branchDropped`, it removes the dropped block and all descendants, re-materializes the surviving lineage from the finalized base, and leaves finalized state untouched.
- **Mutation-tested suite:** Automated tests deliberately break the client (`assumePlusOneSeq`, `addRelativeQuantities`, `advanceCursorBeforeApply`, `reuseStaleEpochCursor`) and verify the suite **fails**.

---

## Scenario Matrix (19 Scenarios)

All 18 core/recovery/safety/precision scenarios plus the stretch `proposed-branch-dropped` scenario are implemented in [`src/scenarios/scenarios.ts`](src/scenarios/scenarios.ts):

`valid-sparse-updates`, `replay-valid-bridge`, `replay-invalid-bridge`, `drop-middle-recover`, `duplicate-and-conflict`, `reordered-frames`, `disconnect-resume`, `epoch-switch-including-zero`, `server-resync-resub`, `stale-connection-frames`, `malformed-truncated-frame`, `unsafe-bigint-precision`, `zero-qty-atomic-multi-record`, `cross-side-cross-market-isolation`, `bounded-backlog-overflow`, `checkpoint-restart-recovery`, `reference-cut-racing`, `insufficient-book-depth`, `proposed-branch-dropped`.

---

## Two-Minute Demo Walkthrough

1. Open `reports/latest/report.html` and click **`valid-sparse-updates`** to show exact parity between the independent oracle and client on sparse links (`100 -> 105 -> 109`).
2. Click **`drop-middle-recover`** to show the injected missing frame (`seq=105`), the **Faulty (pre-recovery)** book vs. **Expected (oracle)** book vs. **Actual (recovered)** book, state-machine timeline (`bootstrapping -> valid -> stale -> replaying -> valid`), and measured detection-to-recovery duration.
3. Click **`epoch-switch-including-zero`** to show valid epoch `0`, cross-epoch comparison safely reported `unmatched`, and fresh rebootstrap on epoch `1`.
4. Click **`proposed-branch-dropped`** to demonstrate lineage-aware rollback removing competing branch `B1` and descendant `B2` while retaining surviving branch `A` and keeping the finalized base untouched.
5. Run `npm run verify` to reproduce every test, deterministic fingerprint, and report offline.

---

## Latest Verification Results

Recorded on `win32-x64`, Node.js `v22.22.0` (`source: synthetic-mock` / `synthetic-local-benchmark`, seed `42`):

- **Typecheck & Build:** `tsc --noEmit` and `tsc -p tsconfig.build.json` passed with zero errors (`strict: true`, `exactOptionalPropertyTypes: true`, `noUncheckedIndexedAccess: true`).
- **Vitest Suite:** **23 / 23 tests passed** across 4 test files (unit, 6 `fast-check` property-based tests, 4 mutation tests proving deliberate client bugs fail, bounded transcript capture test, and live local `MockWsGateway` WebSocket integration test).
- **Conformance Suite:** **19 / 19 scenarios passed** (`failed=0`, `requiredFailed=0`), including the stretch `proposed-branch-dropped` rollback scenario.
- **Deterministic Fingerprint:** `32a8fd27aeddc2a8533925f7ec8b182f455f9997f846dd4f0ff3ff9ddadb8a99` (identical across repeated runs).
- **Generated Artifacts:**
  - `fixtures/synthetic/mon-usdc-sparse-nominal.ndjson` & `fixtures/synthetic/mon-usdc-drop-middle.ndjson`
  - `reports/latest/report.json` & interactive `reports/latest/report.html`
  - `reports/latest/benchmark.json`
- **Local Synthetic Decode+Apply Benchmark** (5,000 warmup + 50,000 measured updates — client-side only, not Kuru server or network latency):
  - Throughput: **47,314 frames/sec** (`1056.76 ms` total wall time)
  - Decode latency: p50 **5.1 µs** / p95 **12.5 µs** / p99 **24.4 µs**
  - Validate+apply latency: p50 **8.2 µs** / p95 **19.7 µs** / p99 **38.1 µs**
  - Memory: RSS **136.2 MiB**, Heap used **56.6 MiB**
