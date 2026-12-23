# Protocol Assumptions & Day 0 Discovery Record

**Project:** Kuru Sentinel  
**Discovery date:** 2026-12-21  
**Status:** Live read-only testnet capture **verified** on 2026-12-21 against `wss://gateway.testnet.kuru.io/ws` (`MONUSDC`, `0xd2f64eaf7e85688802d24c18ea268c365533b344`, 125 frames / 100,044 bytes, `feedEpoch=31`). All 121 binary frames decoded with zero trailing bytes via `sentinel-kxmd-v1-live-testnet-verified`. Incremental live delta frames were not emitted during the quiet 60s window and remain explicitly unverified until captured from an active market.

## 0. Live Testnet Observations (2026-12-21, `MONUSDC`)

| Offset (raw WS) | Width | Field | Live Observed Value |
|---|---|---|---|
| `0..7` | 8 | `subId` | `u64` BE (`1` = `l2Delta@f`, `2` = `l2Book@f@500`) |
| `8..11` | 4 | `magic` | `"KXMD"` |
| `12` | 1 | `version` | `1` |
| `13` | 1 | `kind` | `1` (L2 snapshot / book snapshot) |
| `14` | 1 | `view` | `3` (finalized `f`) |
| `15` | 1 | `flags` | `0x01` compact (`l2Delta@f` bootstrap), `0x02` extended (`l2Book@f@500`) |
| `16..23` | 8 | `feedEpoch` | `31` (matches `ack.feedEpoch`) |
| `24..43` | 20 | `market` | `0xd2f64eaf7e85688802d24c18ea268c365533b344` |
| `44..51` | 8 | `marketSeq` | `352818` |
| `52..59` | 8 | `globalSeq` | `4874893` |
| `60..67` | 8 | `blockNumber` | `89995730` |
| `68..99` | 32 | `blockHash` | 32-byte block hash |
| `100..107` | 8 | `intervalMs` | `0` (`l2Delta@f` bootstrap), `500` (`l2Book@f@500`) |
| `108..111` | 4 | `requestedDepth` | `20` |
| `112` | 1 | `groupingMode` | `0` (`none`) |
| `113..124` | 12 | `groupingParam/reserved` | Zero on `g=none` |
| `125..128` | 4 | `bidCount` | `5` |
| `129..132` | 4 | `askCount` | `0` |
| `133..` | var | `levels` | `32` B compact (`price u128`, `totalSize u128`) or `68` B extended (`+ active u128`, `passive u128`, `orderCount u32`) |

### Catalog Schema Difference Observed
- `GET https://api.testnet.kuru.io/api/v1/markets?status=active` returns `{ feedEpoch: null, data: [...], pagination: { nextCursor: null } }`.
- Symbols are concatenated without slashes (e.g. `"MONUSDC"`), with nested `baseToken` / `quoteToken` objects containing `symbol` and `decimals`. `pricePrecision`, `sizePrecision`, and `tickSize` are string-encoded decimal integers.

### Live Decoder Status
- **Verified:** `src/protocol/live-kxmd.ts` (`sentinel-kxmd-v1-live-testnet-verified`) decodes 121/121 captured testnet frames cleanly and verifies exact `bigint` parity across 120 `l2Book@f@500` snapshots against the `l2Delta@f` bootstrap snapshot.
- **Not yet observed:** Incremental live delta frames (`l2Delta` after bootstrap), tentative views (`@p`/`@v`), `branchDropped`, and grouped snapshots (`g=tick`/`sf`). These are conservatively rejected as unverified until captured from an active market.

## 1. Documented Public Surface (Verified from `docs.kuru.io` & public repos)

| Component | Documented interface | Usage in Sentinel |
|---|---|---|
| Market Catalog | `GET https://api.mainnet.kuru.io/api/v1/markets?status=active` (testnet host available) | Read-only discovery of market contract address, pagination, and native precision metadata |
| Gateway WebSocket | `wss://gateway.mainnet.kuru.io/ws` / `wss://gateway.testnet.kuru.io/ws` | Multiplexed JSON control frames + binary `KXMD` market-data envelopes |
| Bootstrap + incremental L2 | `l2Delta@f` (finalized) | Subscribe without cursor for initial snapshot; install baseline snapshot before applying deltas |
| Reference snapshot | `l2Book@f@500` (`n=20`, `g=none`, `e=true` when extended tuples available) | Bounded ungrouped top-20 comparator when epoch and state cut match |
| Control frames (JSON text) | `sub`, `unsub`, `ping` -> `ack`, `pong`, `err`, `resync`, `resub` | All responses carry `feedEpoch` (integer; `0` is valid) |
| Tentative views (stretch) | `l2Delta@p`, `l2Delta@v`, `branchDropped` | Block-ID / parent-hash aware speculative overlays with explicit rollback on dropped branch |

## 2. KXMD Binary Framing Header (16 bytes)

From Kuru public WebSocket documentation:

| Offset | Width | Field | Type |
|---|---|---|---|
| `0` | 4 | ASCII magic | `"KXMD"` (`0x4B 0x58 0x4D 0x44`) |
| `4` | 1 | Wire version | `u8` (e.g., `1`) |
| `5` | 1 | Message kind | `u8` |
| `6` | 1 | View / finality code | `u8` (`0` = finalized `f`, `1` = voted `v`, `2` = proposed `p`) |
| `7` | 1 | Message flags | `u8` (bit flags: e.g., extended tuple, snapshot/full-depth, etc.) |
| `8` | 8 | `feedEpoch` | `u64` big-endian (`bigint`) |
| `16+` | var | Kind-specific payload | Parsed strictly with bounds checks |

### Outer Subscription Envelope

Sentinel models the outer multiplexing envelope explicitly as:
- `subId`: `u32` (big-endian) routing key matching JSON `sub.id`
- `payload`: `KXMD` binary frame bytes

The adapter interface (`WireDecoderAdapter`) allows swapping in the pinned official `@toxicflow-labs/ts-sdk/exchange-ws` decoder once verified against a live capture, without changing any state-machine, book, capture, or conformance code.

## 3. SDK Compatibility Gate

Public documentation explicitly notes that `@toxicflow-labs/ts-sdk` `0.2.0` subpath `/exchange-ws` does **not** support certain newer wire layouts (e.g., 256-bit balance fields, newer action/operation metadata, and operation-sentinel records). Therefore:
- Sentinel does **not** blindly assume `version === 1` implies decoder compatibility.
- Every decoded frame carries `decoderId` and `wireVersion`.
- Unknown versions, unknown kinds, trailing bytes, or truncated frames fail fast and leave the book state and committed cursor untouched.

## 4. Critical Sequencing & Integrity Assumptions

1. **Epoch & cursor binding:** Every cursor is bound to `(network, market, view, topic, feedEpoch, marketSeq)`. `feedEpoch = 0` is valid. `seq = 0` is **never** sent as a replay cursor in a `sub` frame.
2. **Sparse predecessor chaining (not arithmetic `+1`):**
   - First bridge after requested replay cursor `R`: require `seq > R` AND (`prevSeq === null` OR `prevSeq <= R`).
   - Subsequent accepted frames after `lastSeq`: require `seq > lastSeq` AND `prevSeq === lastSeq`.
   - Legitimate sparse numeric jumps (e.g., `100 -> 105 -> 109` with valid `prevSeq` links) are accepted.
3. **Absolute quantities:** L2 delta levels carry **absolute** post-update quantities for each `(side, price)`. Quantity `0n` deletes the level. Quantities are never added to prior level quantities.
4. **Compact vs. extended tuples:** Optional `activeSize`, `passiveSize`, and `orderCount` are preserved strictly as `bigint | null` (or `number | null` for order count) — never fabricated from totals when absent.
5. **No JS `Number` for exchange integers:** Prices, quantities, `feedEpoch`, `marketSeq`, `prevMarketSeq`, and `globalSeq` use `bigint` in memory and decimal strings in JSON/NDJSON/HTML/checkpoint files.
6. **Live vs. synthetic honesty:** Any synthetic payload layout fields beyond the documented 16-byte `KXMD` header are explicitly tagged with `decoderId: "sentinel-kxmd-v1-synthetic"` and verified by round-trip unit/property tests. Before making any claim about live mainnet frame layouts, run `sentinel capture` in a network-enabled environment and validate the captured frames against the live `@toxicflow-labs/ts-sdk` release.
7. **Overlap check:** Public `monad-xyz/monte` covers KURU2 on-chain recording, book reconstruction, replay, and strategy simulation. Sentinel deliberately avoids duplicating backtesting or server replay — its narrow boundary is black-box client-side Gateway `KXMD` subscription/recovery conformance, fault injection, and reproducible failure reporting.
8. **Safety:** Synthetic fault injection and stress/benchmark runs execute exclusively against the local in-process mock Gateway or local NDJSON transcripts. Never send synthetic faults or load tests to Kuru's public endpoints.
