import json
import shutil
import subprocess
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parent
REPORT_PATH = ROOT / "reports" / "latest" / "report.json"
BENCHMARK_PATH = ROOT / "reports" / "latest" / "benchmark.json"

st.set_page_config(
    page_title="Kuru Sentinel — Conformance & Recovery Harness",
    page_icon="🛡️",
    layout="wide",
)


def load_json(path: Path) -> dict | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def run_cli(args: list[str]) -> tuple[int, str]:
    node_bin = shutil.which("node")
    if not node_bin:
        return (
            127,
            "Node.js runtime is not installed in this cloud environment. "
            "Showing pre-generated verified results from reports/latest/. "
            "Run locally with `python -m streamlit run app.py` to execute live CLI runs.",
        )
    proc = subprocess.run(
        [node_bin, "--enable-source-maps", "dist/cli/index.js", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    output = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
    return proc.returncode, output.strip()


def format_book_rows(levels: list[dict], side: str) -> list[dict]:
    return [
        {
            "Side": side,
            "Price (native)": str(lvl.get("price", "")),
            "Total Size": str(lvl.get("totalSize", "")),
            "Orders": lvl.get("orderCount") if lvl.get("orderCount") is not None else "-",
        }
        for lvl in levels[:8]
    ]


def render_book_card(title: str, snap: dict | None) -> None:
    st.markdown(f"**{title}**")
    if not snap:
        st.caption("Not captured")
        return
    st.caption(
        f"epoch=`{snap.get('feedEpoch')}` · seq=`{snap.get('marketSeq')}` · "
        f"full=`{snap.get('isFullDepth')}` · ext=`{snap.get('isExtended')}` · "
        f"hash=`{str(snap.get('hash', ''))[:16]}…`"
    )
    asks = list(reversed(snap.get("asks", [])[:6]))
    bids = snap.get("bids", [])[:6]
    rows = format_book_rows(asks, "ASK") + format_book_rows(bids, "BID")
    if rows:
        st.dataframe(rows, use_container_width=True, hide_index=True)
    else:
        st.caption("Empty book")


st.title("🛡️ Kuru Sentinel")
st.caption(
    "Read-only, client-side protocol conformance & recovery harness for Kuru's KXMD market-data API."
)

report = load_json(REPORT_PATH)

with st.sidebar:
    st.header("Controls")
    seed = st.number_input("Deterministic Seed", min_value=1, max_value=999999, value=42, step=1)
    if st.button("▶ Run Offline Conformance Suite", use_container_width=True, type="primary"):
        with st.spinner("Running 19 conformance scenarios..."):
            code, out = run_cli(["suite", "--seed", str(int(seed)), "--out", "reports/latest"])
        if code == 0:
            st.success("Suite passed!")
        else:
            st.error(f"Suite exited with code {code}")
        st.code(out, language="text")
        report = load_json(REPORT_PATH)

    st.divider()
    if report:
        categories = ["all", "core", "recovery", "safety", "precision", "stretch", "fail"]
        selected_cat = st.selectbox("Filter Scenarios", categories, index=0)
        scenarios = [
            s
            for s in report.get("scenarios", [])
            if selected_cat == "all"
            or (selected_cat == "fail" and s.get("status") == "fail")
            or s.get("category") == selected_cat
        ]
        scenario_ids = [s["id"] for s in scenarios]
        default_idx = scenario_ids.index("drop-middle-recover") if "drop-middle-recover" in scenario_ids else 0
        selected_id = st.radio(
            f"Scenarios ({len(scenarios)})",
            scenario_ids,
            index=default_idx if scenario_ids else 0,
            format_func=lambda sid: (
                f"{'✅' if next(x for x in scenarios if x['id'] == sid)['status'] == 'pass' else '❌'} {sid}"
            ),
        )
    else:
        scenarios = []
        selected_id = None

if not report:
    st.warning("No report found at `reports/latest/report.json`. Click **Run Offline Conformance Suite** in the sidebar.")
    st.stop()

summary = report["summary"]
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Passed", f"{summary['passed']} / {summary['total']}")
k2.metric("Failed", str(summary["failed"]))
k3.metric("Matched Ref Cuts", str(sum(s["matchedComparisons"] for s in report["scenarios"])))
k4.metric("Unmatched (Skipped)", str(sum(s["unmatchedComparisons"] for s in report["scenarios"])))
k5.metric("Fingerprint", f"{report['deterministicFingerprint'][:10]}…")

tab_scenarios, tab_replay, tab_bench = st.tabs(
    ["📋 Conformance Scenarios", "📼 Transcript Replay (Live / Synthetic)", "⚡ Local Benchmark"]
)

with tab_scenarios:
    s = next((x for x in scenarios if x["id"] == selected_id), None)
    if not s:
        st.info("No scenario matches the selected filter.")
    else:
        badge = "✅ PASS" if s["status"] == "pass" else "❌ FAIL"
        st.subheader(f"{badge} — {s['name']}")
        st.write(s["summary"])

        c1, c2 = st.columns(2)
        with c1:
            if s.get("firstOffendingEvent"):
                st.warning(f"**First offending event:** `{s['firstOffendingEvent']}`")
        with c2:
            rec_ms = s.get("detectionToRecoveryMs")
            extra = f" · **Detection-to-recovery:** `{rec_ms} ms`" if rec_ms is not None else ""
            st.info(f"**Repair strategy:** {s['repairStrategy']}{extra}")

        st.markdown("#### State Machine Transitions")
        transitions = s.get("transitions", [])
        if transitions:
            chain = " → ".join(f"`{t['to']}` (seq={t.get('marketSeq') or '-'})" for t in transitions)
            st.markdown(chain)

        st.markdown("#### Order Book Parity (Exact Native BigInt Strings)")
        book_cols = []
        if s.get("faultyTopN"):
            book_cols.append(("Faulty (pre-recovery)", s["faultyTopN"]))
        if s.get("expectedTopN"):
            book_cols.append(("Expected (independent oracle)", s["expectedTopN"]))
        if s.get("actualTopN"):
            book_cols.append(("Actual (recovered client)", s["actualTopN"]))

        if book_cols:
            cols = st.columns(len(book_cols))
            for idx, (title, snap) in enumerate(book_cols):
                with cols[idx]:
                    render_book_card(title, snap)

        with st.expander(f"Assertions ({sum(1 for a in s['assertions'] if a['passed'])}/{len(s['assertions'])})", expanded=True):
            st.dataframe(
                [
                    {
                        "Assertion": a["label"],
                        "Status": "PASS" if a["passed"] else "FAIL",
                        "Detail": a.get("detail", ""),
                    }
                    for a in s["assertions"]
                ],
                use_container_width=True,
                hide_index=True,
            )

        with st.expander(f"Diagnostic Log ({len(s['diagnostics'])} events)", expanded=False):
            st.dataframe(
                [
                    {
                        "#": d["ordinal"],
                        "Event": d["kind"],
                        "State": d["state"],
                        "Seq": d.get("marketSeq") or "-",
                        "Prev": d.get("prevMarketSeq") or "-",
                        "Detail": d["detail"],
                    }
                    for d in s["diagnostics"]
                ],
                use_container_width=True,
                hide_index=True,
            )

with tab_replay:
    st.subheader("Replay Recorded or Synthetic NDJSON Transcript")
    ndjson_files = sorted(
        [
            str(p.relative_to(ROOT)).replace("\\", "/")
            for p in (ROOT / "fixtures").rglob("*.ndjson")
        ]
    )
    if not ndjson_files:
        st.info("No `.ndjson` transcripts found in `fixtures/`.")
    else:
        chosen = st.selectbox("Select transcript", ndjson_files)
        if st.button("▶ Replay Transcript", key="replay_btn"):
            with st.spinner(f"Replaying {chosen}..."):
                code, out = run_cli(["replay", "--input", chosen])
            try:
                parsed = json.loads(out)
                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Final State", parsed.get("finalState", "-"))
                m2.metric("Healthy", str(parsed.get("healthy", False)))
                m3.metric("Rejected Frames", str(parsed.get("rejectedFrames", 0)))
                ref_cmp = parsed.get("referenceComparisons", {})
                m4.metric(
                    "Ref Parity",
                    f"{ref_cmp.get('matched', 0)} matched / {ref_cmp.get('mismatched', 0)} mismatch",
                )
                st.caption(f"Decoder: `{parsed.get('decoderUsed')}` · Cursor: `{parsed.get('durableCursor')}`")
                with st.expander("Full Replay JSON", expanded=False):
                    st.json(parsed)
            except Exception:
                st.code(out, language="text")

with tab_bench:
    st.subheader("Client-Side Synthetic Decode + Apply Benchmark")
    bench = load_json(BENCHMARK_PATH)
    if st.button("▶ Run 50k Update Benchmark", key="bench_btn"):
        with st.spinner("Running 5,000 warmup + 50,000 measured updates..."):
            code, out = run_cli(
                ["benchmark", "--updates", "50000", "--warmup", "5000", "--seed", "42", "--out", "reports/latest/benchmark.json"]
            )
        bench = load_json(BENCHMARK_PATH)

    if bench:
        b1, b2, b3, b4 = st.columns(4)
        b1.metric("Throughput", f"{bench['framesPerSec']:,} frames/s")
        b2.metric("Decode p50 / p99", f"{int(bench['decodeLatencyNs']['p50'])/1000:.1f} / {int(bench['decodeLatencyNs']['p99'])/1000:.1f} µs")
        b3.metric("Apply p50 / p99", f"{int(bench['applyLatencyNs']['p50'])/1000:.1f} / {int(bench['applyLatencyNs']['p99'])/1000:.1f} µs")
        b4.metric("Heap Used", f"{bench['heapUsedBytes'] / (1024*1024):.1f} MiB")
        st.caption(bench.get("note", ""))
    else:
        st.info("No benchmark found yet. Click **Run 50k Update Benchmark** above.")
