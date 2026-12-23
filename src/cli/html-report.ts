import { SuiteReport } from '../conformance/index.js';
import { stringifyBigIntAsString } from '../protocol/index.js';

function escapeHtml(str: string): string {
  return str
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

/**
 * Generates a self-contained static HTML conformance report with an interactive
 * replay/inspection drawer, side-by-side book comparison (faulty vs expected vs recovered),
 * state-machine transition timeline, diagnostic filter, and exact-bigint precision rendering.
 * Requires zero external CDN requests or build steps.
 */
export function renderHtmlReport(report: SuiteReport): string {
  // Embed report JSON safely inside <script type="application/json"> escaping '</'
  const embeddedJson = stringifyBigIntAsString(report).replaceAll('</', '<\\/');

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Kuru Sentinel — Conformance Report (${escapeHtml(report.summary.overallStatus.toUpperCase())})</title>
<style>
  :root {
    --bg: #0b0e14;
    --surface: #121722;
    --surface-2: #182030;
    --border: #263147;
    --text: #e6ecf5;
    --muted: #93a1b8;
    --pass: #22c55e;
    --pass-bg: rgba(34, 197, 94, 0.12);
    --fail: #ef4444;
    --fail-bg: rgba(239, 68, 68, 0.14);
    --warn: #f59e0b;
    --warn-bg: rgba(245, 158, 11, 0.14);
    --accent: #38bdf8;
    --accent-bg: rgba(56, 189, 248, 0.12);
    --bid: #34d399;
    --ask: #f87171;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    line-height: 1.5;
  }
  header {
    padding: 20px 28px;
    border-bottom: 1px solid var(--border);
    background: linear-gradient(180deg, #101622 0%, #0b0e14 100%);
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 16px;
  }
  .brand h1 { margin: 0; font-size: 20px; letter-spacing: -0.02em; }
  .brand p { margin: 4px 0 0; color: var(--muted); font-size: 13px; }
  .badge {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 4px 10px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    font-family: var(--mono);
  }
  .badge.pass { background: var(--pass-bg); color: var(--pass); border: 1px solid rgba(34,197,94,0.35); }
  .badge.fail { background: var(--fail-bg); color: var(--fail); border: 1px solid rgba(239,68,68,0.35); }
  .badge.warn { background: var(--warn-bg); color: var(--warn); border: 1px solid rgba(245,158,11,0.35); }
  .badge.info { background: var(--accent-bg); color: var(--accent); border: 1px solid rgba(56,189,248,0.35); }
  main { max-width: 1400px; margin: 0 auto; padding: 24px 28px 60px; }
  .kpis {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 12px;
    margin-bottom: 22px;
  }
  .kpi {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
  }
  .kpi .label { font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }
  .kpi .val { font-size: 24px; font-weight: 700; margin-top: 4px; font-family: var(--mono); }
  .kpi .sub { font-size: 11px; color: var(--muted); margin-top: 2px; font-family: var(--mono); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .layout {
    display: grid;
    grid-template-columns: 380px 1fr;
    gap: 18px;
    align-items: start;
  }
  @media (max-width: 980px) { .layout { grid-template-columns: 1fr; } }
  .panel {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    overflow: hidden;
  }
  .panel-hdr {
    padding: 12px 16px;
    border-bottom: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    align-items: center;
    background: var(--surface-2);
    font-size: 13px;
    font-weight: 600;
  }
  .filters {
    padding: 10px 12px;
    border-bottom: 1px solid var(--border);
    display: flex;
    gap: 6px;
    flex-wrap: wrap;
  }
  .filters button {
    background: var(--surface-2);
    color: var(--muted);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 4px 10px;
    font-size: 12px;
    cursor: pointer;
  }
  .filters button.active {
    background: var(--accent-bg);
    color: var(--accent);
    border-color: rgba(56,189,248,0.5);
  }
  .scenario-list { max-height: 760px; overflow-y: auto; }
  .scenario-item {
    padding: 12px 14px;
    border-bottom: 1px solid var(--border);
    cursor: pointer;
    transition: background 0.12s;
  }
  .scenario-item:hover { background: var(--surface-2); }
  .scenario-item.selected { background: rgba(56,189,248,0.09); border-left: 3px solid var(--accent); padding-left: 11px; }
  .scenario-item .top { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .scenario-item .title { font-size: 13px; font-weight: 600; margin-top: 4px; }
  .scenario-item .meta { font-size: 11px; color: var(--muted); font-family: var(--mono); margin-top: 3px; }
  .detail-body { padding: 18px 20px; }
  .detail-body h2 { margin: 0 0 6px; font-size: 18px; }
  .detail-body p.summary { margin: 0 0 14px; color: var(--muted); font-size: 13.5px; }
  .callout {
    padding: 10px 14px;
    border-radius: 8px;
    font-size: 12.5px;
    font-family: var(--mono);
    margin-bottom: 14px;
    border: 1px solid var(--border);
    background: var(--surface-2);
  }
  .callout.offender { border-color: rgba(245,158,11,0.45); background: var(--warn-bg); color: #fcd34d; }
  .section-title { font-size: 12px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); margin: 18px 0 8px; }
  .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 14px; }
  .book-card {
    background: #0d121c;
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px 12px;
  }
  .book-card h4 { margin: 0 0 8px; font-size: 12px; display: flex; justify-content: space-between; font-family: var(--mono); }
  table { width: 100%; border-collapse: collapse; font-size: 12px; font-family: var(--mono); }
  th, td { text-align: left; padding: 5px 8px; border-bottom: 1px solid #1d2638; }
  th { color: var(--muted); font-weight: 500; font-size: 11px; }
  .bid { color: var(--bid); }
  .ask { color: var(--ask); }
  .timeline { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; margin-bottom: 8px; }
  .state-pill {
    padding: 3px 8px;
    border-radius: 6px;
    font-size: 11px;
    font-family: var(--mono);
    background: var(--surface-2);
    border: 1px solid var(--border);
  }
  .state-pill.valid { border-color: rgba(34,197,94,0.5); color: var(--pass); }
  .state-pill.stale, .state-pill.resyncing, .state-pill.replaying { border-color: rgba(245,158,11,0.5); color: var(--warn); }
  .state-pill.invalid, .state-pill.disconnected { border-color: rgba(239,68,68,0.5); color: var(--fail); }
  .note { font-size: 11.5px; color: var(--muted); margin-top: 20px; border-top: 1px solid var(--border); padding-top: 12px; }
  code { font-family: var(--mono); font-size: 12px; background: var(--surface-2); padding: 1px 5px; border-radius: 4px; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <h1>Kuru Sentinel — Protocol Conformance Report</h1>
    <p>Client-side KXMD L2 market-data recovery harness &middot; Source: <code>${escapeHtml(report.source)}</code> &middot; Seed: <code>${report.seed}</code></p>
  </div>
  <div>
    <span class="badge ${report.summary.overallStatus}">${report.summary.overallStatus === 'pass' ? 'ALL SCENARIOS PASSED' : 'CONFORMANCE FAILURES DETECTED'}</span>
    <span class="badge info">Node ${escapeHtml(report.nodeVersion)}</span>
  </div>
</header>
<main>
  <div class="kpis" id="kpis"></div>
  <div class="layout">
    <section class="panel">
      <div class="panel-hdr">
        <span>Scenarios (${report.summary.total})</span>
        <span class="badge info" id="shown-count">${report.summary.total}</span>
      </div>
      <div class="filters" id="filters"></div>
      <div class="scenario-list" id="scenario-list"></div>
    </section>
    <section class="panel">
      <div class="panel-hdr">
        <span id="detail-hdr">Scenario Inspector</span>
        <span id="detail-badge"></span>
      </div>
      <div class="detail-body" id="detail-body"></div>
    </section>
  </div>
  <div class="note">
    <strong>Provenance &amp; Safety Notice:</strong> This report was generated from deterministic offline fixtures and an independent sorted-array oracle (<code>source: ${escapeHtml(report.source)}</code>). No synthetic faults or load tests were sent to Kuru's public infrastructure. Deterministic fingerprint (excludes wall-clock metrics): <code>${escapeHtml(report.deterministicFingerprint)}</code>.
  </div>
</main>
<script id="sentinel-data" type="application/json">${embeddedJson}</script>
<script>
const REPORT = JSON.parse(document.getElementById('sentinel-data').textContent);
let activeFilter = 'all';
let selectedId = REPORT.scenarios[0]?.id ?? null;

function esc(v) {
  return String(v ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;');
}

function renderKpis() {
  const s = REPORT.summary;
  const kpis = [
    { label: 'Passed', val: s.passed + '/' + s.total, sub: 'Required failed: ' + s.requiredFailed },
    { label: 'Failed', val: String(s.failed), sub: s.failed === 0 ? 'Zero regressions' : 'Investigate below' },
    { label: 'Matched Ref Cuts', val: String(REPORT.scenarios.reduce((a, x) => a + x.matchedComparisons, 0)), sub: 'Exact bigint equality' },
    { label: 'Unmatched (Skipped)', val: String(REPORT.scenarios.reduce((a, x) => a + x.unmatchedComparisons, 0)), sub: 'Non-equivalent cuts' },
    { label: 'Fingerprint', val: REPORT.deterministicFingerprint.slice(0, 10) + '…', sub: REPORT.deterministicFingerprint }
  ];
  document.getElementById('kpis').innerHTML = kpis.map(k =>
    '<div class="kpi"><div class="label">' + esc(k.label) + '</div><div class="val">' + esc(k.val) + '</div><div class="sub">' + esc(k.sub) + '</div></div>'
  ).join('');
}

function renderFilters() {
  const cats = ['all', 'core', 'recovery', 'safety', 'precision', 'stretch', 'fail'];
  document.getElementById('filters').innerHTML = cats.map(c =>
    '<button class="' + (activeFilter === c ? 'active' : '') + '" data-f="' + c + '">' + esc(c) + '</button>'
  ).join('');
  document.querySelectorAll('#filters button').forEach(btn => {
    btn.onclick = () => { activeFilter = btn.dataset.f; renderFilters(); renderList(); };
  });
}

function filteredScenarios() {
  return REPORT.scenarios.filter(s => {
    if (activeFilter === 'all') return true;
    if (activeFilter === 'fail') return s.status === 'fail';
    return s.category === activeFilter;
  });
}

function renderList() {
  const list = filteredScenarios();
  document.getElementById('shown-count').textContent = String(list.length);
  if (!list.some(s => s.id === selectedId)) selectedId = list[0]?.id ?? null;
  document.getElementById('scenario-list').innerHTML = list.map(s =>
    '<div class="scenario-item ' + (s.id === selectedId ? 'selected' : '') + '" data-id="' + esc(s.id) + '">' +
      '<div class="top">' +
        '<span class="badge ' + esc(s.status) + '">' + esc(s.status.toUpperCase()) + '</span>' +
        '<span class="meta">' + esc(s.category) + (s.required ? '' : ' · opt') + '</span>' +
      '</div>' +
      '<div class="title">' + esc(s.name) + '</div>' +
      '<div class="meta">' + esc(s.id) + ' · frames=' + s.metrics.framesProcessed + '</div>' +
    '</div>'
  ).join('');
  document.querySelectorAll('.scenario-item').forEach(el => {
    el.onclick = () => { selectedId = el.dataset.id; renderList(); renderDetail(); };
  });
  renderDetail();
}

function renderBookTable(title, snap) {
  if (!snap) return '<div class="book-card"><h4>' + esc(title) + '</h4><div class="meta">Not captured</div></div>';
  const rows = (items, cls) => items.slice(0, 6).map(l =>
    '<tr><td class="' + cls + '">' + esc(l.price) + '</td><td>' + esc(l.totalSize) + '</td><td>' + esc(l.orderCount ?? '-') + '</td></tr>'
  ).join('') || '<tr><td colspan="3" style="color:var(--muted)">empty</td></tr>';
  return '<div class="book-card">' +
    '<h4><span>' + esc(title) + '</span><span>ep=' + esc(snap.feedEpoch) + ' seq=' + esc(snap.marketSeq) + '</span></h4>' +
    '<div class="meta" style="margin-bottom:6px">hash: ' + esc(snap.hash.slice(0, 20)) + '… · full=' + snap.isFullDepth + ' · ext=' + snap.isExtended + '</div>' +
    '<table><thead><tr><th>Price (native)</th><th>Total Size</th><th>Orders</th></tr></thead><tbody>' +
    rows(snap.asks.slice().reverse(), 'ask') +
    rows(snap.bids, 'bid') +
    '</tbody></table></div>';
}

function renderDetail() {
  const s = REPORT.scenarios.find(x => x.id === selectedId);
  if (!s) {
    document.getElementById('detail-body').innerHTML = '<p class="summary">No scenario matches this filter.</p>';
    return;
  }
  document.getElementById('detail-hdr').textContent = s.id;
  document.getElementById('detail-badge').innerHTML = '<span class="badge ' + esc(s.status) + '">' + esc(s.status.toUpperCase()) + '</span>';

  const offenderHtml = s.firstOffendingEvent
    ? '<div class="callout offender"><strong>First offending event:</strong> ' + esc(s.firstOffendingEvent) + '</div>'
    : '';
  const repairHtml = '<div class="callout"><strong>Repair strategy:</strong> ' + esc(s.repairStrategy) +
    (s.detectionToRecoveryMs !== null ? ' &nbsp;|&nbsp; <strong>Detection-to-recovery:</strong> ' + s.detectionToRecoveryMs + ' ms' : '') + '</div>';

  const transitionsHtml = '<div class="timeline">' + s.transitions.map((t, i) =>
    (i > 0 ? '<span style="color:var(--muted)">&rarr;</span>' : '') +
    '<span class="state-pill ' + esc(t.to) + '" title="' + esc(t.reason) + '">' + esc(t.to) + ' (seq=' + esc(t.marketSeq ?? '-') + ')</span>'
  ).join('') + '</div>';

  const assertionsHtml = '<table><thead><tr><th>Assertion</th><th>Status</th><th>Detail</th></tr></thead><tbody>' +
    s.assertions.map(a =>
      '<tr><td>' + esc(a.label) + '</td><td><span class="badge ' + (a.passed ? 'pass' : 'fail') + '">' + (a.passed ? 'PASS' : 'FAIL') + '</span></td><td>' + esc(a.detail ?? '') + '</td></tr>'
    ).join('') + '</tbody></table>';

  const books = [];
  if (s.faultyTopN) books.push(renderBookTable('Faulty (pre-recovery)', s.faultyTopN));
  if (s.expectedTopN) books.push(renderBookTable('Expected (independent oracle)', s.expectedTopN));
  if (s.actualTopN) books.push(renderBookTable('Actual (recovered client)', s.actualTopN));

  const diagRows = s.diagnostics.slice(0, 40).map(d =>
    '<tr><td>' + d.ordinal + '</td><td>' + esc(d.kind) + '</td><td>' + esc(d.state) + '</td><td>' + esc(d.marketSeq ?? '-') + '</td><td>' + esc(d.prevMarketSeq ?? '-') + '</td><td>' + esc(d.detail) + '</td></tr>'
  ).join('');

  document.getElementById('detail-body').innerHTML =
    '<h2>' + esc(s.name) + '</h2>' +
    '<p class="summary">' + esc(s.summary) + '</p>' +
    offenderHtml + repairHtml +
    '<div class="section-title">State Machine Transitions</div>' + transitionsHtml +
    '<div class="section-title">Assertions (' + s.assertions.filter(a => a.passed).length + '/' + s.assertions.length + ')</div>' + assertionsHtml +
    '<div class="section-title">Order Book Parity (Exact Native BigInt Strings)</div><div class="grid-2">' + books.join('') + '</div>' +
    '<div class="section-title">Diagnostic Log (' + s.diagnostics.length + ' events)</div>' +
    '<div style="max-height:260px;overflow:auto;border:1px solid var(--border);border-radius:8px;"><table><thead><tr><th>#</th><th>Event</th><th>State</th><th>Seq</th><th>Prev</th><th>Detail</th></tr></thead><tbody>' + diagRows + '</tbody></table></div>';
}

renderKpis();
renderFilters();
renderList();
</script>
</body>
</html>`;
}
