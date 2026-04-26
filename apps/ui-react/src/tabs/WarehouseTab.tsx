import { useCallback, useEffect, useRef, useState } from "react";
import type { WorkflowManifest } from "@dagflow/shared-types";
import { api } from "../api";

type WView = "securities" | "holdings" | "changes" | "timeseries" | "history";

const NUM_COLS = new Set([
  "shares_outstanding_raw", "free_float_pct_raw", "investability_factor_raw",
  "free_float_shares", "investable_shares", "review_materiality_score",
  "shares_held_raw", "reviewed_market_value_raw", "holding_pct_of_outstanding",
  "derived_price_per_share", "portfolio_weight", "security_count",
  "original_shares", "reviewed_shares", "original_ff", "reviewed_ff",
  "manual_edit_count", "value",
]);

const TS_COLUMNS = [
  { value: "shares_outstanding_raw", label: "Shares Outstanding" },
  { value: "free_float_pct_raw", label: "Free Float %" },
  { value: "investability_factor_raw", label: "Investability Factor" },
  { value: "free_float_shares", label: "Free Float Shares" },
  { value: "investable_shares", label: "Investable Shares" },
  { value: "review_materiality_score", label: "Materiality Score" },
];

function fmt(v: unknown): string {
  if (v === null || v === undefined) return "—";
  if (typeof v === "number") {
    if (Math.abs(v) >= 1e6) return v.toLocaleString(undefined, { maximumFractionDigits: 0 });
    if (Math.abs(v) >= 1) return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
    return v.toLocaleString(undefined, { maximumFractionDigits: 6 });
  }
  if (typeof v === "boolean") return v ? "Yes" : "No";
  const s = String(v);
  if (s.length > 30) return s.slice(0, 28) + "…";
  return s;
}

function pctDelta(orig: number | null, rev: number | null): string {
  if (!orig || !rev || orig === rev) return "";
  const d = ((rev - orig) / Math.abs(orig)) * 100;
  return d > 0 ? `+${d.toFixed(2)}%` : `${d.toFixed(2)}%`;
}

function VersionBadge({ src }: { src: string }) {
  return <span className={`wh-badge wh-badge--${src}`}>{src}</span>;
}

export function WarehouseTab({ workflows }: { workflows: WorkflowManifest[] }) {
  const pipelineCodes = workflows.map((w) => w.pipeline_codes[0]).filter(Boolean);
  const [pipelineCode, setPipelineCode] = useState(pipelineCodes[0] ?? "");
  const [view, setView] = useState<WView>("securities");
  const [dates, setDates] = useState<Array<{ business_date: string; security_count: number }>>([]);
  const [selectedDate, setSelectedDate] = useState("");
  const [versionFilter, setVersionFilter] = useState("");
  const [searchText, setSearchText] = useState("");
  const [rows, setRows] = useState<Array<Record<string, unknown>>>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  // Time series state
  const [tsTicker, setTsTicker] = useState("");
  const [tsColumn, setTsColumn] = useState("shares_outstanding_raw");
  const [tsData, setTsData] = useState<Array<{ business_date: string; version_source: string; value: number | null }>>([]);

  // History state
  const [histTicker, setHistTicker] = useState("");
  const [histRows, setHistRows] = useState<Array<Record<string, unknown>>>([]);

  // Detail panel
  const [detailRow, setDetailRow] = useState<Record<string, unknown> | null>(null);

  const searchRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (!pipelineCode) return;
    api.getWarehouseDates(pipelineCode).then((d) => {
      setDates(d);
      if (d.length > 0 && !selectedDate) setSelectedDate(d[0].business_date);
      if (d.length === 0 && pipelineCodes.length > 1) {
        const next = pipelineCodes.find((pc) => pc !== pipelineCode);
        if (next) setPipelineCode(next);
      }
    }).catch(() => {});
  }, [pipelineCode]);

  const fetchData = useCallback(async () => {
    if (!pipelineCode) return;
    setLoading(true);
    setError("");
    try {
      if (view === "securities" && selectedDate) {
        const res = await api.getWarehouseSecurities({
          pipeline_code: pipelineCode, business_date: selectedDate,
          version_source: versionFilter, ticker: searchText, limit: 500,
        });
        setRows(res.rows); setTotal(res.total);
      } else if (view === "holdings" && selectedDate) {
        const res = await api.getWarehouseHoldings({
          pipeline_code: pipelineCode, business_date: selectedDate,
          version_source: versionFilter, security_identifier: searchText, limit: 500,
        });
        setRows(res.rows); setTotal(res.total);
      } else if (view === "changes") {
        const res = await api.getWarehouseChanges({
          pipeline_code: pipelineCode,
          business_date: selectedDate || undefined,
          ticker: searchText || undefined, limit: 500,
        });
        setRows(res.rows); setTotal(res.total);
      }
    } catch (e) {
      setError(e instanceof Error ? e.message : "Query failed");
      setRows([]); setTotal(0);
    } finally {
      setLoading(false);
    }
  }, [pipelineCode, selectedDate, view, versionFilter, searchText]);

  useEffect(() => {
    if (view !== "timeseries" && view !== "history") fetchData();
  }, [fetchData, view]);

  const fetchTimeseries = useCallback(async () => {
    if (!tsTicker || !pipelineCode) return;
    setLoading(true);
    try {
      const res = await api.getWarehouseTimeseries(tsTicker, pipelineCode, tsColumn);
      setTsData(res.points);
    } catch { setTsData([]); }
    finally { setLoading(false); }
  }, [tsTicker, pipelineCode, tsColumn]);

  const fetchHistory = useCallback(async () => {
    if (!histTicker || !pipelineCode) return;
    setLoading(true);
    try {
      const res = await api.getWarehouseHistory(histTicker, pipelineCode);
      setHistRows(res);
    } catch { setHistRows([]); }
    finally { setLoading(false); }
  }, [histTicker, pipelineCode]);

  function openTickerHistory(ticker: string) {
    setHistTicker(ticker);
    setView("history");
    setTimeout(() => fetchHistory(), 50);
  }

  function openTickerTimeseries(ticker: string) {
    setTsTicker(ticker);
    setView("timeseries");
    setTimeout(() => fetchTimeseries(), 50);
  }

  // ── Column definitions ──
  const secCols = ["ticker", "cik", "issuer_name", "exchange", "shares_outstanding_raw",
    "free_float_pct_raw", "investability_factor_raw", "free_float_shares",
    "investable_shares", "version_source", "is_current", "approval_state"];
  const hldCols = ["security_identifier", "filer_name", "filer_cik", "shares_held_raw",
    "reviewed_market_value_raw", "holding_pct_of_outstanding", "portfolio_weight",
    "version_source", "is_current", "approval_state"];
  const chgCols = ["business_date", "ticker", "original_shares", "reviewed_shares",
    "approval_state", "manual_edit_count", "reviewed_at"];
  const histCols = ["business_date", "version_source", "shares_outstanding_raw",
    "free_float_pct_raw", "investability_factor_raw", "free_float_shares",
    "approval_state", "is_current", "valid_from"];

  const columns = view === "securities" ? secCols : view === "holdings" ? hldCols
    : view === "changes" ? chgCols : view === "history" ? histCols : [];

  return (
    <div className="wh-tab">
      {/* Header */}
      <div className="wh-header">
        <h2 className="wh-title">Data Warehouse</h2>
        {pipelineCodes.length > 1 && (
          <select className="wh-pipeline-select" value={pipelineCode} onChange={(e) => { setPipelineCode(e.target.value); setDates([]); setRows([]); setSelectedDate(""); }}>
            {workflows.map((w) => (
              <option key={w.pipeline_codes[0]} value={w.pipeline_codes[0]}>{w.display_label}</option>
            ))}
          </select>
        )}
        <span className="wh-subtitle">
          {dates.length} business dates {pipelineCode ? `· ${pipelineCode}` : ""}
        </span>
      </div>

      {/* View tabs */}
      <div className="wh-toolbar">
        <div className="wh-view-tabs">
          {([
            ["securities", "Securities"],
            ["holdings", "Holdings"],
            ["changes", "Changes"],
            ["timeseries", "Time Series"],
            ["history", "Version History"],
          ] as [WView, string][]).map(([v, label]) => (
            <button
              key={v}
              className={`wh-view-tab${view === v ? " wh-view-tab--active" : ""}`}
              onClick={() => setView(v)}
              type="button"
            >{label}</button>
          ))}
        </div>

        {/* Filters for table views */}
        {(view === "securities" || view === "holdings" || view === "changes") && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Date</label>
              <select className="wh-filter-select" value={selectedDate} onChange={(e) => setSelectedDate(e.target.value)}>
                <option value="">All dates</option>
                {dates.map((d) => (
                  <option key={d.business_date} value={d.business_date}>
                    {d.business_date} ({d.security_count})
                  </option>
                ))}
              </select>
            </div>
            {view !== "changes" && (
              <div className="wh-filter-group">
                <label className="wh-filter-label">Version</label>
                <select className="wh-filter-select" value={versionFilter} onChange={(e) => setVersionFilter(e.target.value)}>
                  <option value="">All</option>
                  <option value="ingestion">Ingestion</option>
                  <option value="review">Review</option>
                </select>
              </div>
            )}
            <div className="wh-filter-group">
              <label className="wh-filter-label">Search</label>
              <input
                ref={searchRef}
                className="wh-filter-input"
                placeholder={view === "holdings" ? "Security..." : "Ticker..."}
                value={searchText}
                onChange={(e) => setSearchText(e.target.value)}
                onKeyDown={(e) => e.key === "Enter" && fetchData()}
              />
            </div>
            <button className="wh-filter-btn" onClick={fetchData} type="button">Query</button>
            <span className="wh-filter-count">{total.toLocaleString()} rows</span>
          </div>
        )}

        {/* Timeseries filters */}
        {view === "timeseries" && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Ticker</label>
              <input className="wh-filter-input" value={tsTicker}
                onChange={(e) => setTsTicker(e.target.value.toUpperCase())}
                onKeyDown={(e) => e.key === "Enter" && fetchTimeseries()}
                placeholder="e.g. AAPL" />
            </div>
            <div className="wh-filter-group">
              <label className="wh-filter-label">Column</label>
              <select className="wh-filter-select" value={tsColumn} onChange={(e) => setTsColumn(e.target.value)}>
                {TS_COLUMNS.map((c) => <option key={c.value} value={c.value}>{c.label}</option>)}
              </select>
            </div>
            <button className="wh-filter-btn" onClick={fetchTimeseries} type="button">Load</button>
          </div>
        )}

        {/* History filters */}
        {view === "history" && (
          <div className="wh-filters">
            <div className="wh-filter-group">
              <label className="wh-filter-label">Ticker</label>
              <input className="wh-filter-input" value={histTicker}
                onChange={(e) => setHistTicker(e.target.value.toUpperCase())}
                onKeyDown={(e) => e.key === "Enter" && fetchHistory()}
                placeholder="e.g. NVDA" />
            </div>
            <button className="wh-filter-btn" onClick={fetchHistory} type="button">Load</button>
          </div>
        )}
      </div>

      {error && <div className="wh-error">{error}</div>}
      {loading && <div className="wh-loading">Loading...</div>}

      {/* ── Timeseries view ── */}
      {view === "timeseries" && !loading && (
        <div className="wh-ts-container">
          {tsData.length === 0 ? (
            <div className="wh-empty">Enter a ticker and click Load to see values across all business dates.</div>
          ) : (
            <>
              <div className="wh-ts-header">
                <span className="wh-ts-ticker">{tsTicker}</span>
                <span className="wh-ts-col">{TS_COLUMNS.find((c) => c.value === tsColumn)?.label ?? tsColumn}</span>
              </div>
              <div className="wh-ts-chart">
                {(() => {
                  const ingestion = tsData.filter((p) => p.version_source === "ingestion" && p.value != null);
                  const review = tsData.filter((p) => p.version_source === "review" && p.value != null);
                  const allVals = tsData.map((p) => p.value).filter((v): v is number => v != null);
                  if (allVals.length === 0) return null;
                  const minV = Math.min(...allVals);
                  const maxV = Math.max(...allVals);
                  const range = maxV - minV || 1;
                  const barH = 120;
                  const barW = Math.max(30, Math.min(60, 600 / Math.max(ingestion.length, 1)));

                  return (
                    <div className="wh-ts-bars">
                      {ingestion.map((p, i) => {
                        const rev = review.find((r) => r.business_date === p.business_date);
                        const iH = ((p.value! - minV) / range) * barH + 4;
                        const rH = rev && rev.value != null ? ((rev.value - minV) / range) * barH + 4 : 0;
                        const changed = rev && rev.value != null && rev.value !== p.value;
                        return (
                          <div key={i} className="wh-ts-bar-group" style={{ width: barW }}>
                            <div className="wh-ts-bar-pair">
                              <div className="wh-ts-bar wh-ts-bar--ingestion" style={{ height: iH }}
                                title={`Ingestion: ${fmt(p.value)}`} />
                              {rH > 0 && (
                                <div className={`wh-ts-bar wh-ts-bar--review${changed ? " wh-ts-bar--changed" : ""}`}
                                  style={{ height: rH }}
                                  title={`Review: ${fmt(rev?.value)}`} />
                              )}
                            </div>
                            <span className="wh-ts-bar-label">{p.business_date.slice(5)}</span>
                          </div>
                        );
                      })}
                    </div>
                  );
                })()}
              </div>
              <div className="wh-ts-legend">
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--ingestion" /> Ingestion</span>
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--review" /> Review</span>
                <span className="wh-ts-legend-item"><span className="wh-ts-dot wh-ts-dot--changed" /> Changed</span>
              </div>
              <table className="wh-table">
                <thead>
                  <tr>
                    <th>Date</th>
                    <th>Ingestion</th>
                    <th>Review</th>
                    <th>Delta</th>
                  </tr>
                </thead>
                <tbody>
                  {(() => {
                    const byDate: Record<string, { ingestion?: number | null; review?: number | null }> = {};
                    for (const p of tsData) {
                      if (!byDate[p.business_date]) byDate[p.business_date] = {};
                      byDate[p.business_date][p.version_source as "ingestion" | "review"] = p.value;
                    }
                    return Object.entries(byDate).sort().map(([d, vals]) => {
                      const delta = pctDelta(vals.ingestion ?? null, vals.review ?? null);
                      return (
                        <tr key={d} className={delta ? "wh-row-review" : ""}>
                          <td>{d}</td>
                          <td className="wh-num">{fmt(vals.ingestion)}</td>
                          <td className="wh-num">{fmt(vals.review)}</td>
                          <td className={`wh-num${delta.startsWith("+") ? " wh-delta-up" : delta.startsWith("-") ? " wh-delta-down" : ""}`}>
                            {delta || "—"}
                          </td>
                        </tr>
                      );
                    });
                  })()}
                </tbody>
              </table>
            </>
          )}
        </div>
      )}

      {/* ── Table views ── */}
      {(view === "securities" || view === "holdings" || view === "changes" || view === "history") && !loading && (
        <div className="wh-table-wrap">
          {rows.length === 0 && histRows.length === 0 && !loading && (
            <div className="wh-empty">{view === "history" ? "Enter a ticker to see its SCD2 version history." : "No data for the selected filters."}</div>
          )}
          {(view === "history" ? histRows : rows).length > 0 && (
            <table className="wh-table">
              <thead>
                <tr>
                  {columns.map((c) => <th key={c}>{c.replace(/_/g, " ")}</th>)}
                  {(view === "securities" || view === "changes") && <th>Actions</th>}
                </tr>
              </thead>
              <tbody>
                {(view === "history" ? histRows : rows).map((row, i) => (
                  <tr key={i}
                    className={`${row.version_source === "review" || row.review_source === "review" ? "wh-row-review" : ""}${row.is_current === false || row.is_current === 0 ? " wh-row-closed" : ""}`}
                    onClick={() => setDetailRow(row)}
                  >
                    {columns.map((c) => (
                      <td key={c} className={NUM_COLS.has(c) ? "wh-num" : ""}>
                        {c === "version_source" || c === "review_source" ? <VersionBadge src={String(row[c] ?? "")} /> : fmt(row[c])}
                      </td>
                    ))}
                    {(view === "securities" || view === "changes") && (
                      <td className="wh-actions">
                        <button className="wh-action-btn" onClick={(e) => { e.stopPropagation(); openTickerTimeseries(String(row.ticker ?? "")); }} title="Time series">&#9679;</button>
                        <button className="wh-action-btn" onClick={(e) => { e.stopPropagation(); openTickerHistory(String(row.ticker ?? "")); }} title="History">&#8986;</button>
                      </td>
                    )}
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}

      {/* ── Detail panel ── */}
      {detailRow && (
        <div className="wh-detail-overlay" onClick={() => setDetailRow(null)}>
          <div className="wh-detail-panel" onClick={(e) => e.stopPropagation()}>
            <div className="wh-detail-header">
              <span className="wh-detail-title">
                {String(detailRow.ticker ?? detailRow.security_identifier ?? "Row")} — {String(detailRow.business_date ?? "")}
              </span>
              <button className="wh-detail-close" onClick={() => setDetailRow(null)}>&times;</button>
            </div>
            <dl className="wh-detail-fields">
              {Object.entries(detailRow).filter(([k]) => !k.startsWith("row_num")).map(([k, v]) => (
                <div key={k} className="wh-detail-field">
                  <dt>{k.replace(/_/g, " ")}</dt>
                  <dd className={NUM_COLS.has(k) ? "wh-num" : ""}>{fmt(v)}</dd>
                </div>
              ))}
            </dl>
          </div>
        </div>
      )}
    </div>
  );
}
