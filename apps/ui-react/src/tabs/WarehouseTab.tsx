import { useCallback, useEffect, useState } from "react";
import { api } from "../api";

type WView = "securities" | "holdings" | "changes" | "timeseries";

const COLUMNS_SECURITIES = [
  "ticker", "cik", "issuer_name", "shares_outstanding_raw",
  "free_float_pct_raw", "investability_factor_raw",
  "free_float_shares", "investable_shares",
  "version_source", "is_current", "approval_state", "business_date",
];
const COLUMNS_HOLDINGS = [
  "security_identifier", "filer_name", "shares_held_raw",
  "reviewed_market_value_raw", "holding_pct_of_outstanding",
  "version_source", "is_current", "business_date",
];
const TIMESERIES_COLUMNS = [
  "shares_outstanding_raw", "free_float_pct_raw", "investability_factor_raw",
  "free_float_shares", "investable_shares", "review_materiality_score",
];

function formatVal(v: unknown): string {
  if (v === null || v === undefined) return "—";
  if (typeof v === "number") return v.toLocaleString(undefined, { maximumFractionDigits: 4 });
  if (typeof v === "boolean") return v ? "Yes" : "No";
  return String(v);
}

export function WarehouseTab({ pipelineCode }: { pipelineCode: string }) {
  const [view, setView] = useState<WView>("securities");
  const [dates, setDates] = useState<Array<{ business_date: string; security_count: number }>>([]);
  const [selectedDate, setSelectedDate] = useState<string>("");
  const [versionFilter, setVersionFilter] = useState<string>("");
  const [tickerFilter, setTickerFilter] = useState<string>("");
  const [rows, setRows] = useState<Array<Record<string, unknown>>>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(false);
  const [tsData, setTsData] = useState<Array<{ business_date: string; version_source: string; value: number | null }>>([]);
  const [tsColumn, setTsColumn] = useState("shares_outstanding_raw");
  const [tsTicker, setTsTicker] = useState("");

  useEffect(() => {
    if (!pipelineCode) return;
    api.getWarehouseDates(pipelineCode).then((d) => {
      setDates(d);
      if (d.length > 0 && !selectedDate) setSelectedDate(d[0].business_date);
    }).catch(() => {});
  }, [pipelineCode]);

  const fetchData = useCallback(async () => {
    if (!pipelineCode || !selectedDate) return;
    setLoading(true);
    try {
      if (view === "securities") {
        const res = await api.getWarehouseSecurities({
          pipeline_code: pipelineCode,
          business_date: selectedDate,
          version_source: versionFilter,
          ticker: tickerFilter,
          limit: 500,
        });
        setRows(res.rows);
        setTotal(res.total);
      } else if (view === "holdings") {
        const res = await api.getWarehouseHoldings({
          pipeline_code: pipelineCode,
          business_date: selectedDate,
          version_source: versionFilter,
          security_identifier: tickerFilter,
          limit: 500,
        });
        setRows(res.rows);
        setTotal(res.total);
      } else if (view === "changes") {
        const res = await api.getWarehouseChanges({
          pipeline_code: pipelineCode,
          business_date: selectedDate || undefined,
          ticker: tickerFilter || undefined,
          limit: 500,
        });
        setRows(res.rows);
        setTotal(res.total);
      }
    } catch {
      setRows([]);
      setTotal(0);
    } finally {
      setLoading(false);
    }
  }, [pipelineCode, selectedDate, view, versionFilter, tickerFilter]);

  useEffect(() => {
    if (view !== "timeseries") fetchData();
  }, [fetchData, view]);

  const fetchTimeseries = useCallback(async () => {
    if (!tsTicker || !pipelineCode) return;
    setLoading(true);
    try {
      const res = await api.getWarehouseTimeseries(tsTicker, pipelineCode, tsColumn);
      setTsData(res.points);
    } catch {
      setTsData([]);
    } finally {
      setLoading(false);
    }
  }, [tsTicker, pipelineCode, tsColumn]);

  const columns = view === "securities" ? COLUMNS_SECURITIES
    : view === "holdings" ? COLUMNS_HOLDINGS
    : view === "changes" ? ["business_date", "ticker", "original_shares", "reviewed_shares", "approval_state", "manual_edit_count", "reviewed_at"]
    : [];

  return (
    <div className="wh-tab">
      <div className="wh-toolbar">
        <div className="wh-view-tabs">
          {(["securities", "holdings", "changes", "timeseries"] as WView[]).map((v) => (
            <button
              key={v}
              className={`wh-view-tab${view === v ? " wh-view-tab--active" : ""}`}
              onClick={() => setView(v)}
              type="button"
            >
              {v === "securities" ? "Securities" : v === "holdings" ? "Holdings" : v === "changes" ? "Changes" : "Time Series"}
            </button>
          ))}
        </div>

        {view !== "timeseries" && (
          <div className="wh-filters">
            <select
              className="wh-filter-select"
              value={selectedDate}
              onChange={(e) => setSelectedDate(e.target.value)}
            >
              {dates.map((d) => (
                <option key={d.business_date} value={d.business_date}>
                  {d.business_date} ({d.security_count} sec)
                </option>
              ))}
            </select>
            <select
              className="wh-filter-select"
              value={versionFilter}
              onChange={(e) => setVersionFilter(e.target.value)}
            >
              <option value="">All versions</option>
              <option value="ingestion">Ingestion only</option>
              <option value="review">Review only</option>
            </select>
            <input
              className="wh-filter-input"
              placeholder={view === "holdings" ? "Filter by security..." : "Filter by ticker..."}
              value={tickerFilter}
              onChange={(e) => setTickerFilter(e.target.value)}
              onKeyDown={(e) => e.key === "Enter" && fetchData()}
            />
            <button className="wh-filter-btn" onClick={fetchData} type="button">
              Search
            </button>
            <span className="wh-filter-count">{total} rows</span>
          </div>
        )}

        {view === "timeseries" && (
          <div className="wh-filters">
            <input
              className="wh-filter-input"
              placeholder="Ticker (e.g. AAPL)"
              value={tsTicker}
              onChange={(e) => setTsTicker(e.target.value.toUpperCase())}
              onKeyDown={(e) => e.key === "Enter" && fetchTimeseries()}
            />
            <select
              className="wh-filter-select"
              value={tsColumn}
              onChange={(e) => setTsColumn(e.target.value)}
            >
              {TIMESERIES_COLUMNS.map((c) => (
                <option key={c} value={c}>{c.replace(/_/g, " ")}</option>
              ))}
            </select>
            <button className="wh-filter-btn" onClick={fetchTimeseries} type="button">
              Load
            </button>
          </div>
        )}
      </div>

      {loading && <div className="wh-loading">Loading...</div>}

      {view === "timeseries" ? (
        <div className="wh-timeseries">
          {tsData.length === 0 && !loading && (
            <div className="wh-empty">Enter a ticker and click Load to see the time series.</div>
          )}
          {tsData.length > 0 && (
            <table className="wh-table">
              <thead>
                <tr>
                  <th>Date</th>
                  <th>Source</th>
                  <th>{tsColumn.replace(/_/g, " ")}</th>
                </tr>
              </thead>
              <tbody>
                {tsData.map((p, i) => (
                  <tr key={i} className={p.version_source === "review" ? "wh-row-review" : ""}>
                    <td>{p.business_date}</td>
                    <td><span className={`wh-badge wh-badge--${p.version_source}`}>{p.version_source}</span></td>
                    <td className="wh-num">{formatVal(p.value)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      ) : (
        <div className="wh-table-wrap">
          {rows.length === 0 && !loading && (
            <div className="wh-empty">No data found for the selected filters.</div>
          )}
          {rows.length > 0 && (
            <table className="wh-table">
              <thead>
                <tr>
                  {columns.map((c) => (
                    <th key={c}>{c.replace(/_/g, " ")}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {rows.map((row, i) => (
                  <tr
                    key={i}
                    className={
                      row.version_source === "review" ? "wh-row-review" :
                      row.review_source === "review" ? "wh-row-review" : ""
                    }
                  >
                    {columns.map((c) => (
                      <td key={c} className={typeof row[c] === "number" ? "wh-num" : ""}>
                        {c === "version_source" || c === "review_source" ? (
                          <span className={`wh-badge wh-badge--${row[c]}`}>{formatVal(row[c])}</span>
                        ) : formatVal(row[c])}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}
    </div>
  );
}
