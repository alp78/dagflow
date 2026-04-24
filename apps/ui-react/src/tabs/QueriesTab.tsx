import { useCallback, useEffect, useRef, useState } from "react";
import type {
  WorkbenchColumn,
  WorkbenchQueryResult,
  WorkbenchSchema,
  WorkbenchTable,
} from "@dagflow/shared-types";
import { api } from "../api";
import { highlightSql } from "../sqlHighlight";

const RESULT_PAGE_SIZE = 100;
const HISTORY_MAX = 50;
const HISTORY_KEY = "dagflow.queryHistory";
const UNDO_MAX = 100;

type QueryHistoryEntry = {
  id: string;
  sql: string;
  executedAt: string;
  rowCount: number;
  error: string | null;
};

function persistHistory(entries: QueryHistoryEntry[]): QueryHistoryEntry[] {
  const trimmed = entries.slice(0, HISTORY_MAX);
  localStorage.setItem(HISTORY_KEY, JSON.stringify(trimmed));
  return trimmed;
}

function loadHistory(): QueryHistoryEntry[] {
  try {
    return JSON.parse(localStorage.getItem(HISTORY_KEY) ?? "[]");
  } catch {
    return [];
  }
}

/* ── SQL Editor ── */

function SqlEditor({
  value,
  onChange,
  onRun,
  onUndo,
  onRedo,
  textareaRef,
  cursorRef,
}: {
  value: string;
  onChange: (v: string) => void;
  onRun: () => void;
  onUndo: () => void;
  onRedo: () => void;
  textareaRef: React.RefObject<HTMLTextAreaElement | null>;
  cursorRef: React.MutableRefObject<number>;
}) {
  const preRef = useRef<HTMLPreElement>(null);

  function saveCursor() {
    if (textareaRef.current) {
      cursorRef.current = textareaRef.current.selectionStart;
    }
  }

  function handleKeyDown(e: React.KeyboardEvent<HTMLTextAreaElement>) {
    if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
      e.preventDefault();
      onRun();
      return;
    }
    if ((e.ctrlKey || e.metaKey) && e.key === "z") {
      e.preventDefault();
      onUndo();
      return;
    }
    if ((e.ctrlKey || e.metaKey) && e.key === "y") {
      e.preventDefault();
      onRedo();
      return;
    }
    if (e.key === "Tab") {
      e.preventDefault();
      const ta = e.currentTarget;
      const start = ta.selectionStart;
      const end = ta.selectionEnd;
      const next = value.slice(0, start) + "  " + value.slice(end);
      onChange(next);
      requestAnimationFrame(() => {
        ta.selectionStart = ta.selectionEnd = start + 2;
      });
    }
  }

  function handleScroll(e: React.UIEvent<HTMLTextAreaElement>) {
    if (preRef.current) {
      preRef.current.scrollTop = e.currentTarget.scrollTop;
      preRef.current.scrollLeft = e.currentTarget.scrollLeft;
    }
  }

  function handleDrop(e: React.DragEvent<HTMLTextAreaElement>) {
    const text = e.dataTransfer.getData("text/plain");
    if (!text) return;
    e.preventDefault();
    const ta = e.currentTarget;
    const pos = ta.selectionStart;
    const next = value.slice(0, pos) + text + value.slice(pos);
    onChange(next);
    const newPos = pos + text.length;
    requestAnimationFrame(() => {
      ta.focus();
      ta.selectionStart = ta.selectionEnd = newPos;
      cursorRef.current = newPos;
    });
  }

  const tokens = highlightSql(value + "\n");

  return (
    <div className="qry-editor-wrap">
      <pre className="qry-editor-highlight" ref={preRef} aria-hidden>
        <code>
          {tokens.map((t, i) =>
            t.cls ? <span key={i} className={t.cls}>{t.text}</span> : t.text,
          )}
        </code>
      </pre>
      <textarea
        ref={textareaRef}
        className="qry-editor-textarea"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={handleKeyDown}
        onKeyUp={saveCursor}
        onMouseUp={saveCursor}
        onBlur={saveCursor}
        onScroll={handleScroll}
        onDrop={handleDrop}
        spellCheck={false}
        autoCapitalize="off"
        autoCorrect="off"
        rows={10}
      />
    </div>
  );
}

function exportCsv(columns: string[], rows: unknown[][]) {
  const escape = (v: unknown) => {
    if (v == null) return "";
    const s = String(v);
    return s.includes(",") || s.includes('"') || s.includes("\n")
      ? `"${s.replace(/"/g, '""')}"`
      : s;
  };
  const lines = [
    columns.map(escape).join(","),
    ...rows.map((row) => (row as unknown[]).map(escape).join(",")),
  ];
  const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `query_result_${new Date().toISOString().slice(0, 19).replace(/:/g, "-")}.csv`;
  a.click();
  URL.revokeObjectURL(url);
}

/* ── Results Table ── */

function ResultsTable({
  result,
  offset,
  onPageChange,
}: {
  result: WorkbenchQueryResult;
  offset: number;
  onPageChange: (o: number) => void;
}) {
  const pageRows = result.rows.slice(offset, offset + RESULT_PAGE_SIZE);
  const totalPages = Math.ceil(result.rows.length / RESULT_PAGE_SIZE);
  const currentPage = Math.floor(offset / RESULT_PAGE_SIZE) + 1;

  return (
    <div>
      <div className="qry-result-meta">
        <span>{result.row_count.toLocaleString()} rows</span>
        {result.truncated && (
          <span className="qry-truncated-badge">result capped</span>
        )}
        <span className="qry-exec-time">{result.execution_ms}ms</span>
        <button
          className="ghost-button qry-export-btn"
          onClick={() => exportCsv(result.columns, result.rows)}
          type="button"
        >
          Export CSV
        </button>
      </div>
      <div className="table-wrap qry-result-scroll">
        <table className="ui-table ui-table--dense ui-table--striped qry-result-table">
          <thead>
            <tr>
              {result.columns.map((col) => (
                <th key={col}>{col}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {pageRows.map((row, ri) => (
              <tr key={ri}>
                {(row as unknown[]).map((cell, ci) => (
                  <td key={ci}>
                    {cell == null ? <span className="qry-null">NULL</span> : typeof cell === "object" ? JSON.stringify(cell) : String(cell)}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {totalPages > 1 && (
        <div className="table-pagination">
          <button
            className="ghost-button"
            disabled={offset === 0}
            onClick={() => onPageChange(offset - RESULT_PAGE_SIZE)}
            type="button"
          >
            &lsaquo; Prev
          </button>
          <span className="table-pagination-info">
            Page {currentPage} of {totalPages}
          </span>
          <button
            className="ghost-button"
            disabled={offset + RESULT_PAGE_SIZE >= result.rows.length}
            onClick={() => onPageChange(offset + RESULT_PAGE_SIZE)}
            type="button"
          >
            Next &rsaquo;
          </button>
        </div>
      )}
    </div>
  );
}

/* ── Schema Browser ── */

function SchemaBrowser({
  schemas,
  tables,
  columns,
  expandedSchema,
  expandedTable,
  onSchemaClick,
  onTableClick,
}: {
  schemas: WorkbenchSchema[];
  tables: Record<string, WorkbenchTable[]>;
  columns: Record<string, WorkbenchColumn[]>;
  expandedSchema: string | null;
  expandedTable: string | null;
  onSchemaClick: (s: string) => void;
  onTableClick: (s: string, t: string) => void;
}) {
  return (
    <div className="qry-browser">
      <div className="qry-browser-title">Schemas</div>
      {schemas.map((s) => (
        <div key={s.schema_name}>
          <button
            type="button"
            className={`qry-schema-item${expandedSchema === s.schema_name ? " active" : ""}`}
            onClick={() => onSchemaClick(s.schema_name)}
          >
            <span className="qry-disclosure">{expandedSchema === s.schema_name ? "\u25BE" : "\u25B8"}</span>
            <span>{s.schema_name}</span>
            <span className="qry-item-count">{s.table_count}</span>
          </button>
          {expandedSchema === s.schema_name && tables[s.schema_name] && (
            <div>
              {tables[s.schema_name].map((t) => {
                const key = `${s.schema_name}.${t.table_name}`;
                const qualifiedName = `${s.schema_name}.${t.table_name}`;
                return (
                  <div key={t.table_name}>
                    <button
                      type="button"
                      className={`qry-table-item${expandedTable === key ? " active" : ""}`}
                      onClick={() => onTableClick(s.schema_name, t.table_name)}
                    >
                      <span className="qry-disclosure">{expandedTable === key ? "\u25BE" : "\u25B8"}</span>
                      <span
                        draggable
                        className="qry-grab-token"
                        title={`Drag to insert ${qualifiedName}`}
                        onDragStart={(e) => {
                          e.dataTransfer.setData("text/plain", qualifiedName);
                          e.dataTransfer.effectAllowed = "copy";
                        }}
                        onClick={(e) => e.stopPropagation()}
                      >
                        {t.table_name}
                      </span>
                      <span className="qry-item-count">{t.column_count} cols</span>
                    </button>
                    {expandedTable === key && columns[key] && (
                      <div className="qry-col-list">
                        {columns[key].map((c) => (
                          <span
                            key={c.column_name}
                            className="qry-col-row qry-grab-token"
                            draggable
                            title={`Drag to insert ${c.column_name}`}
                            onDragStart={(e) => {
                              e.dataTransfer.setData("text/plain", c.column_name);
                              e.dataTransfer.effectAllowed = "copy";
                            }}
                          >
                            <span>{c.column_name}</span>
                            <span className="qry-col-type">{c.data_type}</span>
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      ))}
    </div>
  );
}

/* ── Main Tab ── */

export function QueriesTab({ pipelineCode: _pipelineCode }: { pipelineCode?: string } = {}) {
  const [schemas, setSchemas] = useState<WorkbenchSchema[]>([]);
  const [expandedSchema, setExpandedSchema] = useState<string | null>(null);
  const [tables, setTables] = useState<Record<string, WorkbenchTable[]>>({});
  const [expandedTable, setExpandedTable] = useState<string | null>(null);
  const [columns, setColumns] = useState<Record<string, WorkbenchColumn[]>>({});

  const [sql, setSql] = useState("SELECT 1 AS test");
  const undoStack = useRef<string[]>([]);
  const redoStack = useRef<string[]>([]);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const cursorRef = useRef(0);
  const [result, setResult] = useState<WorkbenchQueryResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [resultOffset, setResultOffset] = useState(0);
  const [limit, setLimit] = useState(500);

  const [history, setHistory] = useState<QueryHistoryEntry[]>(loadHistory);
  const [historyOpen, setHistoryOpen] = useState(false);

  const pushUndo = useCallback((prev: string) => {
    undoStack.current = [...undoStack.current.slice(-(UNDO_MAX - 1)), prev];
  }, []);

  const setSqlWithUndo = useCallback((next: string | ((prev: string) => string)) => {
    setSql((prev) => {
      const resolved = typeof next === "function" ? next(prev) : next;
      if (resolved !== prev) {
        pushUndo(prev);
        redoStack.current = [];
      }
      return resolved;
    });
  }, [pushUndo]);

  const handleUndo = useCallback(() => {
    const prev = undoStack.current.pop();
    if (prev !== undefined) {
      setSql((current) => {
        redoStack.current.push(current);
        return prev;
      });
    }
  }, []);

  const handleRedo = useCallback(() => {
    const next = redoStack.current.pop();
    if (next !== undefined) {
      setSql((current) => {
        undoStack.current.push(current);
        return next;
      });
    }
  }, []);

  useEffect(() => {
    let active = true;
    api.listWorkbenchSchemas().then((data) => {
      if (active) setSchemas(data);
    });
    return () => { active = false; };
  }, []);

  async function handleSchemaClick(schemaName: string) {
    setExpandedSchema((prev) => (prev === schemaName ? null : schemaName));
    if (!tables[schemaName]) {
      const rows = await api.listWorkbenchTables(schemaName);
      setTables((prev) => ({ ...prev, [schemaName]: rows }));
    }
  }

  async function handleTableClick(schemaName: string, tableName: string) {
    const key = `${schemaName}.${tableName}`;
    setExpandedTable((prev) => (prev === key ? null : key));
    if (!columns[key]) {
      const cols = await api.listWorkbenchColumns(schemaName, tableName);
      setColumns((prev) => ({ ...prev, [key]: cols }));
    }
  }

  function handleSelectFrom() {
    if (!expandedTable) return;
    setSqlWithUndo(`SELECT *\nFROM ${expandedTable}\nLIMIT 100`);
  }

  async function executeQuery() {
    if (!sql.trim() || loading) return;
    setLoading(true);
    setError(null);
    setResult(null);
    setResultOffset(0);

    const entry: QueryHistoryEntry = {
      id: Date.now().toString(),
      sql,
      executedAt: new Date().toISOString(),
      rowCount: 0,
      error: null,
    };

    try {
      const res = await api.executeWorkbenchQuery(sql, limit);
      setResult(res);
      entry.rowCount = res.row_count;
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Query failed";
      setError(msg);
      entry.error = msg;
    } finally {
      setLoading(false);
      setHistory((prev) => persistHistory([entry, ...prev]));
    }
  }

  function formatTime(iso: string): string {
    const d = new Date(iso);
    return d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  return (
    <div className="qry-layout">
      <SchemaBrowser
        schemas={schemas}
        tables={tables}
        columns={columns}
        expandedSchema={expandedSchema}
        expandedTable={expandedTable}
        onSchemaClick={handleSchemaClick}
        onTableClick={handleTableClick}
      />
      <div className="qry-main">
        <SqlEditor value={sql} onChange={setSqlWithUndo} onRun={executeQuery} onUndo={handleUndo} onRedo={handleRedo} textareaRef={textareaRef} cursorRef={cursorRef} />
        <div className="qry-toolbar">
          <button
            className="primary-button"
            onClick={executeQuery}
            disabled={loading || !sql.trim()}
            type="button"
          >
            {loading ? "Running\u2026" : "Run"}
          </button>
          <button
            className="ghost-button"
            onClick={handleSelectFrom}
            disabled={!expandedTable}
            title={expandedTable ? `SELECT * FROM ${expandedTable} LIMIT 100` : "Expand a table first"}
            type="button"
          >
            SELECT *
            {expandedTable && <span className="qry-select-table-hint">{expandedTable}</span>}
          </button>
          <label className="qry-limit-label">
            Limit
            <select
              className="qry-limit-select"
              value={limit}
              onChange={(e) => setLimit(Number(e.target.value))}
            >
              <option value={100}>100</option>
              <option value={500}>500</option>
              <option value={1000}>1 000</option>
              <option value={2000}>2 000</option>
            </select>
          </label>
          <button
            className="ghost-button"
            onClick={() => { setSqlWithUndo(""); setResult(null); setError(null); }}
            type="button"
          >
            Clear
          </button>
          <span className="qry-shortcut-hint">Ctrl+Enter run &middot; Ctrl+Z undo &middot; Ctrl+Y redo</span>
        </div>

        {error && <div className="qry-status error">{error}</div>}
        {result && (
          <ResultsTable
            result={result}
            offset={resultOffset}
            onPageChange={setResultOffset}
          />
        )}

        {history.length > 0 && (
          <div className="qry-history">
            <div
              className="qry-history-header"
              onClick={() => setHistoryOpen((v) => !v)}
            >
              <span className="qry-browser-title qry-browser-title--flush">
                History ({history.length})
              </span>
              <span>{historyOpen ? "\u25BE" : "\u25B8"}</span>
            </div>
            {historyOpen && (
              <div className="qry-history-list">
                {history.map((h) => (
                  <div
                    key={h.id}
                    className="qry-history-entry"
                    onClick={() => setSqlWithUndo(h.sql)}
                  >
                    <div className="qry-history-sql">{h.sql}</div>
                    <div className="qry-history-meta">
                      {formatTime(h.executedAt)}
                      {h.error
                        ? <span className="qry-status error"> &middot; error</span>
                        : <span> &middot; {h.rowCount} rows</span>}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
