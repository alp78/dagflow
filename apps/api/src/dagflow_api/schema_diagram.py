from __future__ import annotations

import graphviz
from dagflow_dagster.workflow_config import load_config
from sqlalchemy import create_engine, inspect

from dagflow_api.config import get_settings

SCHEMA_COLORS = {
    "raw": {"header": "#2d4a6b", "bg": "#1e2d3d"},
    "marts": {"header": "#2d6b4a", "bg": "#1e3d2d"},
    "review": {"header": "#6b4a2d", "bg": "#3d2d1e"},
    "export": {"header": "#4a2d6b", "bg": "#2d1e3d"},
    "staging": {"header": "#4a4a5c", "bg": "#2a2a34"},
    "control": {"header": "#3a5c5c", "bg": "#1e3434"},
}
DEFAULT_SCHEMA_COLOR = {"header": "#3a3a4a", "bg": "#232730"}

TEXT = "#dfe3eb"
TEXT_DIM = "#8891a0"
PK_COLOR = "#e8a23e"
FK_COLOR = "#a77bf5"
IDX_COLOR = "#4f8ff7"
BORDER = "#3e4452"
BG = "#1a1d24"
PANEL_BG = "#232730"
EDGE_FK = "#a77bf5"
EDGE_FLOW = "#4f6880"
NN_COLOR = "#6b7280"


def _collect_workflow_tables(pipeline_code: str) -> dict[str, list[str]]:
    cfg = load_config()
    schema_tables: dict[str, list[str]] = {}
    for wf in cfg.get("workflows", []):
        if wf["name"] != pipeline_code:
            continue
        all_qualified: list[str] = []
        for ds in wf.get("datasets", []):
            all_qualified.extend(ds.get("raw_tables", []))
            if ds.get("mart_table"):
                all_qualified.append(ds["mart_table"])
            if ds.get("review_table"):
                all_qualified.append(ds["review_table"])
            all_qualified.extend(ds.get("export_tables", []))
        all_qualified.extend(wf.get("extra_workspace_relations", []))
        for q in all_qualified:
            parts = q.split(".", 1)
            schema = parts[0] if len(parts) > 1 else "public"
            name = parts[1] if len(parts) > 1 else parts[0]
            schema_tables.setdefault(schema, []).append(name)
        break
    return schema_tables


def _dataset_flow_edges(pipeline_code: str) -> list[tuple[str, str, str]]:
    cfg = load_config()
    edges: list[tuple[str, str, str]] = []
    for wf in cfg.get("workflows", []):
        if wf["name"] != pipeline_code:
            continue
        for ds in wf.get("datasets", []):
            mart = ds.get("mart_table")
            review = ds.get("review_table")
            for raw in ds.get("raw_tables", []):
                if mart:
                    edges.append((raw, mart, "loads"))
            if mart and review:
                edges.append((mart, review, "snapshot"))
            for exp in ds.get("export_tables", []):
                if review:
                    edges.append((review, exp, "export"))
        break
    return edges


def _esc(t: str) -> str:
    return t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _short_type(dt: str) -> str:
    m = {
        "character varying": "varchar",
        "timestamp with time zone": "timestamptz",
        "timestamp without time zone": "timestamp",
        "double precision": "float8",
        "boolean": "bool",
        "integer": "int",
        "bigint": "int8",
        "smallint": "int2",
        "USER-DEFINED": "enum",
    }
    return m.get(dt, dt)


def _node_id(schema: str, table: str) -> str:
    return f"{schema}__{table}"


def _build_table_label(
    schema: str,
    table: str,
    columns: list[dict],
    pk_cols: set[str],
    idx_cols: set[str],
    fk_cols: set[str],
) -> str:
    colors = SCHEMA_COLORS.get(schema, DEFAULT_SCHEMA_COLOR)
    header_bg = colors["header"]

    rows = []
    for col in columns:
        name = col["name"]
        dtype = _short_type(col["type"])
        nullable = col["nullable"]

        badges = []
        if name in pk_cols:
            badges.append(f'<font color="{PK_COLOR}">PK</font>')
        if name in fk_cols:
            badges.append(f'<font color="{FK_COLOR}">FK</font>')
        if name in idx_cols and name not in pk_cols:
            badges.append(f'<font color="{IDX_COLOR}">IX</font>')

        badge_str = " ".join(badges)
        if badge_str:
            badge_str = f'<td align="left" width="36">{badge_str}</td>'
        else:
            badge_str = '<td align="left" width="36"></td>'

        nn = "" if nullable else f' <font color="{NN_COLOR}">NN</font>'
        type_cell = f'<font color="{TEXT_DIM}">{_esc(dtype)}{nn}</font>'

        rows.append(
            f"<tr>"
            f"{badge_str}"
            f'<td align="left"><font color="{TEXT}">{_esc(name)}</font></td>'
            f'<td align="right">{type_cell}</td>'
            f"</tr>"
        )

    if not rows:
        rows.append(f'<tr><td colspan="3"><font color="{TEXT_DIM}"><i>empty</i></font></td></tr>')

    col_rows = "\n".join(rows)
    qualified = f"{schema}.{table}"

    return f"""<
<table border="0" cellborder="0" cellspacing="0" cellpadding="3" bgcolor="{PANEL_BG}">
  <tr><td colspan="3" bgcolor="{header_bg}" align="left" cellpadding="6"><font color="{TEXT}" point-size="12"><b>  {_esc(qualified)}  </b></font></td></tr>
  <hr/>
  {col_rows}
</table>
>"""  # noqa: E501  Graphviz label markup, one table row per line


def generate_schema_svg(pipeline_code: str) -> str:
    schema_tables = _collect_workflow_tables(pipeline_code)
    if not schema_tables:
        return _empty_svg()

    settings = get_settings()
    workflow_urls = dict(
        entry.strip().split("=", 1)
        for entry in settings.workflow_direct_database_urls.split(";")
        if "=" in entry
    )
    direct_url = workflow_urls.get(pipeline_code, settings.control_direct_database_url)
    sa_url = direct_url.replace("postgresql://", "postgresql+psycopg2://", 1)
    engine = create_engine(sa_url)
    insp = inspect(engine)

    table_meta: dict[str, dict] = {}
    all_pk_cols: dict[str, set[str]] = {}
    all_idx_cols: dict[str, set[str]] = {}
    all_fk_info: list[dict] = []

    for schema, tables in schema_tables.items():
        existing = set(insp.get_table_names(schema=schema))
        for table in tables:
            if table not in existing:
                continue
            key = f"{schema}.{table}"
            cols = insp.get_columns(table, schema=schema)
            table_meta[key] = {
                "schema": schema,
                "table": table,
                "columns": [
                    {"name": c["name"], "type": str(c["type"]), "nullable": c.get("nullable", True)}
                    for c in cols
                ],
            }

            pk = insp.get_pk_constraint(table, schema=schema)
            all_pk_cols[key] = set(pk.get("constrained_columns", []))

            indexes = insp.get_indexes(table, schema=schema)
            idx_set: set[str] = set()
            for idx in indexes:
                for col_name in idx.get("column_names", []):
                    if col_name:
                        idx_set.add(col_name)
            all_idx_cols[key] = idx_set

            fks = insp.get_foreign_keys(table, schema=schema)
            for fk in fks:
                ref_schema = fk.get("referred_schema") or "public"
                ref_table = fk.get("referred_table", "")
                ref_key = f"{ref_schema}.{ref_table}"
                for src_col, dst_col in zip(
                    fk.get("constrained_columns", []),
                    fk.get("referred_columns", []),
                    strict=True,
                ):
                    all_fk_info.append(
                        {
                            "from": key,
                            "from_col": src_col,
                            "to": ref_key,
                            "to_col": dst_col,
                        }
                    )

    engine.dispose()

    if not table_meta:
        return _empty_svg()

    fk_cols_per_table: dict[str, set[str]] = {}
    for link in all_fk_info:
        fk_cols_per_table.setdefault(link["from"], set()).add(link["from_col"])

    dot = graphviz.Digraph(format="svg", engine="dot")
    dot.attr(
        bgcolor=BG,
        rankdir="LR",
        fontname="Helvetica, Arial, sans-serif",
        fontsize="11",
        fontcolor=TEXT,
        pad="0.5",
        nodesep="0.8",
        ranksep="1.5",
        splines="ortho",
    )
    dot.attr(
        "node",
        shape="plaintext",
        fontname="Consolas, Monaco, monospace",
        fontsize="10",
        fontcolor=TEXT,
    )
    dot.attr(
        "edge",
        fontname="Helvetica, Arial, sans-serif",
        fontsize="9",
        fontcolor=TEXT_DIM,
    )

    schemas_used: dict[str, list[str]] = {}
    for key, meta in table_meta.items():
        schemas_used.setdefault(meta["schema"], []).append(key)

    for schema, keys in schemas_used.items():
        colors = SCHEMA_COLORS.get(schema, DEFAULT_SCHEMA_COLOR)
        with dot.subgraph(name=f"cluster_{schema}") as sub:
            sub.attr(
                label=f"  {schema}  ",
                style="rounded",
                color=BORDER,
                fontcolor=TEXT_DIM,
                fontsize="13",
                fontname="Helvetica, Arial, sans-serif",
                bgcolor=colors["bg"],
                penwidth="1.5",
                margin="16",
            )
            for key in keys:
                meta = table_meta[key]
                label = _build_table_label(
                    meta["schema"],
                    meta["table"],
                    meta["columns"],
                    all_pk_cols.get(key, set()),
                    all_idx_cols.get(key, set()),
                    fk_cols_per_table.get(key, set()),
                )
                sub.node(_node_id(meta["schema"], meta["table"]), label=label)

    for link in all_fk_info:
        if link["from"] in table_meta and link["to"] in table_meta:
            from_meta = table_meta[link["from"]]
            to_meta = table_meta[link["to"]]
            dot.edge(
                _node_id(from_meta["schema"], from_meta["table"]),
                _node_id(to_meta["schema"], to_meta["table"]),
                label=f"  {link['from_col']}  ",
                color=EDGE_FK,
                fontcolor=FK_COLOR,
                style="solid",
                arrowhead="crowodot",
                arrowtail="teetee",
                dir="both",
                penwidth="1.5",
            )

    flow_edges = _dataset_flow_edges(pipeline_code)
    for src, dst, label in flow_edges:
        if src in table_meta and dst in table_meta:
            src_m = table_meta[src]
            dst_m = table_meta[dst]
            dot.edge(
                _node_id(src_m["schema"], src_m["table"]),
                _node_id(dst_m["schema"], dst_m["table"]),
                label=f"  {label}  ",
                color=EDGE_FLOW,
                fontcolor=TEXT_DIM,
                style="dashed",
                arrowhead="vee",
                penwidth="1.0",
            )

    return dot.pipe(format="svg").decode("utf-8")


def _empty_svg() -> str:
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" width="400" height="60">'
        f'<text x="20" y="35" fill="{TEXT_DIM}" font-family="sans-serif" font-size="14">'
        "No tables found for this workflow."
        "</text></svg>"
    )
