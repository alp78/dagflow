#!/usr/bin/env python3
"""End-to-end test: 10 business dates through full pipeline with randomized edits.

Copies source files from the existing 2026-04-21 capture to 9 more dates,
runs each through: capture → load → transform → review → edits → approve → export.
Verifies warehouse historization.
"""

import json
import random
import shutil
import time
from pathlib import Path

import requests

API = "http://localhost:8002"
HEADERS = {"Content-Type": "application/json"}
PIPELINE = "security_shareholder"
LANDING = Path("workflows/security_shareholder/source_landing")
SOURCE_DATE = "2026-04-21"
USERS = ["alice", "bob", "charlie"]

SOURCE_PATHS = {
    "sec_company_tickers": "security_master/sec_company_tickers",
    "sec_company_facts": "security_master/sec_company_facts",
    "holdings_13f": "shareholder_holdings/holdings_13f",
    "holdings_13f_filers": "shareholder_holdings/holdings_13f_filers",
}

BUSINESS_DATES = [
    "2026-04-14",
    "2026-04-15",
    "2026-04-16",
    "2026-04-17",
    "2026-04-18",
    "2026-04-21",
    "2026-04-22",
    "2026-04-23",
    "2026-04-24",
    "2026-04-25",
]


def api(method, path, user="test-admin", **kwargs):
    h = {**HEADERS, "X-Dagflow-User": user, "X-Dagflow-Session": f"session-{user}"}
    resp = getattr(requests, method)(f"{API}{path}", headers=h, **kwargs)
    resp.raise_for_status()
    return resp.json()


def copy_source_files():
    """Copy source files from 2026-04-21 to all other dates and register in control DB."""
    import psycopg

    for subpath in SOURCE_PATHS.values():
        src_dir = LANDING / subpath / SOURCE_DATE
        if not src_dir.exists():
            print(f"  WARNING: {src_dir} not found")
            continue
        for bdate in BUSINESS_DATES:
            if bdate == SOURCE_DATE:
                continue
            dst_dir = LANDING / subpath / bdate
            if dst_dir.exists():
                shutil.rmtree(dst_dir)
            shutil.copytree(src_dir, dst_dir)

    # Register source files in control DB for each date
    ctrl_url = "postgresql://postgres:postgres@localhost:5432/dagflow_control"
    with psycopg.connect(ctrl_url, row_factory=psycopg.rows.dict_row) as conn:
        templates = conn.execute(
            "SELECT * FROM control.source_file_registry "
            "WHERE pipeline_code = %s AND business_date = %s",
            (PIPELINE, SOURCE_DATE),
        ).fetchall()

        for tmpl in templates:
            for bdate in BUSINESS_DATES:
                if bdate == SOURCE_DATE:
                    continue
                new_path = tmpl["storage_path"].replace(SOURCE_DATE, bdate)
                meta = tmpl.get("metadata")
                meta_json = json.dumps(meta) if isinstance(meta, dict) else (meta or "{}")
                conn.execute(
                    """INSERT INTO control.source_file_registry
                       (pipeline_code, dataset_code, source_name, business_date,
                        storage_backend, storage_path, object_key, source_url,
                        source_format, capture_mode, content_checksum, row_count,
                        file_size_bytes, metadata)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (pipeline_code, source_name, business_date) DO NOTHING""",
                    (
                        PIPELINE,
                        tmpl.get("dataset_code", ""),
                        tmpl["source_name"],
                        bdate,
                        tmpl.get("storage_backend", "filesystem"),
                        new_path,
                        (tmpl.get("object_key") or "").replace(SOURCE_DATE, bdate),
                        tmpl.get("source_url", ""),
                        tmpl.get("source_format", "csv"),
                        tmpl.get("capture_mode", "full"),
                        tmpl.get("content_checksum", ""),
                        tmpl.get("row_count", 0),
                        tmpl.get("file_size_bytes"),
                        meta_json,
                    ),
                )
        conn.commit()

    print(f"  Copied source files and registered {len(BUSINESS_DATES) - 1} additional dates")


def wait_for_status(run_id, target_statuses, timeout=120):
    """Poll execution status until one of target_statuses or timeout."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            data = api(
                "get", f"/workflow/execution-status?run_ids={run_id}&pipeline_code={PIPELINE}"
            )
            status = data["runs"][0]["status"] if data.get("runs") else "unknown"
            if status in target_statuses or data.get("is_complete"):
                return status
        except Exception:
            pass
        time.sleep(3)
    return "timeout"


def launch_pipeline(bdate):
    """Launch pipeline and return run_id."""
    try:
        result = api(
            "post",
            "/workflow/load-date/launch",
            json={
                "pipeline_code": PIPELINE,
                "dataset_code": "security_master",
                "business_date": bdate,
                "universe_code": "default",
            },
        )
        return result["requested_run_id"]
    except Exception as e:
        print(f"    Launch failed: {e}")
        return None


def get_review_rows():
    """Fetch current review rows."""
    data = api("get", "/review/security_master/rows?limit=200")
    return data.get("rows", [])


def get_holding_rows(security_row_id):
    """Fetch holdings for a security."""
    data = api("get", f"/review/holdings/{security_row_id}?pipeline_code={PIPELINE}")
    return data if isinstance(data, list) else []


def random_edits(bdate_str):
    """Make randomized edits across multiple users."""
    rows = get_review_rows()
    if not rows:
        print(f"    No review rows found for {bdate_str}")
        return 0

    edit_count = 0
    review_table = "review.security_master_daily"

    # User A: correction on shares_outstanding_raw for 2-3 random securities
    user_a = USERS[0]
    sample_size = min(3, len(rows))
    for row in random.sample(rows, sample_size):
        row_id = row.get("review_row_id")
        old_val = row.get("shares_outstanding_raw")
        if old_val is None or row_id is None:
            continue
        new_val = float(old_val) * random.uniform(0.95, 1.05)
        try:
            api(
                "post",
                "/review/cell-edit",
                user=user_a,
                json={
                    "review_table": review_table,
                    "row_id": row_id,
                    "column_name": "shares_outstanding_raw",
                    "new_value": str(int(new_val)),
                    "change_reason": f"Correction for {bdate_str}",
                },
            )
            edit_count += 1
        except Exception as e:
            print(f"    Edit failed (row {row_id}): {e}")

    # User B: recalc on 1-2 edited securities
    user_b = USERS[1]
    for row in random.sample(rows, min(2, len(rows))):
        row_id = row.get("review_row_id")
        if row_id is None:
            continue
        try:
            api("post", "/review/recalculate/security", user=user_b, json={"row_id": row_id})
        except Exception:
            pass

    return edit_count


def approve_all_pending(run_id):
    """Approve all pending approvals for this run."""
    approved = 0
    for user in USERS[1:]:  # bob and charlie approve (not alice who made edits)
        try:
            pending = api(
                "get", f"/approvals/pending?run_id={run_id}&pipeline_code={PIPELINE}", user=user
            )
            for req in pending:
                if req["approval_status"] != "pending_approval":
                    continue
                if req["requested_by"] == user:
                    continue
                try:
                    api(
                        "post",
                        f"/approvals/approve?pipeline_code={PIPELINE}",
                        user=user,
                        json={
                            "approval_id": req["approval_id"],
                        },
                    )
                    approved += 1
                except Exception:
                    pass
        except Exception:
            pass
    return approved


def validate_and_export(bdate, run_id):
    """Validate workspace and wait for export sensor to fire and complete."""
    try:
        api(
            "post",
            "/workflow/validate-workspace",
            json={
                "pipeline_code": PIPELINE,
                "business_date": bdate,
                "run_id": run_id,
                "universe_code": "default",
            },
        )
    except Exception as e:
        print(f"    Validate failed: {e}")
        return False

    # The export is async: sensor detects approval → submits export job → job runs
    # This chain takes 30-90 seconds
    print("    Waiting for export sensor + job (up to 120s)...")
    status = wait_for_status(run_id, ["exported", "failed"], timeout=120)
    return status == "exported"


def reset_workbench():
    """Reset the review workbench for the next date."""
    try:
        api(
            "post",
            "/workflow/reset-workbench",
            json={
                "pipeline_code": PIPELINE,
                "notes": "Reset for next date",
            },
        )
        time.sleep(3)
    except Exception as e:
        print(f"    Reset failed: {e}")


def main():
    print("=" * 60)
    print("10-Day End-to-End Test")
    print("=" * 60)

    print("\n[1] Copying source files...")
    copy_source_files()

    results = []

    print("\n[2] Initial workbench reset...")
    reset_workbench()

    for i, bdate in enumerate(BUSINESS_DATES):
        print(f"\n[{i + 3}] Processing {bdate} ({i + 1}/10)")

        if i > 0:
            print("  Resetting workbench...")
            reset_workbench()
            time.sleep(8)

        print("  Launching pipeline...")
        run_id = launch_pipeline(bdate)
        if not run_id:
            print("  SKIPPED: launch failed")
            continue
        print(f"  Run ID: {run_id}")

        print("  Waiting for pending_review...")
        status = wait_for_status(run_id, ["pending_review", "failed"], timeout=120)
        if status != "pending_review":
            print(f"  FAILED: pipeline ended with status={status}")
            results.append({"date": bdate, "run_id": run_id or "", "edits": 0, "exported": False})
            continue
        print(f"  Status: {status}")

        print("  Making random edits...")
        edit_count = random_edits(bdate)
        print(f"  Made {edit_count} edits")

        if edit_count > 0:
            print("  Approving pending changes (3 passes for multi-level)...")
            total_approved = 0
            for _pass in range(3):
                for _user in USERS[1:]:
                    approved = approve_all_pending(run_id)
                    total_approved += approved
                time.sleep(1)
            print(f"  Approved {total_approved} decisions total")

            # Check if any still pending
            try:
                still_pending = api(
                    "get", f"/approvals/pending?run_id={run_id}&pipeline_code={PIPELINE}"
                )
                if still_pending:
                    print(f"  WARNING: {len(still_pending)} approvals still pending")
            except Exception:
                pass

        print("  Validating & exporting...")
        exported = validate_and_export(bdate, run_id)
        if exported:
            print("  EXPORTED successfully")
        else:
            # Give the sensor one more chance
            print("  Export not detected yet — extra wait...")
            time.sleep(30)
            status = wait_for_status(run_id, ["exported", "failed"], timeout=60)
            if status == "exported":
                print("  EXPORTED (delayed)")
                exported = True
            else:
                print(f"  EXPORT FAILED — final status: {status}")

        results.append({"date": bdate, "run_id": run_id, "edits": edit_count, "exported": exported})

    print("\n" + "=" * 60)
    print("Results Summary")
    print("=" * 60)
    for r in results:
        status = "EXPORTED" if r["exported"] else "NOT EXPORTED"
        print(f"  {r['date']}  edits={r['edits']}  {status}  run={r['run_id'][:8]}")
    exported_count = sum(1 for r in results if r["exported"])
    print(f"\n  {exported_count}/{len(results)} dates exported successfully")

    print("\n" + "=" * 60)
    print("Verifying Warehouse")
    print("=" * 60)
    verify_warehouse()


def verify_warehouse():
    import pymssql

    conn = pymssql.connect(
        server="localhost",
        port=1433,
        user="sa",
        password="Dagflow1!Strong",
        database="dagflow_warehouse",
        as_dict=True,
    )
    cur = conn.cursor()

    print("\n=== Securities by business_date ===")
    cur.execute("""
        SELECT business_date, version_source, is_current, COUNT(*) AS cnt
        FROM security_shareholder.securities
        GROUP BY business_date, version_source, is_current
        ORDER BY business_date, version_source, is_current
    """)
    for r in cur.fetchall():
        print(
            f"  {r['business_date']}  src={r['version_source']:12s}"
            f"  current={r['is_current']}  count={r['cnt']}"
        )

    print("\n=== Holdings by business_date ===")
    cur.execute("""
        SELECT business_date, version_source, COUNT(*) AS cnt
        FROM security_shareholder.holdings
        WHERE is_current = 1
        GROUP BY business_date, version_source
        ORDER BY business_date
    """)
    for r in cur.fetchall():
        print(f"  {r['business_date']}  src={r['version_source']:12s}  count={r['cnt']}")

    print("\n=== SCD2 version history (sample: AAPL) ===")
    cur.execute("""
        SELECT business_date, version_source, shares_outstanding_raw, is_current,
               valid_from, valid_to, run_id
        FROM security_shareholder.securities
        WHERE ticker = 'AAPL'
        ORDER BY business_date, valid_from
    """)
    for r in cur.fetchall():
        print(
            f"  {r['business_date']}  src={r['version_source']:12s}"
            f"  shares={r['shares_outstanding_raw']}  current={r['is_current']}"
            f"  from={r['valid_from']}"
        )

    print("\n=== Total row counts ===")
    cur.execute(
        "SELECT COUNT(*) AS total, SUM(CASE WHEN is_current = 1 THEN 1 ELSE 0 END) "
        "AS current_count FROM security_shareholder.securities"
    )
    r = cur.fetchone()
    print(f"  Securities: {r['total']} total, {r['current_count']} current")

    cur.execute(
        "SELECT COUNT(*) AS total, SUM(CASE WHEN is_current = 1 THEN 1 ELSE 0 END) "
        "AS current_count FROM security_shareholder.holdings"
    )
    r = cur.fetchone()
    print(f"  Holdings: {r['total']} total, {r['current_count']} current")

    conn.close()


if __name__ == "__main__":
    main()
