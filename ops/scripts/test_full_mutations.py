#!/usr/bin/env python3
"""Test all mutation types + SCD2 verification."""

import random
import sys
import time

import pymssql
import requests

API = "http://localhost:8002"
PC = "security_shareholder"


def h(u):
    return {"Content-Type": "application/json", "X-Dagflow-User": u, "X-Dagflow-Session": f"s-{u}"}


def wait_status(run_id, targets, timeout=120):
    for _ in range(timeout // 3):
        time.sleep(3)
        try:
            st = requests.get(
                f"{API}/workflow/execution-status?run_ids={run_id}&pipeline_code={PC}",
                headers=h("admin"),
            ).json()
            s = st["runs"][0]["status"] if st.get("runs") else "unknown"
            if s in targets:
                return s
        except Exception:
            pass
    return "timeout"


print("=" * 60)
print("FULL MUTATION TEST")
print("=" * 60)

# 1. Launch
print("\n[1] Launching pipeline...")
r = requests.post(
    f"{API}/workflow/load-date/launch",
    headers=h("admin"),
    json={
        "pipeline_code": PC,
        "dataset_code": "security_master",
        "business_date": "2026-04-21",
        "universe_code": "default",
    },
)
if r.status_code != 200:
    print(f"FAILED: {r.status_code} {r.text[:200]}")
    sys.exit(1)
RUN = r.json()["requested_run_id"]
print(f"  Run: {RUN}")

# 2. Wait
print("[2] Waiting for pending_review...")
s = wait_status(RUN, ["pending_review", "failed"])
print(f"  Status: {s}")
if s != "pending_review":
    sys.exit(1)

# 3. Get rows
rows = requests.get(
    f"{API}/review/security_master/rows?run_id={RUN}&limit=200", headers=h("alice")
).json()["rows"]
print(f"\n[3] Review data: {len(rows)} securities")

# 4. CORRECTION: alice edits shares_outstanding on 2 securities
print("\n[4] CORRECTION — alice edits 2 securities")
edited_tickers = []
for row in random.sample(rows, 2):
    new_val = int(float(row["shares_outstanding_raw"]) * 1.03)
    requests.post(
        f"{API}/review/cell-edit",
        headers=h("alice"),
        json={
            "review_table": "review.security_master_daily",
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": "Correction from 10-K",
        },
    )
    edited_tickers.append(row["ticker"])
    print(f"  {row['ticker']}: {row['shares_outstanding_raw']} -> {new_val}")

# 5. CREATION: bob adds a holding
print("\n[5] CREATION — bob adds a holding row")
target_sec = rows[0]
cr = requests.post(
    f"{API}/review/holding/add-row",
    headers=h("bob"),
    json={
        "security_review_row_id": target_sec["review_row_id"],
        "filer_name": "New Test Fund LLC",
        "shares_held_raw": 75000,
        "market_value_raw": 7500000,
    },
)
print(f"  Added holding for {target_sec['ticker']}: status={cr.status_code}")

# 6. DELETION: charlie deletes a holding
print("\n[6] DELETION — charlie deletes a holding row")
hlds = requests.get(
    f"{API}/review/holdings/{target_sec['review_row_id']}?pipeline_code={PC}", headers=h("charlie")
).json()
deleted_id = None
if isinstance(hlds, list) and len(hlds) > 1:
    # find a non-created row to delete
    for hh in hlds:
        rid = hh.get("holding_review_row_id") or hh.get("review_row_id")
        acc = hh.get("accession_number", "")
        if rid and not str(acc).startswith("manual:"):
            deleted_id = rid
            break
    if deleted_id:
        dr = requests.post(
            f"{API}/review/holding/delete-rows",
            headers=h("charlie"),
            json={"row_ids": [deleted_id], "security_review_row_id": target_sec["review_row_id"]},
        )
        print(f"  Deleted holding {deleted_id}: status={dr.status_code}")
    else:
        print("  No non-manual holding found to delete")
else:
    print(f"  Only {len(hlds) if isinstance(hlds, list) else 0} holdings, skipping delete")

# 7. APPROVALS: bob and charlie approve everything (multi-pass for 2-level)
print("\n[7] APPROVALS — bob and charlie approve all pending")
total_approved = 0
for _ in range(4):
    for user in ["bob", "charlie"]:
        try:
            pending = requests.get(
                f"{API}/approvals/pending?run_id={RUN}&pipeline_code={PC}", headers=h(user)
            ).json()
            for p in pending:
                if p["requested_by"] == user or p["approval_status"] != "pending_approval":
                    continue
                if any(d["decided_by"] == user for d in p.get("decisions", [])):
                    continue
                rr = requests.post(
                    f"{API}/approvals/approve?pipeline_code={PC}",
                    headers=h(user),
                    json={"approval_id": p["approval_id"]},
                )
                if rr.status_code == 200:
                    total_approved += 1
        except Exception:
            pass
    time.sleep(1)
print(f"  Total decisions: {total_approved}")

still = requests.get(
    f"{API}/approvals/pending?run_id={RUN}&pipeline_code={PC}", headers=h("admin")
).json()
print(f"  Still pending: {len(still)}")

# 8. VALIDATE & EXPORT
print("\n[8] Validate & Export...")
requests.post(
    f"{API}/workflow/validate-workspace",
    headers=h("admin"),
    json={
        "pipeline_code": PC,
        "business_date": "2026-04-21",
        "run_id": RUN,
        "universe_code": "default",
    },
)
print("  Waiting for export (up to 3 min)...")
s = wait_status(RUN, ["exported", "failed"], timeout=180)
print(f"  Final status: {s}")

# 9. VERIFY WAREHOUSE
print("\n" + "=" * 60)
print("WAREHOUSE VERIFICATION")
print("=" * 60)

conn = pymssql.connect(
    server="localhost",
    port=1433,
    user="sa",
    password="Dagflow1!Strong",
    database="dagflow_warehouse",
    as_dict=True,
)
cur = conn.cursor()

print("\n--- Securities ---")
cur.execute(
    "SELECT version_source, is_current, COUNT(*) AS cnt FROM security_shareholder.securities "
    "GROUP BY version_source, is_current ORDER BY version_source, is_current"
)
for r in cur.fetchall():
    print(f"  {r['version_source']:12s}  current={str(r['is_current']):5s}  count={r['cnt']}")

print("\n--- Holdings ---")
cur.execute(
    "SELECT version_source, is_current, COUNT(*) AS cnt FROM security_shareholder.holdings "
    "GROUP BY version_source, is_current ORDER BY version_source, is_current"
)
for r in cur.fetchall():
    print(f"  {r['version_source']:12s}  current={str(r['is_current']):5s}  count={r['cnt']}")

print("\n--- Edited securities (ingestion closed + review added) ---")
cur.execute("""
    SELECT ticker, version_source, is_current, shares_outstanding_raw, manual_edit_count
    FROM security_shareholder.securities
    WHERE version_source = 'review' OR (version_source = 'ingestion' AND is_current = 0)
    ORDER BY ticker, version_source
""")
for r in cur.fetchall():
    print(
        f"  {r['ticker']:6s}  {r['version_source']:12s}  current={str(r['is_current']):5s}"
        f"  shares={r['shares_outstanding_raw']}  edits={r['manual_edit_count']}"
    )

print("\n--- Changed holdings (review rows) ---")
cur.execute("""
    SELECT security_identifier, filer_name, version_source, is_current, is_deleted, shares_held_raw
    FROM security_shareholder.holdings
    WHERE version_source = 'review'
    ORDER BY security_identifier, filer_name
""")
review_hlds = cur.fetchall()
if review_hlds:
    for r in review_hlds:
        print(
            f"  {r['security_identifier']:8s}  {(r['filer_name'] or '')[:25]:25s}"
            f"  deleted={r['is_deleted']}  shares={r['shares_held_raw']}"
        )
else:
    print("  (none)")

print("\n--- Closed holding ingestion rows ---")
cur.execute(
    "SELECT COUNT(*) AS cnt FROM security_shareholder.holdings "
    "WHERE version_source = 'ingestion' AND is_current = 0"
)
r = cur.fetchone()
print(f"  {r['cnt']} ingestion holdings closed")

print("\n--- Summary ---")
cur.execute(
    "SELECT COUNT(*) AS t, SUM(CASE WHEN is_current=1 THEN 1 ELSE 0 END) AS c "
    "FROM security_shareholder.securities"
)
r = cur.fetchone()
print(f"  Securities: {r['t']} total, {r['c']} current")
cur.execute(
    "SELECT COUNT(*) AS t, SUM(CASE WHEN is_current=1 THEN 1 ELSE 0 END) AS c "
    "FROM security_shareholder.holdings"
)
r = cur.fetchone()
print(f"  Holdings:   {r['t']} total, {r['c']} current")

conn.close()
print("\nDone.")
