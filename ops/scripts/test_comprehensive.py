#!/usr/bin/env python3
"""Comprehensive test: 3 users, 10 changes each, all mutation types, cross-approvals."""

import random
import sys
import time

import pymssql
import requests

API = "http://localhost:8002"
PC = "security_shareholder"
USERS = ["alice", "bob", "charlie"]


def h(u):
    return {"Content-Type": "application/json", "X-Dagflow-User": u, "X-Dagflow-Session": f"s-{u}"}


def api_post(path, user, payload):
    r = requests.post(f"{API}{path}", headers=h(user), json=payload)
    return r.status_code, r.json() if r.status_code < 500 else {}


def api_get(path, user="admin"):
    r = requests.get(f"{API}{path}", headers=h(user))
    return r.json() if r.status_code == 200 else []


def wait_status(run_id, targets, timeout=180):
    for _ in range(timeout // 3):
        time.sleep(3)
        try:
            st = api_get(f"/workflow/execution-status?run_ids={run_id}&pipeline_code={PC}")
            s = st["runs"][0]["status"] if st.get("runs") else "unknown"
            if s in targets:
                return s
        except Exception:
            pass
    return "timeout"


def approve_all(run_id):
    total = 0
    for _ in range(5):
        for user in USERS:
            pending = api_get(f"/approvals/pending?run_id={run_id}&pipeline_code={PC}", user)
            if not isinstance(pending, list):
                continue
            for p in pending:
                if p["requested_by"] == user:
                    continue
                if p["approval_status"] != "pending_approval":
                    continue
                if any(d["decided_by"] == user for d in p.get("decisions", [])):
                    continue
                code, _ = api_post(
                    f"/approvals/approve?pipeline_code={PC}",
                    user,
                    {"approval_id": p["approval_id"]},
                )
                if code == 200:
                    total += 1
        time.sleep(0.5)
    return total


# ── Wipe ──
print("Wiping warehouse...")
conn = pymssql.connect(
    server="localhost",
    port=1433,
    user="sa",
    password="Dagflow1!Strong",
    database="dagflow_warehouse",
)
cur = conn.cursor()
cur.execute("TRUNCATE TABLE security_shareholder.securities")
cur.execute("TRUNCATE TABLE security_shareholder.holdings")
conn.commit()
conn.close()

print("Resetting workbench...")
api_post("/workflow/reset-workbench", "admin", {"pipeline_code": PC})
time.sleep(8)

# ── Launch ──
print("\n" + "=" * 60)
print("LAUNCHING PIPELINE")
print("=" * 60)
code, result = api_post(
    "/workflow/load-date/launch",
    "admin",
    {
        "pipeline_code": PC,
        "dataset_code": "security_master",
        "business_date": "2026-04-21",
        "universe_code": "default",
    },
)
if code != 200:
    print(f"Launch failed: {code} {result}")
    sys.exit(1)
RUN = result["requested_run_id"]
print(f"Run: {RUN}")

s = wait_status(RUN, ["pending_review", "failed"])
print(f"Status: {s}")
if s != "pending_review":
    sys.exit(1)

# ── Get data ──
rows = api_get(f"/review/security_master/rows?run_id={RUN}&limit=200")["rows"]
print(f"Securities: {len(rows)}")

# ── 30 MUTATIONS (10 per user, mixed types) ──
print("\n" + "=" * 60)
print("MUTATIONS — 10 per user, 30 total")
print("=" * 60)

mutations = []
review_table = "review.security_master_daily"

# Alice: 5 corrections + 3 supersessions + 2 holdings creations
print("\n--- Alice: 5 corrections, 3 supersessions, 2 holding creations ---")
alice_targets = random.sample(rows, 8)
for i, row in enumerate(alice_targets[:5]):
    new_val = int(float(row["shares_outstanding_raw"]) * random.uniform(0.97, 1.03))
    code, _ = api_post(
        "/review/cell-edit",
        "alice",
        {
            "review_table": review_table,
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": f"Correction #{i + 1}",
        },
    )
    mutations.append(("correction", "alice", row["ticker"], code))
    print(f"  correction {row['ticker']}: {code}")

for i, row in enumerate(alice_targets[5:8]):
    new_val = int(float(row["shares_outstanding_raw"]) * random.uniform(1.05, 1.15))
    code, _ = api_post(
        "/review/cell-edit",
        "alice",
        {
            "review_table": review_table,
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": f"Supersession #{i + 1} from annual report",
        },
    )
    mutations.append(("supersession", "alice", row["ticker"], code))
    print(f"  supersession {row['ticker']}: {code}")

for i in range(2):
    target = random.choice(rows)
    code, _ = api_post(
        "/review/holding/add-row",
        "alice",
        {
            "security_review_row_id": target["review_row_id"],
            "filer_name": f"Alice Fund {i + 1} LLC",
            "shares_held_raw": random.randint(10000, 100000),
            "market_value_raw": random.randint(1000000, 10000000),
        },
    )
    mutations.append(("creation", "alice", target["ticker"], code))
    print(f"  creation holding for {target['ticker']}: {code}")

# Bob: 4 corrections + 3 supersessions + 3 holding creations
print("\n--- Bob: 4 corrections, 3 supersessions, 3 holding creations ---")
bob_targets = random.sample(
    [
        r
        for r in rows
        if r["ticker"] not in [m[2] for m in mutations if m[0] in ("correction", "supersession")]
    ],
    min(7, len(rows) - 8),
)
for i, row in enumerate(bob_targets[:4]):
    new_val = int(float(row["shares_outstanding_raw"]) * random.uniform(0.95, 1.05))
    code, _ = api_post(
        "/review/cell-edit",
        "bob",
        {
            "review_table": review_table,
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": f"Bob correction #{i + 1}",
        },
    )
    mutations.append(("correction", "bob", row["ticker"], code))
    print(f"  correction {row['ticker']}: {code}")

for i, row in enumerate(bob_targets[4:7]):
    new_val = int(float(row["shares_outstanding_raw"]) * random.uniform(0.85, 0.95))
    code, _ = api_post(
        "/review/cell-edit",
        "bob",
        {
            "review_table": review_table,
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": f"Bob supersession #{i + 1}",
        },
    )
    mutations.append(("supersession", "bob", row["ticker"], code))
    print(f"  supersession {row['ticker']}: {code}")

for i in range(3):
    target = random.choice(rows)
    code, _ = api_post(
        "/review/holding/add-row",
        "bob",
        {
            "security_review_row_id": target["review_row_id"],
            "filer_name": f"Bob Capital {i + 1}",
            "shares_held_raw": random.randint(5000, 50000),
            "market_value_raw": random.randint(500000, 5000000),
        },
    )
    mutations.append(("creation", "bob", target["ticker"], code))
    print(f"  creation holding for {target['ticker']}: {code}")

# Charlie: 5 corrections + 5 holding creations
print("\n--- Charlie: 5 corrections, 5 holding creations ---")
charlie_targets = random.sample(
    [
        r
        for r in rows
        if r["ticker"] not in [m[2] for m in mutations if m[0] in ("correction", "supersession")]
    ],
    min(5, len(rows) - 15),
)
for i, row in enumerate(charlie_targets[:5]):
    new_val = int(float(row["shares_outstanding_raw"]) * random.uniform(0.98, 1.02))
    code, _ = api_post(
        "/review/cell-edit",
        "charlie",
        {
            "review_table": review_table,
            "row_id": row["review_row_id"],
            "column_name": "shares_outstanding_raw",
            "new_value": str(new_val),
            "change_reason": f"Charlie correction #{i + 1}",
        },
    )
    mutations.append(("correction", "charlie", row["ticker"], code))
    print(f"  correction {row['ticker']}: {code}")

for i in range(5):
    target = random.choice(rows)
    code, _ = api_post(
        "/review/holding/add-row",
        "charlie",
        {
            "security_review_row_id": target["review_row_id"],
            "filer_name": f"Charlie Investments {i + 1}",
            "shares_held_raw": random.randint(1000, 20000),
            "market_value_raw": random.randint(100000, 2000000),
        },
    )
    mutations.append(("creation", "charlie", target["ticker"], code))
    print(f"  creation holding for {target['ticker']}: {code}")

# Summary
ok = sum(1 for m in mutations if m[3] == 200)
print(f"\nMutation summary: {ok}/{len(mutations)} succeeded")
by_type = {}
for m in mutations:
    by_type.setdefault(m[0], []).append(m)
for t, ms in by_type.items():
    ok_t = sum(1 for m in ms if m[3] == 200)
    print(f"  {t}: {ok_t}/{len(ms)}")

# ── CROSS-APPROVALS ──
print("\n" + "=" * 60)
print("CROSS-APPROVALS")
print("=" * 60)
total_approved = approve_all(RUN)
print(f"Total approval decisions: {total_approved}")

still = api_get(f"/approvals/pending?run_id={RUN}&pipeline_code={PC}")
pending_count = len(still) if isinstance(still, list) else 0
print(f"Still pending: {pending_count}")

# ── VALIDATE & EXPORT ──
print("\n" + "=" * 60)
print("VALIDATE & EXPORT")
print("=" * 60)
api_post(
    "/workflow/validate-workspace",
    "admin",
    {"pipeline_code": PC, "business_date": "2026-04-21", "run_id": RUN, "universe_code": "default"},
)
print("Waiting for export (up to 3 min)...")
s = wait_status(RUN, ["exported", "failed"], timeout=180)
print(f"Final status: {s}")

# ── WAREHOUSE VERIFICATION ──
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

print("\n--- Edited securities detail ---")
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

print("\n--- Holdings review rows ---")
cur.execute("""
    SELECT security_identifier, filer_name, version_source, shares_held_raw, is_deleted
    FROM security_shareholder.holdings WHERE version_source = 'review'
    ORDER BY security_identifier, filer_name
""")
review_h = cur.fetchall()
print(f"  {len(review_h)} review holding rows")
for r in review_h[:10]:
    print(
        f"  {(r['security_identifier'] or ''):8s}  {(r['filer_name'] or '')[:30]:30s}"
        f"  shares={r['shares_held_raw']}  deleted={r['is_deleted']}"
    )
if len(review_h) > 10:
    print(f"  ... and {len(review_h) - 10} more")

print("\n--- Totals ---")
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
