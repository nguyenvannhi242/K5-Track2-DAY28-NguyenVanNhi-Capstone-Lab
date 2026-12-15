#!/usr/bin/env python3
"""Load deterministically generated CRM/ERP datasets into Postgres `capstone` database idempotently."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = ROOT / "data" / "generated"


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def build_sql(data_dir: Path, reset: bool = False) -> str:
    accounts = json.loads((data_dir / "accounts.json").read_text(encoding="utf-8"))
    orders = json.loads((data_dir / "orders.json").read_text(encoding="utf-8"))
    credit_requests = json.loads((data_dir / "credit_requests.json").read_text(encoding="utf-8"))

    stmts: list[str] = ["BEGIN;"]
    if reset:
        stmts.append("TRUNCATE TABLE erp.credit_requests, erp.orders, crm.accounts CASCADE;")

    if accounts:
        vals = [
            f"({_sql_str(r['id'])}, {_sql_str(r['display_name'])}, {_sql_str(r['region'])}, "
            f"{_sql_str(r['segment'])}, {_sql_str(r['status'])}, {int(r['credit_vnd'])}, {_sql_str(r['updated_at'])}::timestamptz)"
            for r in accounts
        ]
        stmts.append(
            "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) VALUES\n"
            + ",\n".join(vals)
            + "\nON CONFLICT (id) DO NOTHING;"
        )

    if orders:
        vals = [
            f"({_sql_str(r['id'])}, {_sql_str(r['account_id'])}, {int(r['amount_vnd'])}, "
            f"{_sql_str(r['status'])}, {_sql_str(r['updated_at'])}::timestamptz)"
            for r in orders
        ]
        stmts.append(
            "INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at) VALUES\n"
            + ",\n".join(vals)
            + "\nON CONFLICT (id) DO NOTHING;"
        )

    if credit_requests:
        vals = [
            f"({_sql_str(r['id'])}, {_sql_str(r['account_id'])}, {int(r['requested_vnd'])}, "
            f"{_sql_str(r['reason'])}, {_sql_str(r['status'])}, {_sql_str(r['idempotency_key'])}, "
            f"{_sql_str(r['updated_at'])}::timestamptz)"
            for r in credit_requests
        ]
        stmts.append(
            "INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at) VALUES\n"
            + ",\n".join(vals)
            + "\nON CONFLICT (id) DO NOTHING;"
        )

    stmts.append("COMMIT;")
    stmts.append(
        "SELECT 'accounts' AS tbl, COUNT(*) FROM crm.accounts "
        "UNION ALL SELECT 'orders', COUNT(*) FROM erp.orders "
        "UNION ALL SELECT 'credit_requests', COUNT(*) FROM erp.credit_requests;"
    )
    return "\n".join(stmts) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Load generated JSON data into Postgres.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--container", default="vin-day28-postgres")
    parser.add_argument("--reset", action="store_true", help="Truncate tables before loading")
    args = parser.parse_args()

    sql = build_sql(args.data_dir, reset=args.reset)
    proc = subprocess.run(
        ["docker", "exec", "-i", args.container, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "capstone"],
        input=sql,
        text=True,
        encoding="utf-8",
        capture_output=True,
    )
    if proc.returncode != 0:
        print(proc.stderr, file=sys.stderr)
        return proc.returncode
    print("[load-postgres] Loaded successfully:")
    print(proc.stdout.strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
