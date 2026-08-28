#!/usr/bin/env python3
"""Generate a demo warehouse with PLANTED, documented defects.

This exists so the audit can be judged: every defect injected here is ground
truth, so you can measure what Sentinel actually caught rather than taking the
agent's word for it.

    python scripts/seed_demo_data.py --out ./data --scale 1

`--scale 10` produces roughly 2M rows if you want to demonstrate that runtime is
bounded by warehouse pushdown, not by row count.
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

SEED = 20260828
COUNTRIES = ["US", "GB", "DE", "FR", "IN", "JP", "BR", "CA", "AU", "NL"]
STATUSES = ["pending", "paid", "shipped", "delivered", "refunded", "cancelled"]
CHANNELS = ["web", "ios", "android", "partner"]

DEFECTS: list[dict] = []


def defect(table: str, column: str, kind: str, detail: str, rows: int) -> None:
    DEFECTS.append({"table": table, "column": column, "kind": kind, "detail": detail, "rows": rows})


def build(out: Path, scale: int) -> None:
    rnd = random.Random(SEED)
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(":memory:")

    n_customers = 20_000 * scale
    n_orders = 120_000 * scale
    n_events = 200_000 * scale

    now = datetime(2026, 8, 28, tzinfo=timezone.utc)

    # ---------------------------------------------------------- customers --
    bad_emails = max(1, int(n_customers * 0.021))
    null_countries = max(1, int(n_customers * 0.035))
    dup_ids = max(1, int(n_customers * 0.004))

    customers = []
    for i in range(n_customers):
        cid = i + 1
        email = f"user{cid}@example.com"
        country = rnd.choice(COUNTRIES)
        customers.append(
            {
                "customer_id": cid,
                "email": email,
                "country_code": country,
                "signup_date": (now - timedelta(days=rnd.randint(1, 1400))).date().isoformat(),
                "lifetime_value": round(rnd.lognormvariate(4.2, 1.0), 2),
                "is_active": rnd.random() > 0.18,
            }
        )

    # DEFECT 1: malformed emails from a broken import job
    for c in rnd.sample(customers, bad_emails):
        c["email"] = rnd.choice([f"user{c['customer_id']}_at_example.com", "n/a", "", "NULL", "  "])
    defect("customers", "email", "regex", "Malformed email addresses from a broken CSV import", bad_emails)

    # DEFECT 2: country_code nulls where a partner feed omitted the field
    for c in rnd.sample(customers, null_countries):
        c["country_code"] = None
    defect("customers", "country_code", "not_null", "Partner feed omits country_code", null_countries)

    # DEFECT 3: duplicated primary keys from a double-replayed backfill
    for c in rnd.sample(customers, dup_ids):
        customers.append(dict(c))
    defect("customers", "customer_id", "unique", "Backfill replayed, duplicating primary keys", dup_ids)

    # ------------------------------------------------------------- orders --
    neg_amounts = max(1, int(n_orders * 0.008))
    bad_status = max(1, int(n_orders * 0.005))
    orphan_fk = max(1, int(n_orders * 0.012))

    orders = []
    for i in range(n_orders):
        placed = now - timedelta(minutes=rnd.randint(1, 60 * 24 * 500))
        orders.append(
            {
                "order_id": i + 1,
                "customer_id": rnd.randint(1, n_customers),
                "order_status": rnd.choice(STATUSES),
                "channel": rnd.choice(CHANNELS),
                "total_amount": round(rnd.lognormvariate(3.4, 0.9), 2),
                "discount_pct": round(rnd.uniform(0, 40), 2),
                "placed_at": placed.isoformat(sep=" ", timespec="seconds"),
                "shipping_country": rnd.choice(COUNTRIES),
            }
        )

    # DEFECT 4: negative totals from an unguarded refund path
    for o in rnd.sample(orders, neg_amounts):
        o["total_amount"] = -abs(o["total_amount"])
    defect("orders", "total_amount", "range", "Refunds written as negative totals into the orders fact", neg_amounts)

    # DEFECT 5: status values outside the documented enum
    for o in rnd.sample(orders, bad_status):
        o["order_status"] = rnd.choice(["PAID", "Shipped ", "unknown", "processing"])
    defect("orders", "order_status", "allowed_values", "Casing drift and undocumented statuses", bad_status)

    # DEFECT 6: orphaned customer references
    for o in rnd.sample(orders, orphan_fk):
        o["customer_id"] = n_customers + rnd.randint(1_000, 50_000)
    defect("orders", "customer_id", "referential", "Orders referencing deleted customers", orphan_fk)

    # DEFECT 7: discount percentages above 100
    bad_pct = max(1, int(n_orders * 0.003))
    for o in rnd.sample(orders, bad_pct):
        o["discount_pct"] = round(rnd.uniform(101, 900), 2)
    defect("orders", "discount_pct", "range", "Discount stored as basis points in some rows", bad_pct)

    # ------------------------------------------------------------- events --
    events = []
    for i in range(n_events):
        events.append(
            {
                "event_id": i + 1,
                "customer_id": rnd.randint(1, n_customers),
                "event_type": rnd.choice(["view", "click", "add_to_cart", "checkout", "purchase"]),
                "session_id": f"s{rnd.randint(1, n_events // 3)}",
                "occurred_at": (now - timedelta(minutes=rnd.randint(1, 60 * 24 * 90))).isoformat(sep=" ", timespec="seconds"),
                "revenue": round(max(0.0, rnd.gauss(12, 40)), 2),
            }
        )

    # ------------------------------------------- low-value staging table ---
    staging = [
        {"raw_id": i, "blob": f"payload-{i}", "loaded_at": now.isoformat(sep=" ", timespec="seconds")}
        for i in range(5_000 * scale)
    ]

    # -------------------------------------------------------------- write --
    for name, rows in [
        ("customers", customers),
        ("orders", orders),
        ("web_events", events),
        ("stg_raw_ingest", staging),
    ]:
        con.register("tmp_rows", _as_arrow(rows))
        target = out / f"{name}.parquet"
        con.execute(f"COPY (SELECT * FROM tmp_rows) TO '{target}' (FORMAT PARQUET)")
        con.unregister("tmp_rows")
        print(f"  {name:16s} {len(rows):>9,} rows -> {target.name}")

    manifest = out / "GROUND_TRUTH.json"
    manifest.write_text(json.dumps({"seed": SEED, "scale": scale, "defects": DEFECTS}, indent=2))
    print(f"\nPlanted {len(DEFECTS)} defect classes. Ground truth -> {manifest}")


def _as_arrow(rows: list[dict]):
    import pyarrow as pa

    cols = {k: [r.get(k) for r in rows] for k in rows[0]}
    return pa.table(cols)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="./data", help="output directory")
    ap.add_argument("--scale", type=int, default=1, help="row-count multiplier")
    args = ap.parse_args()
    print(f"Generating demo warehouse (scale={args.scale}) into {args.out}/ ...")
    build(Path(args.out), args.scale)


if __name__ == "__main__":
    main()
