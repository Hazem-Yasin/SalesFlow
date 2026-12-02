"""Load: SCD Type 2 customer dimension, dimension upserts, idempotent fact load, CDC watermark."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine

PIPELINE = "sales"
SCHEMA_SQL = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"


def get_engine(url: str) -> Engine:
    return create_engine(url, future=True)


def init_schema(engine: Engine) -> None:
    ddl = SCHEMA_SQL.read_text(encoding="utf-8")
    # Strip -- comments first so semicolons inside comments cannot split a statement.
    ddl = "\n".join(line.split("--", 1)[0] for line in ddl.splitlines())
    with engine.begin() as conn:
        for stmt in [s.strip() for s in ddl.split(";") if s.strip()]:
            conn.execute(text(stmt))


def get_watermark(engine: Engine) -> str | None:
    with engine.connect() as conn:
        row = conn.execute(text("SELECT last_loaded FROM etl_watermark WHERE pipeline=:p"), {"p": PIPELINE}).fetchone()
    return row[0] if row else None


def set_watermark(conn: Connection, value: str) -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    conn.execute(
        text(
            "INSERT INTO etl_watermark (pipeline, last_loaded, updated_at) VALUES (:p, :v, :n) "
            "ON CONFLICT(pipeline) DO UPDATE SET last_loaded=:v, updated_at=:n"
        ),
        {"p": PIPELINE, "v": value, "n": now},
    )


def _date_key(d: str) -> int:
    return int(d.replace("-", ""))


def _upsert_dim_date(conn: Connection, dates: pd.Series) -> None:
    for d in sorted(set(dates)):
        ts = pd.Timestamp(d)
        conn.execute(
            text(
                "INSERT OR IGNORE INTO dim_date (date_key, full_date, year, quarter, month, day) "
                "VALUES (:k, :d, :y, :q, :m, :dd)"
            ),
            {"k": _date_key(d), "d": d, "y": ts.year, "q": ts.quarter, "m": ts.month, "dd": ts.day},
        )


def _upsert_dim_product(conn: Connection, df: pd.DataFrame) -> None:
    for r in df.drop_duplicates("product_id").itertuples():
        conn.execute(
            text(
                "INSERT INTO dim_product (product_id, product_name, category) VALUES (:i, :n, :c) "
                "ON CONFLICT(product_id) DO UPDATE SET product_name=:n, category=:c"
            ),
            {"i": r.product_id, "n": r.product_name, "c": r.category},
        )


def _scd2_customer(conn: Connection, df: pd.DataFrame) -> int:
    """Replay each customer's attribute changes in time order, so a batch containing several
    versions still produces the full history. Returns versions created."""
    created = 0
    for r in df.sort_values(["updated_at", "sale_date"]).itertuples():
        cur = conn.execute(
            text(
                "SELECT customer_key, customer_name, region FROM dim_customer "
                "WHERE customer_id=:c AND is_current=1"
            ),
            {"c": r.customer_id},
        ).fetchone()
        if cur is not None and cur.customer_name == r.customer_name and cur.region == r.region:
            continue
        effective = r.sale_date
        if cur is not None:
            conn.execute(
                text("UPDATE dim_customer SET is_current=0, effective_to=:e WHERE customer_key=:k"),
                {"e": effective, "k": cur.customer_key},
            )
        conn.execute(
            text(
                "INSERT INTO dim_customer (customer_id, customer_name, region, effective_from, is_current) "
                "VALUES (:c, :n, :r, :e, 1)"
            ),
            {"c": r.customer_id, "n": r.customer_name, "r": r.region, "e": effective},
        )
        created += 1
    return created


def load(engine: Engine, clean: pd.DataFrame, rejects: pd.DataFrame) -> dict:
    """Load one batch inside a single transaction; the watermark advances only if everything succeeds."""
    stats = {"facts_loaded": 0, "customer_versions": 0, "rejected": int(len(rejects))}
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    with engine.begin() as conn:
        for r in rejects.itertuples():
            conn.execute(
                text("INSERT INTO etl_rejects (sale_id, reason, raw, logged_at) VALUES (:s, :r, :w, :t)"),
                {"s": r.sale_id, "r": r.reason, "w": r.raw, "t": now},
            )

        if not clean.empty:
            _upsert_dim_date(conn, clean["sale_date"])
            _upsert_dim_product(conn, clean)
            stats["customer_versions"] = _scd2_customer(conn, clean)

            for r in clean.itertuples():
                ck = conn.execute(
                    text("SELECT customer_key FROM dim_customer WHERE customer_id=:c AND is_current=1"),
                    {"c": r.customer_id},
                ).scalar_one()
                pk = conn.execute(
                    text("SELECT product_key FROM dim_product WHERE product_id=:p"), {"p": r.product_id}
                ).scalar_one()
                conn.execute(
                    text(
                        "INSERT INTO fact_sales (sale_id, customer_key, product_key, date_key, quantity, unit_price, revenue) "
                        "VALUES (:s, :ck, :pk, :dk, :q, :u, :rev) "
                        "ON CONFLICT(sale_id) DO UPDATE SET customer_key=:ck, product_key=:pk, date_key=:dk, "
                        "quantity=:q, unit_price=:u, revenue=:rev"
                    ),
                    {"s": r.sale_id, "ck": ck, "pk": pk, "dk": _date_key(r.sale_date), "q": int(r.quantity),
                     "u": float(r.unit_price), "rev": float(r.revenue)},
                )
                stats["facts_loaded"] += 1

            set_watermark(conn, clean["updated_at"].max())
    return stats
