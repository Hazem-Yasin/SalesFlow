"""Pipeline orchestration + CLI:  python -m salesflow.pipeline --csv data/sales_sample.csv"""
from __future__ import annotations

import argparse
import json

import pandas as pd

from .extract import extract_api, extract_csv
from .load import get_engine, get_watermark, init_schema, load
from .transform import transform


def filter_incremental(raw: pd.DataFrame, watermark: str | None) -> pd.DataFrame:
    """CDC: keep only rows changed after the last successful load."""
    if watermark is None or raw.empty:
        return raw
    upd = pd.to_datetime(raw["updated_at"], errors="coerce")
    # Unparseable timestamps are kept so transform() can reject (and log) them.
    return raw[upd.isna() | (upd > pd.Timestamp(watermark))]


def run(source: pd.DataFrame, db_url: str, full_refresh: bool = False) -> dict:
    engine = get_engine(db_url)
    init_schema(engine)
    wm = None if full_refresh else get_watermark(engine)
    incoming = filter_incremental(source, wm)
    clean, rejects = transform(incoming)
    stats = load(engine, clean, rejects)
    stats.update({"source_rows": int(len(source)), "incremental_rows": int(len(incoming)), "watermark_before": wm})
    return stats


def main() -> None:
    p = argparse.ArgumentParser(description="SalesFlow ETL")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--csv", help="path to a CSV file")
    src.add_argument("--api", help="URL returning a JSON array of sales")
    p.add_argument("--db", default="sqlite:///salesflow.db", help="SQLAlchemy URL")
    p.add_argument("--full-refresh", action="store_true", help="ignore the CDC watermark")
    a = p.parse_args()

    source = extract_csv(a.csv) if a.csv else extract_api(a.api)
    print(json.dumps(run(source, a.db, a.full_refresh), indent=2))


if __name__ == "__main__":
    main()
