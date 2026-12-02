"""Extract: read raw sales records from a CSV file or a REST API."""
from __future__ import annotations

import pandas as pd

RAW_COLUMNS = [
    "sale_id", "sale_date", "customer_id", "customer_name", "region",
    "product_id", "product_name", "category", "quantity", "unit_price", "updated_at",
]


def extract_csv(path: str) -> pd.DataFrame:
    """Read everything as strings so validation (not pandas inference) decides types."""
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def extract_api(url: str, timeout: int = 30) -> pd.DataFrame:
    """Read a JSON array of sale records from a REST endpoint."""
    import requests  # imported lazily so CSV-only runs do not need it

    resp = requests.get(url, timeout=timeout)
    resp.raise_for_status()
    df = pd.DataFrame(resp.json())
    return df.astype(str) if not df.empty else pd.DataFrame(columns=RAW_COLUMNS)
