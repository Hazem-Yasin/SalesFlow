"""Transform: type-cast, clean, deduplicate and validate. Bad rows are returned, never silently dropped."""
from __future__ import annotations

import pandas as pd

REQUIRED = ["sale_id", "sale_date", "customer_id", "product_id"]


def transform(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (clean, rejects). `rejects` has columns: sale_id, reason, raw."""
    if raw.empty:
        return raw.copy(), pd.DataFrame(columns=["sale_id", "reason", "raw"])

    df = raw.copy()
    for col in df.columns:
        df[col] = df[col].astype(str).str.strip()

    df["_raw"] = df.apply(lambda r: r.drop("_raw", errors="ignore").to_json(), axis=1)
    reasons = pd.Series("", index=df.index)

    def flag(mask: pd.Series, why: str) -> None:
        nonlocal reasons
        reasons = reasons.where(~mask | (reasons != ""), why)

    for col in REQUIRED:
        flag(df[col] == "", f"missing {col}")

    df["_date"] = pd.to_datetime(df["sale_date"], errors="coerce")
    flag(df["_date"].isna() & (reasons == ""), "invalid sale_date")

    df["_qty"] = pd.to_numeric(df["quantity"], errors="coerce")
    flag((df["_qty"].isna() | (df["_qty"] <= 0) | (df["_qty"] % 1 != 0)) & (reasons == ""), "invalid quantity")

    df["_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    flag((df["_price"].isna() | (df["_price"] < 0)) & (reasons == ""), "invalid unit_price")

    df["_upd"] = pd.to_datetime(df["updated_at"], errors="coerce")
    flag(df["_upd"].isna() & (reasons == ""), "invalid updated_at")

    bad = reasons != ""
    rejects = pd.DataFrame({"sale_id": df.loc[bad, "sale_id"], "reason": reasons[bad], "raw": df.loc[bad, "_raw"]})

    good = df.loc[~bad].copy()
    good["customer_name"] = good["customer_name"].str.title()
    good["region"] = good["region"].str.title().replace("", "Unknown")
    good["category"] = good["category"].str.title().replace("", "Uncategorized")
    good["product_name"] = good["product_name"].str.title()

    # Deduplicate on the business key, keeping the most recently updated version.
    good = good.sort_values("_upd").drop_duplicates("sale_id", keep="last")

    clean = pd.DataFrame({
        "sale_id": good["sale_id"],
        "sale_date": good["_date"].dt.strftime("%Y-%m-%d"),
        "customer_id": good["customer_id"],
        "customer_name": good["customer_name"],
        "region": good["region"],
        "product_id": good["product_id"],
        "product_name": good["product_name"],
        "category": good["category"],
        "quantity": good["_qty"].astype(int),
        "unit_price": good["_price"].astype(float),
        "revenue": (good["_qty"] * good["_price"]).round(2),
        "updated_at": good["_upd"].dt.strftime("%Y-%m-%dT%H:%M:%S"),
    }).reset_index(drop=True)
    return clean, rejects.reset_index(drop=True)
