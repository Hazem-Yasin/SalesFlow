import pytest

from conftest import df, row
from salesflow.pipeline import filter_incremental
from salesflow.transform import transform


def test_transform_cleans_and_computes_revenue():
    clean, rejects = transform(df(row(customer_name="  ann LEE ", quantity="3", unit_price="12.5")))
    assert rejects.empty
    r = clean.iloc[0]
    assert r.customer_name == "Ann Lee"
    assert r.revenue == 37.5
    assert r.quantity == 3


@pytest.mark.parametrize("field,value,reason", [
    ("sale_id", "", "missing sale_id"),
    ("customer_id", "", "missing customer_id"),
    ("sale_date", "garbage", "invalid sale_date"),
    ("quantity", "0", "invalid quantity"),
    ("quantity", "-1", "invalid quantity"),
    ("quantity", "1.5", "invalid quantity"),
    ("quantity", "abc", "invalid quantity"),
    ("unit_price", "-3", "invalid unit_price"),
    ("updated_at", "nope", "invalid updated_at"),
])
def test_transform_rejects_bad_rows_with_reason(field, value, reason):
    clean, rejects = transform(df(row(**{field: value})))
    assert clean.empty
    assert rejects.iloc[0].reason == reason


def test_transform_dedupes_keeping_latest_version():
    clean, _ = transform(df(
        row(quantity="1", updated_at="2025-01-01T10:00:00"),
        row(quantity="9", updated_at="2025-01-02T10:00:00"),
    ))
    assert len(clean) == 1
    assert clean.iloc[0].quantity == 9


def test_transform_empty_input():
    clean, rejects = transform(df())
    assert clean.empty and rejects.empty


def test_filter_incremental_keeps_only_newer_rows():
    raw = df(row(sale_id="A", updated_at="2025-01-01T10:00:00"), row(sale_id="B", updated_at="2025-01-03T10:00:00"))
    out = filter_incremental(raw, "2025-01-02T00:00:00")
    assert list(out.sale_id) == ["B"]


def test_filter_incremental_without_watermark_returns_all():
    assert len(filter_incremental(df(row(sale_id="A"), row(sale_id="B")), None)) == 2
