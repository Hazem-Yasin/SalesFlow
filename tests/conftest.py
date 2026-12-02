import pandas as pd
import pytest
from sqlalchemy import text

from salesflow.load import get_engine

COLS = ["sale_id", "sale_date", "customer_id", "customer_name", "region", "product_id",
        "product_name", "category", "quantity", "unit_price", "updated_at"]


def row(**kw):
    base = dict(sale_id="S1", sale_date="2025-01-01", customer_id="C1", customer_name="ann lee",
                region="cairo", product_id="P1", product_name="widget", category="tools",
                quantity="2", unit_price="10", updated_at="2025-01-01T10:00:00")
    base.update(kw)
    return base


def df(*rows):
    return pd.DataFrame(list(rows), columns=COLS)


@pytest.fixture
def db_url(tmp_path):
    return f"sqlite:///{tmp_path / 'test.db'}"


def scalar(url, sql, **params):
    with get_engine(url).connect() as c:
        return c.execute(text(sql), params).scalar()
