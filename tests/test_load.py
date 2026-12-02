from conftest import df, row, scalar
from salesflow.extract import extract_csv
from salesflow.load import get_engine, get_watermark, init_schema
from salesflow.pipeline import run


def test_pipeline_loads_facts_and_dimensions(db_url):
    stats = run(df(row(sale_id="A"), row(sale_id="B", product_id="P2", product_name="gadget")), db_url)
    assert stats["facts_loaded"] == 2
    assert scalar(db_url, "SELECT COUNT(*) FROM fact_sales") == 2
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_product") == 2
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_date") == 1


def test_pipeline_is_idempotent_on_rerun(db_url):
    src = df(row(sale_id="A"), row(sale_id="B"))
    run(src, db_url)
    stats = run(src, db_url)
    assert stats["incremental_rows"] == 0
    assert scalar(db_url, "SELECT COUNT(*) FROM fact_sales") == 2


def test_full_refresh_does_not_duplicate_facts(db_url):
    src = df(row(sale_id="A"))
    run(src, db_url)
    run(src, db_url, full_refresh=True)
    assert scalar(db_url, "SELECT COUNT(*) FROM fact_sales") == 1


def test_incremental_run_only_loads_new_rows_and_advances_watermark(db_url):
    run(df(row(sale_id="A", updated_at="2025-01-01T10:00:00")), db_url)
    stats = run(df(
        row(sale_id="A", updated_at="2025-01-01T10:00:00"),
        row(sale_id="B", updated_at="2025-01-05T10:00:00", sale_date="2025-01-05"),
    ), db_url)
    assert stats["facts_loaded"] == 1
    assert get_watermark(get_engine(db_url)) == "2025-01-05T10:00:00"


def test_changed_source_row_updates_fact_in_place(db_url):
    run(df(row(sale_id="A", quantity="1", updated_at="2025-01-01T10:00:00")), db_url)
    run(df(row(sale_id="A", quantity="7", updated_at="2025-01-02T10:00:00")), db_url)
    assert scalar(db_url, "SELECT COUNT(*) FROM fact_sales") == 1
    assert scalar(db_url, "SELECT quantity FROM fact_sales WHERE sale_id='A'") == 7


def test_scd2_creates_new_version_when_region_changes(db_url):
    run(df(row(sale_id="A", region="cairo", sale_date="2025-01-01", updated_at="2025-01-01T10:00:00")), db_url)
    run(df(row(sale_id="B", region="alexandria", sale_date="2025-02-01", updated_at="2025-02-01T10:00:00")), db_url)
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_customer WHERE customer_id='C1'") == 2
    assert scalar(db_url, "SELECT region FROM dim_customer WHERE customer_id='C1' AND is_current=1") == "Alexandria"
    assert scalar(db_url, "SELECT effective_to FROM dim_customer WHERE customer_id='C1' AND is_current=0") == "2025-02-01"


def test_scd2_fact_points_at_the_version_current_when_loaded(db_url):
    run(df(row(sale_id="A", region="cairo", updated_at="2025-01-01T10:00:00")), db_url)
    run(df(row(sale_id="B", region="giza", sale_date="2025-02-01", updated_at="2025-02-01T10:00:00")), db_url)
    q = "SELECT c.region FROM fact_sales f JOIN dim_customer c USING(customer_key) WHERE f.sale_id='{}'"
    assert (scalar(db_url, q.format("A")), scalar(db_url, q.format("B"))) == ("Cairo", "Giza")


def test_scd2_unchanged_attributes_do_not_create_versions(db_url):
    run(df(row(sale_id="A", updated_at="2025-01-01T10:00:00")), db_url)
    run(df(row(sale_id="B", updated_at="2025-01-02T10:00:00", sale_date="2025-01-02")), db_url)
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_customer") == 1


def test_scd2_multiple_changes_in_one_batch_keep_full_history(db_url):
    run(df(
        row(sale_id="A", region="cairo", sale_date="2025-01-01", updated_at="2025-01-01T10:00:00"),
        row(sale_id="B", region="giza", sale_date="2025-02-01", updated_at="2025-02-01T10:00:00"),
        row(sale_id="C", region="alexandria", sale_date="2025-03-01", updated_at="2025-03-01T10:00:00"),
    ), db_url)
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_customer WHERE customer_id='C1'") == 3
    assert scalar(db_url, "SELECT COUNT(*) FROM dim_customer WHERE customer_id='C1' AND is_current=1") == 1


def test_rejects_are_persisted_with_reason(db_url):
    run(df(row(sale_id="OK"), row(sale_id="BAD", quantity="0")), db_url)
    assert scalar(db_url, "SELECT COUNT(*) FROM etl_rejects") == 1
    assert scalar(db_url, "SELECT reason FROM etl_rejects WHERE sale_id='BAD'") == "invalid quantity"
    assert scalar(db_url, "SELECT COUNT(*) FROM fact_sales") == 1


def test_sample_csv_end_to_end(db_url):
    stats = run(extract_csv("data/sales_sample.csv"), db_url)
    assert stats["facts_loaded"] == 10
    assert stats["rejected"] == 4
    assert scalar(db_url, "SELECT quantity FROM fact_sales WHERE sale_id='S006'") == 5


def test_schema_init_is_repeatable(db_url):
    e = get_engine(db_url)
    init_schema(e)
    init_schema(e)
