-- Kimball star schema (SQLite dialect; types map 1:1 to SQL Server / PostgreSQL).

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key   INTEGER PRIMARY KEY AUTOINCREMENT,   -- surrogate key
    customer_id    TEXT    NOT NULL,                    -- business key
    customer_name  TEXT    NOT NULL,
    region         TEXT    NOT NULL,
    effective_from TEXT    NOT NULL,                    -- SCD Type 2 validity window
    effective_to   TEXT,
    is_current     INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS ix_dim_customer_bk ON dim_customer (customer_id, is_current);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key  INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id   TEXT NOT NULL UNIQUE,
    product_name TEXT NOT NULL,
    category     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key  INTEGER PRIMARY KEY,                       -- yyyymmdd
    full_date TEXT    NOT NULL,
    year      INTEGER NOT NULL,
    quarter   INTEGER NOT NULL,
    month     INTEGER NOT NULL,
    day       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_sales (
    sale_id      TEXT PRIMARY KEY,                       -- natural key => idempotent loads
    customer_key INTEGER NOT NULL REFERENCES dim_customer (customer_key),
    product_key  INTEGER NOT NULL REFERENCES dim_product (product_key),
    date_key     INTEGER NOT NULL REFERENCES dim_date (date_key),
    quantity     INTEGER NOT NULL,
    unit_price   REAL    NOT NULL,
    revenue      REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fact_date ON fact_sales (date_key);

-- CDC watermark: last successfully loaded source timestamp per pipeline.
CREATE TABLE IF NOT EXISTS etl_watermark (
    pipeline    TEXT PRIMARY KEY,
    last_loaded TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_rejects (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    sale_id   TEXT,
    reason    TEXT NOT NULL,
    raw       TEXT,
    logged_at TEXT NOT NULL
);
