-- PostgreSQL 16 OLTP + Transactional CDC Change-Stream Schema

CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    event_uid TEXT NOT NULL,
    user_id TEXT,
    sku TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(12, 2) NOT NULL,
    currency TEXT,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS wallet_ledger (
    tx_id TEXT PRIMARY KEY,
    user_id TEXT,
    tx_type TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cdc_outbox_wal (
    lsn_seq BIGSERIAL PRIMARY KEY,
    op TEXT NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')),
    table_name TEXT NOT NULL,
    record_pk TEXT NOT NULL,
    before_json JSONB,
    after_json JSONB,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION capture_cdc_change() RETURNS TRIGGER AS $$
DECLARE
    pk_val TEXT;
BEGIN
    IF TG_OP = 'INSERT' THEN
        pk_val := COALESCE(to_jsonb(NEW)->>TG_ARGV[0], '');
        INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json)
        VALUES ('INSERT', TG_TABLE_NAME, pk_val, NULL, to_jsonb(NEW));
        RETURN NEW;
    ELSIF TG_OP = 'UPDATE' THEN
        pk_val := COALESCE(to_jsonb(NEW)->>TG_ARGV[0], '');
        INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json)
        VALUES ('UPDATE', TG_TABLE_NAME, pk_val, to_jsonb(OLD), to_jsonb(NEW));
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        pk_val := COALESCE(to_jsonb(OLD)->>TG_ARGV[0], '');
        INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json)
        VALUES ('DELETE', TG_TABLE_NAME, pk_val, to_jsonb(OLD), NULL);
        RETURN OLD;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_orders_cdc ON orders;
CREATE TRIGGER trg_orders_cdc
AFTER INSERT OR UPDATE OR DELETE ON orders
FOR EACH ROW EXECUTE FUNCTION capture_cdc_change('order_id');

DROP TRIGGER IF EXISTS trg_wallet_cdc ON wallet_ledger;
CREATE TRIGGER trg_wallet_cdc
AFTER INSERT OR UPDATE OR DELETE ON wallet_ledger
FOR EACH ROW EXECUTE FUNCTION capture_cdc_change('tx_id');
