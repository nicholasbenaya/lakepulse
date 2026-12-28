# LakePulse

Real-time Change Data Capture (CDC) and Medallion Lakehouse (`Bronze -> Silver -> Gold`) platform powered by Python 3.12, Polars, DuckDB, and Parquet, with transactional OLTP triggers, automated data contracts, and a local WCAG AA quality ledger UI.

## Architecture

1. **OLTP & Trigger CDC (`sql/01_init_cdc.sql`, `lakepulse/oltp.py`, `lakepulse/simulator.py`)**
   - PostgreSQL 16 logical WAL schema + PL/pgSQL `capture_cdc_change()` triggers writing row-level `INSERT` / `UPDATE` / `DELETE` events into `cdc_outbox_wal`.
   - Deterministic SQLite WAL mirror (`OltpStore`) for zero-daemon local execution and CI, paired with `run_simulation_wave()` to inject controlled dirty anomalies (negative prices, missing `user_id`/`currency`, duplicate `event_uid`, delete tombstones).
2. **Watermark-Checkpointed Bronze Ingestion (`lakepulse/cdc.py`)**
   - `BronzeCdcIngestor` reads incremental WAL batches above the persisted `checkpoints/watermark.json` LSN, publishes to `JsonlTopicBroker` (append-only Redpanda/Kafka-compatible JSONL log), and writes immutable Hive-partitioned Parquet batches (`bronze/table=<name>/`).
   - Deduplicates on `lsn_seq` so crash-before-checkpoint replays remain strictly idempotent.
3. **Data Contracts & Medallion Transforms (`lakepulse/contracts.py`, `lakepulse/medallion.py`)**
   - Polars-native validation rules check schema drift, freshness SLA (`max_staleness`), required non-null keys, positive quantities/amounts, and deduplicated `event_uid`s.
   - `MedallionPipeline` folds CDC tombstones/updates by `record_pk`, splits Silver outputs into clean (`orders.parquet`, `wallet_ledger.parquet`) and quarantined (`quarantine_orders.parquet`, `quarantine_wallet_ledger.parquet`) tables, and atomically materializes Gold Parquet tables (`daily_sku_revenue.parquet`, `user_wallet_reconciliation.parquet`, `contract_audit_summary.parquet`).
4. **DuckDB Analytical Views & Quality Ledger UI (`sql/02_medallion_views.sql`, `lakepulse/analytics.py`, `lakepulse/dashboard.py`, `lakepulse/ui/dashboard.html`)**
   - Zero-copy DuckDB views (`v_gold_daily_gmv`, `v_sku_leaderboard`, `v_user_ledger_reconciliation`, `v_quarantine_breakdown`).
   - Local HTTP quality console (`http://127.0.0.1:8080`) with Light/Dark theme support, live lineage counters, contract audit rates, quarantine rule breakdown, filterable reconciliation table, and one-click CDC wave simulation.

## Repository Layout

```text
lakepulse/
  .github/workflows/ci.yml      # GitHub Actions Python 3.12 pytest workflow
  docker-compose.yml            # PostgreSQL 16 (wal_level=logical) + Redpanda broker
  pyproject.toml                # Package metadata and dependencies (polars, duckdb, pytest)
  DESIGN.md                     # Visual tokens, contrast ratios, and layout specification
  sql/
    01_init_cdc.sql             # PostgreSQL 16 OLTP + trigger CDC outbox DDL
    02_medallion_views.sql      # DuckDB analytical views over Silver & Gold Parquet
  lakepulse/
    oltp.py                     # Transactional SQLite WAL store + CDC trigger mirror
    simulator.py                # Seeded e-commerce & wallet simulator with dirty-data injection
    cdc.py                      # Watermark-checkpointed Bronze Parquet ingestor + JSONL broker
    contracts.py                # Schema drift, freshness SLA, and row-level quarantine contracts
    medallion.py                # Idempotent Bronze -> Silver/Quarantine -> Gold Polars pipeline
    analytics.py                # Zero-copy DuckDB SQL view layer
    dashboard.py                # Snapshot collector, demo runner, and stdlib HTTP server
    ui/dashboard.html           # WCAG AA Light/Dark lineage & data quality console
  tests/
    test_m02_1_cdc.py           # CDC triggers, simulator, watermark checkpointing & crash replay
    test_m02_2_medallion.py     # Idempotent Medallion folding, data contracts, schema/freshness, DuckDB
    test_m02_3_dashboard.py     # Snapshot API, live HTTP server, simulation endpoint & UI checks
```

## Quickstart

### 1. Run the Automated Test Suite

```bash
pip install -e ".[dev]"
python -m pytest -v
```

### 2. Launch the Live Quality Ledger UI

Seed a sample CDC wave into `./data` and start the local server:

```bash
python -m lakepulse.dashboard --data-dir ./data --port 8080 --demo
```

Open `http://127.0.0.1:8080` in a browser to inspect lineage counts, contract pass rates, quarantine rule breakdowns, and user wallet reconciliation, or click **Run Sample CDC Wave** to stream an incremental batch.

### 3. Optional Docker Infrastructure (PostgreSQL 16 + Redpanda)

```bash
docker compose up -d
```

This starts PostgreSQL 16 (`localhost:5439`, initialized with `sql/01_init_cdc.sql`) and Redpanda (`localhost:19092`).
