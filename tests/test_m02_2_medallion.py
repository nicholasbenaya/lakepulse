from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import polars as pl
import pytest

from lakepulse.analytics import MedallionAnalytics
from lakepulse.cdc import BronzeCdcIngestor
from lakepulse.contracts import (
    FreshnessViolationError,
    ORDERS_CONTRACT,
    SchemaDriftError,
    WALLET_LEDGER_CONTRACT,
    validate_freshness,
    validate_schema,
    validate_table,
)
from lakepulse.dashboard import collect_quality_snapshot
from lakepulse.medallion import MedallionPipeline
from lakepulse.oltp import OltpStore
from lakepulse.simulator import run_simulation_wave


def _make_pipeline(tmp_path: Path, *, fail_on_schema_drift: bool = False) -> tuple[OltpStore, BronzeCdcIngestor, MedallionPipeline]:
    store = OltpStore(tmp_path / "oltp.db")
    ingestor = BronzeCdcIngestor(
        store=store,
        bronze_dir=tmp_path / "bronze",
        checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
    )
    pipeline = MedallionPipeline(
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
        fail_on_schema_drift=fail_on_schema_drift,
    )
    return store, ingestor, pipeline


def test_medallion_pipeline_is_strictly_idempotent_across_reruns(tmp_path: Path) -> None:
    store, ingestor, pipeline = _make_pipeline(tmp_path)
    run_simulation_wave(store, num_orders=40, dirty_rate=0.2, seed=42)
    ingestor.sync_once()

    first = pipeline.run(
        max_staleness=timedelta(hours=1),
        reference_time=datetime(2026, 12, 28, 9, 15, 0, tzinfo=timezone.utc),
    )
    silver_orders_1 = pl.read_parquet(tmp_path / "silver" / "orders.parquet")
    quar_orders_1 = pl.read_parquet(tmp_path / "silver" / "quarantine_orders.parquet")
    gold_sku_1 = pl.read_parquet(tmp_path / "gold" / "daily_sku_revenue.parquet")
    gold_recon_1 = pl.read_parquet(tmp_path / "gold" / "user_wallet_reconciliation.parquet")

    second = pipeline.run(
        max_staleness=timedelta(hours=1),
        reference_time=datetime(2026, 12, 28, 9, 15, 0, tzinfo=timezone.utc),
    )
    silver_orders_2 = pl.read_parquet(tmp_path / "silver" / "orders.parquet")
    quar_orders_2 = pl.read_parquet(tmp_path / "silver" / "quarantine_orders.parquet")
    gold_sku_2 = pl.read_parquet(tmp_path / "gold" / "daily_sku_revenue.parquet")
    gold_recon_2 = pl.read_parquet(tmp_path / "gold" / "user_wallet_reconciliation.parquet")

    assert first == second
    assert silver_orders_1.equals(silver_orders_2)
    assert quar_orders_1.equals(quar_orders_2)
    assert gold_sku_1.equals(gold_sku_2)
    assert gold_recon_1.equals(gold_recon_2)
    assert first.silver_metrics["orders"].quarantined_rows > 0
    assert first.silver_metrics["orders"].deleted_tombstones == 3  # idx 13, 26, 39
    store.close()


def test_cdc_folding_applies_updates_and_removes_delete_tombstones(tmp_path: Path) -> None:
    store, ingestor, pipeline = _make_pipeline(tmp_path)
    t0 = "2026-12-28T10:00:00+00:00"
    t1 = "2026-12-28T10:01:00+00:00"
    t2 = "2026-12-28T10:02:00+00:00"

    store.insert_order(
        order_id="ord-keep",
        event_uid="evt-keep",
        user_id="usr-1",
        sku="GV-BALATRO",
        quantity=2,
        unit_price=139000.0,
        currency="IDR",
        status="pending",
        updated_at=t0,
    )
    store.insert_order(
        order_id="ord-del",
        event_uid="evt-del",
        user_id="usr-2",
        sku="GV-FACTORIO",
        quantity=1,
        unit_price=300000.0,
        currency="IDR",
        status="pending",
        updated_at=t0,
    )
    ingestor.sync_once()
    r1 = pipeline.run()
    assert r1.silver_metrics["orders"].valid_rows == 2

    store.update_order_status("ord-keep", "paid", updated_at=t1)
    store.insert_wallet_tx(
        tx_id="tx-keep",
        user_id="usr-1",
        tx_type="purchase",
        amount=278000.0,
        currency="IDR",
        created_at=t1,
    )
    store.delete_order("ord-del")
    ingestor.sync_once()

    r2 = pipeline.run()
    assert r2.silver_metrics["orders"].deleted_tombstones == 1
    silver_orders = pl.read_parquet(tmp_path / "silver" / "orders.parquet")
    assert silver_orders["order_id"].to_list() == ["ord-keep"]
    assert silver_orders["status"].to_list() == ["paid"]
    assert silver_orders["updated_at"].to_list() == [t1]

    gold_sku = pl.read_parquet(tmp_path / "gold" / "daily_sku_revenue.parquet")
    assert gold_sku.height == 1
    assert gold_sku["net_paid_revenue"].item() == 278000.0
    assert gold_sku["units_sold"].item() == 2
    store.close()


def test_dirty_data_contracts_reject_nulls_duplicates_and_negative_prices(tmp_path: Path) -> None:
    store, ingestor, pipeline = _make_pipeline(tmp_path)
    ts = "2026-12-28T11:00:00+00:00"

    # Clean baseline record
    store.insert_order(
        order_id="ord-clean",
        event_uid="evt-shared",
        user_id="usr-10",
        sku="GV-HADES-II",
        quantity=1,
        unit_price=249000.0,
        currency="IDR",
        status="paid",
        updated_at=ts,
    )
    # Dirty 1: null user_id & null currency
    store.insert_order(
        order_id="ord-nulls",
        event_uid="evt-nulls",
        user_id=None,
        sku="GV-HADES-II",
        quantity=1,
        unit_price=249000.0,
        currency=None,
        status="pending",
        updated_at=ts,
    )
    # Dirty 2: duplicate event_uid ("evt-shared"), even if ord-clean is updated afterwards
    store.insert_order(
        order_id="ord-dup",
        event_uid="evt-shared",
        user_id="usr-11",
        sku="GV-HADES-II",
        quantity=1,
        unit_price=249000.0,
        currency="IDR",
        status="pending",
        updated_at=ts,
    )
    store.update_order_status("ord-clean", "paid", updated_at="2026-12-28T11:00:05+00:00")
    # Dirty 3: negative unit_price and zero quantity
    store.insert_order(
        order_id="ord-neg",
        event_uid="evt-neg",
        user_id="usr-12",
        sku="GV-BALATRO",
        quantity=0,
        unit_price=-139000.0,
        currency="IDR",
        status="pending",
        updated_at=ts,
    )
    # Dirty 4: negative wallet ledger amount
    store.insert_wallet_tx(
        tx_id="tx-neg",
        user_id="usr-12",
        tx_type="purchase",
        amount=-50000.0,
        currency="IDR",
        created_at=ts,
    )

    ingestor.sync_once()
    result = pipeline.run()

    silver_orders = pl.read_parquet(tmp_path / "silver" / "orders.parquet")
    quar_orders = pl.read_parquet(tmp_path / "silver" / "quarantine_orders.parquet")
    quar_wallet = pl.read_parquet(tmp_path / "silver" / "quarantine_wallet_ledger.parquet")

    assert silver_orders["order_id"].to_list() == ["ord-clean"]
    assert result.silver_metrics["orders"].quarantined_rows == 3
    assert result.silver_metrics["wallet_ledger"].quarantined_rows == 1

    reasons_by_order = dict(
        zip(quar_orders["order_id"].to_list(), quar_orders["violation_reasons"].to_list())
    )
    assert "null_user_id" in reasons_by_order["ord-nulls"]
    assert "null_currency" in reasons_by_order["ord-nulls"]
    assert reasons_by_order["ord-dup"] == "duplicate_event_uid"
    assert "negative_or_zero_unit_price" in reasons_by_order["ord-neg"]
    assert "negative_or_zero_quantity" in reasons_by_order["ord-neg"]
    assert quar_wallet["violation_reasons"].to_list() == ["negative_or_zero_amount"]
    store.close()


def test_schema_drift_detection_on_dataframes_and_bronze_payloads(tmp_path: Path) -> None:
    # 1. Missing required column & unexpected column on DataFrame contract check
    drifted_df = pl.DataFrame(
        {
            "order_id": ["ord-1"],
            "event_uid": ["evt-1"],
            "unexpected_col": ["rogue"],
        }
    )
    with pytest.raises(SchemaDriftError) as exc_info:
        validate_schema(drifted_df, ORDERS_CONTRACT)
    assert "sku" in exc_info.value.missing_columns
    assert exc_info.value.unexpected_columns == ["unexpected_col"]

    # 2. Type mismatch (unit_price as String instead of Float64)
    wrong_type_df = pl.DataFrame(
        {
            "tx_id": ["tx-1"],
            "user_id": ["usr-1"],
            "tx_type": ["purchase"],
            "amount": ["not_a_float"],
            "currency": ["IDR"],
            "created_at": ["2026-12-28T09:00:00Z"],
        }
    )
    with pytest.raises(SchemaDriftError) as type_exc:
        validate_table(wrong_type_df, WALLET_LEDGER_CONTRACT)
    assert "amount" in type_exc.value.type_mismatches

    # 3. Drifted JSON payload in Bronze CDC stream (quarantined in lenient mode, raised in strict mode)
    store, ingestor, lenient_pipeline = _make_pipeline(tmp_path, fail_on_schema_drift=False)
    with store.conn:
        store.conn.execute(
            """
            INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
            VALUES ('INSERT', 'orders', 'ord-drift', NULL, '{"order_id":"ord-drift","rogue_field":99}', '2026-12-28T09:00:00Z')
            """
        )
    ingestor.sync_once()

    res = lenient_pipeline.run()
    assert res.silver_metrics["orders"].quarantined_rows == 1
    quar = pl.read_parquet(tmp_path / "silver" / "quarantine_orders.parquet")
    assert quar["violation_reasons"].to_list() == ["schema_drift"]

    strict_pipeline = MedallionPipeline(
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
        fail_on_schema_drift=True,
    )
    with pytest.raises(SchemaDriftError):
        strict_pipeline.run()

    # 4. Bronze Parquet file structural drift
    corrupt_bronze = tmp_path / "bronze" / "table=orders" / "batch_999_999.parquet"
    pl.DataFrame({"lsn_seq": [999], "rogue_bronze_col": ["bad"]}).write_parquet(corrupt_bronze)
    with pytest.raises(SchemaDriftError):
        lenient_pipeline.run()
    store.close()


def test_freshness_contract_enforces_max_staleness_sla(tmp_path: Path) -> None:
    df = pl.DataFrame({"updated_at": ["2026-12-28T09:00:00+00:00", "2026-12-28T09:05:00+00:00"]})

    fresh = validate_freshness(
        df,
        "updated_at",
        max_staleness=timedelta(minutes=10),
        reference_time=datetime(2026, 12, 28, 9, 12, 0, tzinfo=timezone.utc),
        table_name="orders",
    )
    assert fresh.is_fresh is True
    assert fresh.staleness_seconds == 420.0

    with pytest.raises(FreshnessViolationError):
        validate_freshness(
            df,
            "updated_at",
            max_staleness=timedelta(minutes=5),
            reference_time=datetime(2026, 12, 28, 9, 30, 0, tzinfo=timezone.utc),
            table_name="orders",
        )

    store, ingestor, pipeline = _make_pipeline(tmp_path)
    run_simulation_wave(store, num_orders=8, dirty_rate=0.0, seed=5)
    ingestor.sync_once()
    with pytest.raises(FreshnessViolationError):
        pipeline.run(
            max_staleness=timedelta(minutes=5),
            reference_time=datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc),
        )
    store.close()


def test_duckdb_analytical_views_query_gold_and_quarantine_layers(tmp_path: Path) -> None:
    store, ingestor, pipeline = _make_pipeline(tmp_path)
    run_simulation_wave(store, num_orders=45, dirty_rate=0.25, seed=19)
    ingestor.sync_once()
    run_res = pipeline.run()

    with MedallionAnalytics(silver_dir=tmp_path / "silver", gold_dir=tmp_path / "gold") as analytics:
        daily_gmv = analytics.query_polars("SELECT * FROM v_gold_daily_gmv")
        leaderboard = analytics.query_polars("SELECT * FROM v_sku_leaderboard")
        recon = analytics.query_polars("SELECT * FROM v_user_ledger_reconciliation")
        quarantine = analytics.query_polars("SELECT * FROM v_quarantine_breakdown")
        audit = analytics.query_dicts("SELECT * FROM gold_contract_audit_summary ORDER BY table_name")

    assert daily_gmv.height == 1
    assert daily_gmv["net_paid_revenue"].item() > 0
    assert daily_gmv["gross_gmv"].item() >= daily_gmv["net_paid_revenue"].item()

    assert leaderboard.height >= 1
    assert leaderboard["revenue_rank"].to_list()[0] == 1
    assert round(float(leaderboard["net_paid_revenue"].sum()), 2) == round(
        float(daily_gmv["net_paid_revenue"].item()), 2
    )

    assert recon.height >= 1
    assert set(recon["reconciliation_status"].to_list()).issubset({"MATCHED", "DISCREPANCY"})

    assert quarantine.height >= 1
    assert int(quarantine["rejected_occurrences"].sum()) >= run_res.silver_metrics["orders"].quarantined_rows

    assert [row["table_name"] for row in audit] == ["orders", "wallet_ledger"]
    assert audit[0]["valid_records"] == run_res.silver_metrics["orders"].valid_rows
    assert audit[0]["quarantined_records"] == run_res.silver_metrics["orders"].quarantined_rows
    store.close()


def test_non_finite_floats_malformed_json_and_invalid_timestamps_are_quarantined(tmp_path: Path) -> None:
    direct_df = pl.DataFrame(
        {
            "order_id": ["o-inf", "o-ninf", "o-nan", "o-badts", "o-ok"],
            "event_uid": ["e-1", "e-2", "e-3", "e-4", "e-5"],
            "user_id": ["u-1", "u-1", "u-1", "u-1", "u-1"],
            "sku": ["GV-BALATRO"] * 5,
            "quantity": [1, 1, 1, 1, 1],
            "unit_price": [float("inf"), float("-inf"), float("nan"), 100.0, 100.0],
            "currency": ["IDR"] * 5,
            "status": ["paid"] * 5,
            "updated_at": [
                "2026-12-28T10:00:00Z",
                "2026-12-28T10:00:00Z",
                "2026-12-28T10:00:00Z",
                "not-an-iso-timestamp",
                "2026-12-28T10:00:00Z",
            ],
        }
    )
    direct_res = validate_table(direct_df, ORDERS_CONTRACT)
    assert direct_res.valid_df["order_id"].to_list() == ["o-ok"]
    reasons = dict(
        zip(
            direct_res.quarantine_df["order_id"].to_list(),
            direct_res.quarantine_df["violation_reasons"].to_list(),
        )
    )
    assert reasons["o-inf"] == "negative_or_zero_unit_price"
    assert reasons["o-ninf"] == "negative_or_zero_unit_price"
    assert reasons["o-nan"] == "negative_or_zero_unit_price"
    assert reasons["o-badts"] == "invalid_updated_at"

    store, ingestor, pipeline = _make_pipeline(tmp_path)
    try:
        with store.conn:
            store.conn.executemany(
                """
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES ('INSERT', 'orders', ?, NULL, ?, '2026-12-28T23:30:00Z')
                """,
                [
                    (
                        "ord-inf-json",
                        '{"order_id":"ord-inf-json","event_uid":"e-inf","user_id":"u-1","sku":"GV-BALATRO",'
                        '"quantity":1,"unit_price":Infinity,"currency":"IDR","status":"paid","updated_at":"2026-12-28T10:00:00Z"}',
                    ),
                    ("ord-corrupt", "{not-valid-json"),
                    ("ord-array", "[1, 2, 3]"),
                    (
                        "ord-bad-ts",
                        '{"order_id":"ord-bad-ts","event_uid":"e-ts","user_id":"u-1","sku":"GV-BALATRO",'
                        '"quantity":1,"unit_price":139000.0,"currency":"IDR","status":"paid","updated_at":"99/99/9999"}',
                    ),
                    (
                        "ord-tz-offset",
                        '{"order_id":"ord-tz-offset","event_uid":"e-tz","user_id":"u-1","sku":"GV-BALATRO",'
                        '"quantity":1,"unit_price":139000.0,"currency":"IDR","status":"paid","updated_at":"2026-12-28T23:30:00-05:00"}',
                    ),
                ],
            )
        ingestor.sync_once()
        res = pipeline.run()
        assert res.silver_metrics["orders"].valid_rows == 1
        assert res.silver_metrics["orders"].quarantined_rows == 4

        gold_sku = pl.read_parquet(tmp_path / "gold" / "daily_sku_revenue.parquet")
        assert gold_sku["event_date"].to_list() == ["2026-12-29"]

        snap = collect_quality_snapshot(tmp_path)
        encoded = json.dumps(snap, allow_nan=False)
        assert "Infinity" not in encoded
        assert list(tmp_path.rglob("*.tmp")) == []
    finally:
        store.close()


def test_empty_medallion_freshness_utc_and_duckdb_init_closes_on_error(tmp_path: Path) -> None:
    db_file = tmp_path / "leaked_check.duckdb"
    with pytest.raises(FileNotFoundError):
        MedallionAnalytics(
            silver_dir=tmp_path / "missing_silver",
            gold_dir=tmp_path / "missing_gold",
            db_path=db_file,
        )
    if db_file.exists():
        db_file.unlink()

    pipeline = MedallionPipeline(
        bronze_dir=tmp_path / "bronze",
        silver_dir=tmp_path / "silver",
        gold_dir=tmp_path / "gold",
    )
    empty_res = pipeline.run()
    assert empty_res.gold_row_counts == {
        "daily_sku_revenue": 0,
        "user_wallet_reconciliation": 0,
        "contract_audit_summary": 2,
    }
    snap = collect_quality_snapshot(tmp_path)
    assert snap["status"] == "ready"
    assert snap["lineage"]["silver"]["orders_valid"] == 0

    with pytest.raises(FreshnessViolationError) as exc_info:
        pipeline.run(max_staleness=timedelta(minutes=5))
    assert exc_info.value.reference_time.tzinfo == timezone.utc
