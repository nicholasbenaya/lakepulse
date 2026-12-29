from __future__ import annotations

import json
from pathlib import Path
import pytest

from lakepulse.cdc import BronzeCdcIngestor, JsonlTopicBroker, atomic_write_json
from lakepulse.oltp import OltpStore
from lakepulse.simulator import run_simulation_wave


def test_transactional_triggers_capture_insert_update_delete() -> None:
    store = OltpStore(":memory:")
    store.insert_order(
        order_id="ord-1",
        event_uid="evt-1",
        user_id="usr-1",
        sku="GV-BALATRO",
        quantity=1,
        unit_price=139000.0,
        currency="IDR",
        status="pending",
    )
    store.update_order_status("ord-1", "paid")
    store.delete_order("ord-1")

    events = store.fetch_cdc_batch(after_lsn=0)
    assert [e.op for e in events] == ["INSERT", "UPDATE", "DELETE"]
    assert [e.lsn_seq for e in events] == [1, 2, 3]

    ins_after = json.loads(events[0].after_json or "{}")
    assert events[0].before_json is None
    assert ins_after["status"] == "pending"

    upd_before = json.loads(events[1].before_json or "{}")
    upd_after = json.loads(events[1].after_json or "{}")
    assert upd_before["status"] == "pending"
    assert upd_after["status"] == "paid"

    del_before = json.loads(events[2].before_json or "{}")
    assert del_before["order_id"] == "ord-1"
    assert events[2].after_json is None
    store.close()


def test_simulator_injects_clean_and_dirty_anomalies() -> None:
    store = OltpStore(":memory:")
    summary = run_simulation_wave(store, num_orders=30, dirty_rate=0.25, seed=7)

    assert summary.orders_inserted == 30
    assert summary.orders_updated == 15
    assert summary.wallet_txs_inserted == 15
    assert summary.dirty_records_injected > 0

    events = store.fetch_cdc_batch(after_lsn=0, limit=200)
    insert_payloads = [
        json.loads(e.after_json)
        for e in events
        if e.table_name == "orders" and e.op == "INSERT" and e.after_json
    ]
    has_negative = any(p["unit_price"] < 0 for p in insert_payloads)
    has_null_fields = any(p["user_id"] is None or p["currency"] is None for p in insert_payloads)
    assert has_negative or has_null_fields
    store.close()


def test_cdc_ingestor_writes_bronze_parquet_and_advances_watermark(tmp_path: Path) -> None:
    store = OltpStore(tmp_path / "oltp.db")
    run_simulation_wave(store, num_orders=20, dirty_rate=0.1, seed=11)

    broker = JsonlTopicBroker(tmp_path / "topics")
    ingestor = BronzeCdcIngestor(
        store=store,
        bronze_dir=tmp_path / "bronze",
        checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
        broker=broker,
    )

    res = ingestor.sync_once()
    assert res.events_read > 20
    assert res.previous_watermark == 0
    assert res.new_watermark == res.events_read
    assert set(res.tables_written) == {"orders", "wallet_ledger"}
    assert ingestor.load_watermark() == res.new_watermark

    orders_df = ingestor.read_bronze_table("orders")
    wallet_df = ingestor.read_bronze_table("wallet_ledger")
    assert orders_df.height + wallet_df.height == res.events_read
    assert (tmp_path / "topics" / "lakepulse.cdc.raw.jsonl").exists()
    store.close()


def test_cdc_ingestor_is_idempotent_across_crash_replay(tmp_path: Path) -> None:
    store = OltpStore(tmp_path / "oltp.db")
    run_simulation_wave(store, num_orders=12, dirty_rate=0.0, seed=3)

    ingestor = BronzeCdcIngestor(
        store=store,
        bronze_dir=tmp_path / "bronze",
        checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
    )

    # Simulate crash after writing Bronze Parquet files but before saving checkpoint.
    first = ingestor.sync_once(commit_checkpoint=False)
    assert first.events_read > 0
    assert ingestor.load_watermark() == 0

    # Replay from watermark=0 and commit normally; deduplicated Bronze count must stay exact.
    replay = ingestor.sync_once(commit_checkpoint=True)
    assert replay.events_read == first.events_read
    assert ingestor.load_watermark() == replay.new_watermark

    total_unique = (
        ingestor.read_bronze_table("orders").height
        + ingestor.read_bronze_table("wallet_ledger").height
    )
    assert total_unique == replay.events_read
    store.close()


def test_incremental_batches_only_process_new_changes(tmp_path: Path) -> None:
    store = OltpStore(tmp_path / "oltp.db")
    ingestor = BronzeCdcIngestor(
        store=store,
        bronze_dir=tmp_path / "bronze",
        checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
    )

    run_simulation_wave(store, num_orders=10, seed=1, wave_prefix="w1")
    b1 = ingestor.sync_once()
    assert b1.events_read > 0

    run_simulation_wave(store, num_orders=8, seed=2, wave_prefix="w2")
    b2 = ingestor.sync_once()
    assert b2.previous_watermark == b1.new_watermark
    assert b2.new_watermark == b1.new_watermark + b2.events_read

    b3 = ingestor.sync_once()
    assert b3.events_read == 0
    assert b3.new_watermark == b2.new_watermark
    store.close()


def test_wallet_update_delete_triggers_and_context_manager() -> None:
    with OltpStore(":memory:") as store:
        store.insert_wallet_tx(
            tx_id="tx-1",
            user_id="usr-1",
            tx_type="purchase",
            amount=100000.0,
            currency="IDR",
            created_at="2026-12-28T09:00:00+00:00",
        )
        with store.conn:
            store.conn.execute("UPDATE wallet_ledger SET amount = 125000.0 WHERE tx_id = 'tx-1'")
            store.conn.execute("DELETE FROM wallet_ledger WHERE tx_id = 'tx-1'")

        events = store.fetch_cdc_batch(after_lsn=0)
        assert [e.op for e in events] == ["INSERT", "UPDATE", "DELETE"]
        assert all(e.table_name == "wallet_ledger" for e in events)
        upd_before = json.loads(events[1].before_json or "{}")
        upd_after = json.loads(events[1].after_json or "{}")
        assert upd_before["amount"] == 100000.0
        assert upd_after["amount"] == 125000.0
        assert events[2].after_json is None


def test_cdc_rejects_path_traversal_and_corrupt_checkpoints(tmp_path: Path) -> None:
    broker = JsonlTopicBroker(tmp_path / "streams")
    with OltpStore(":memory:") as mem_store:
        with pytest.raises(ValueError, match="Invalid topic"):
            BronzeCdcIngestor(
                store=mem_store,
                bronze_dir=tmp_path / "bronze",
                checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
                topic="../escape",
            )

    with OltpStore(tmp_path / "oltp.db") as store:
        store.insert_order(
            order_id="ord-1",
            event_uid="evt-1",
            user_id="usr-1",
            sku="GV-BALATRO",
            quantity=1,
            unit_price=139000.0,
            currency="IDR",
        )
        events = store.fetch_cdc_batch(after_lsn=0)
        with pytest.raises(ValueError, match="Invalid topic"):
            broker.publish("../../escape", events)
        assert not (tmp_path / "escape.jsonl").exists()

        with store.conn:
            store.conn.execute(
                """
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES ('INSERT', 'orders/../../escape', 'ord-bad', NULL, '{}', '2026-12-28T09:00:00Z')
                """
            )
        ingestor = BronzeCdcIngestor(
            store=store,
            bronze_dir=tmp_path / "bronze",
            checkpoint_path=tmp_path / "checkpoints" / "watermark.json",
        )
        with pytest.raises(ValueError, match="Invalid table_name"):
            ingestor.sync_once()
        assert not (tmp_path / "escape").exists()

        ckpt = tmp_path / "checkpoints" / "watermark.json"
        for bad_raw in ("{truncated", "[]", '{"last_lsn_seq": -1}', '{"last_lsn_seq": true}', '{"last_lsn_seq": null}'):
            ckpt.write_text(bad_raw, encoding="utf-8")
            with pytest.raises(ValueError):
                ingestor.load_watermark()

    with pytest.raises(ValueError):
        atomic_write_json(tmp_path / "nan.json", {"bad": float("inf")})
    assert list(tmp_path.rglob("*.tmp")) == []
