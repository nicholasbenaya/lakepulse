from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Optional


@dataclass(frozen=True)
class CdcEvent:
    lsn_seq: int
    op: str
    table_name: str
    record_pk: str
    before_json: Optional[str]
    after_json: Optional[str]
    captured_at: str


class OltpStore:
    """Transactional OLTP store with trigger-driven CDC change capture.

    Mirrors sql/01_init_cdc.sql using SQLite triggers so local runs and CI tests
    execute deterministically without requiring a running Postgres daemon.
    """

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        try:
            self._init_schema()
        except BaseException:
            self.conn.close()
            raise

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> OltpStore:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            PRAGMA journal_mode = WAL;

            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                event_uid TEXT NOT NULL,
                user_id TEXT,
                sku TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                unit_price REAL NOT NULL,
                currency TEXT,
                status TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS wallet_ledger (
                tx_id TEXT PRIMARY KEY,
                user_id TEXT,
                tx_type TEXT NOT NULL,
                amount REAL NOT NULL,
                currency TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cdc_outbox_wal (
                lsn_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                op TEXT NOT NULL CHECK (op IN ('INSERT', 'UPDATE', 'DELETE')),
                table_name TEXT NOT NULL,
                record_pk TEXT NOT NULL,
                before_json TEXT,
                after_json TEXT,
                captured_at TEXT NOT NULL
            );

            CREATE TRIGGER IF NOT EXISTS trg_orders_insert
            AFTER INSERT ON orders
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'INSERT',
                    'orders',
                    NEW.order_id,
                    NULL,
                    json_object(
                        'order_id', NEW.order_id,
                        'event_uid', NEW.event_uid,
                        'user_id', NEW.user_id,
                        'sku', NEW.sku,
                        'quantity', NEW.quantity,
                        'unit_price', NEW.unit_price,
                        'currency', NEW.currency,
                        'status', NEW.status,
                        'updated_at', NEW.updated_at
                    ),
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;

            CREATE TRIGGER IF NOT EXISTS trg_orders_update
            AFTER UPDATE ON orders
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'UPDATE',
                    'orders',
                    NEW.order_id,
                    json_object(
                        'order_id', OLD.order_id,
                        'event_uid', OLD.event_uid,
                        'user_id', OLD.user_id,
                        'sku', OLD.sku,
                        'quantity', OLD.quantity,
                        'unit_price', OLD.unit_price,
                        'currency', OLD.currency,
                        'status', OLD.status,
                        'updated_at', OLD.updated_at
                    ),
                    json_object(
                        'order_id', NEW.order_id,
                        'event_uid', NEW.event_uid,
                        'user_id', NEW.user_id,
                        'sku', NEW.sku,
                        'quantity', NEW.quantity,
                        'unit_price', NEW.unit_price,
                        'currency', NEW.currency,
                        'status', NEW.status,
                        'updated_at', NEW.updated_at
                    ),
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;

            CREATE TRIGGER IF NOT EXISTS trg_orders_delete
            AFTER DELETE ON orders
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'DELETE',
                    'orders',
                    OLD.order_id,
                    json_object(
                        'order_id', OLD.order_id,
                        'event_uid', OLD.event_uid,
                        'user_id', OLD.user_id,
                        'sku', OLD.sku,
                        'quantity', OLD.quantity,
                        'unit_price', OLD.unit_price,
                        'currency', OLD.currency,
                        'status', OLD.status,
                        'updated_at', OLD.updated_at
                    ),
                    NULL,
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;

            CREATE TRIGGER IF NOT EXISTS trg_wallet_insert
            AFTER INSERT ON wallet_ledger
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'INSERT',
                    'wallet_ledger',
                    NEW.tx_id,
                    NULL,
                    json_object(
                        'tx_id', NEW.tx_id,
                        'user_id', NEW.user_id,
                        'tx_type', NEW.tx_type,
                        'amount', NEW.amount,
                        'currency', NEW.currency,
                        'created_at', NEW.created_at
                    ),
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;

            CREATE TRIGGER IF NOT EXISTS trg_wallet_update
            AFTER UPDATE ON wallet_ledger
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'UPDATE',
                    'wallet_ledger',
                    NEW.tx_id,
                    json_object(
                        'tx_id', OLD.tx_id,
                        'user_id', OLD.user_id,
                        'tx_type', OLD.tx_type,
                        'amount', OLD.amount,
                        'currency', OLD.currency,
                        'created_at', OLD.created_at
                    ),
                    json_object(
                        'tx_id', NEW.tx_id,
                        'user_id', NEW.user_id,
                        'tx_type', NEW.tx_type,
                        'amount', NEW.amount,
                        'currency', NEW.currency,
                        'created_at', NEW.created_at
                    ),
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;

            CREATE TRIGGER IF NOT EXISTS trg_wallet_delete
            AFTER DELETE ON wallet_ledger
            BEGIN
                INSERT INTO cdc_outbox_wal (op, table_name, record_pk, before_json, after_json, captured_at)
                VALUES (
                    'DELETE',
                    'wallet_ledger',
                    OLD.tx_id,
                    json_object(
                        'tx_id', OLD.tx_id,
                        'user_id', OLD.user_id,
                        'tx_type', OLD.tx_type,
                        'amount', OLD.amount,
                        'currency', OLD.currency,
                        'created_at', OLD.created_at
                    ),
                    NULL,
                    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                );
            END;
            """
        )

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    def insert_order(
        self,
        *,
        order_id: str,
        event_uid: str,
        user_id: Optional[str],
        sku: str,
        quantity: int,
        unit_price: float,
        currency: Optional[str],
        status: str = "pending",
        updated_at: Optional[str] = None,
    ) -> None:
        ts = updated_at or self._now_iso()
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO orders (order_id, event_uid, user_id, sku, quantity, unit_price, currency, status, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (order_id, event_uid, user_id, sku, quantity, unit_price, currency, status, ts),
            )

    def update_order_status(self, order_id: str, status: str, updated_at: Optional[str] = None) -> None:
        ts = updated_at or self._now_iso()
        with self.conn:
            self.conn.execute(
                "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?",
                (status, ts, order_id),
            )

    def delete_order(self, order_id: str) -> None:
        with self.conn:
            self.conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))

    def insert_wallet_tx(
        self,
        *,
        tx_id: str,
        user_id: Optional[str],
        tx_type: str,
        amount: float,
        currency: Optional[str] = "IDR",
        created_at: Optional[str] = None,
    ) -> None:
        ts = created_at or self._now_iso()
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO wallet_ledger (tx_id, user_id, tx_type, amount, currency, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (tx_id, user_id, tx_type, amount, currency, ts),
            )

    def fetch_cdc_batch(self, after_lsn: int, limit: int = 500) -> list[CdcEvent]:
        rows = self.conn.execute(
            """
            SELECT lsn_seq, op, table_name, record_pk, before_json, after_json, captured_at
            FROM cdc_outbox_wal
            WHERE lsn_seq > ?
            ORDER BY lsn_seq ASC
            LIMIT ?
            """,
            (after_lsn, limit),
        ).fetchall()
        return [
            CdcEvent(
                lsn_seq=int(r["lsn_seq"]),
                op=str(r["op"]),
                table_name=str(r["table_name"]),
                record_pk=str(r["record_pk"]),
                before_json=r["before_json"],
                after_json=r["after_json"],
                captured_at=str(r["captured_at"]),
            )
            for r in rows
        ]
