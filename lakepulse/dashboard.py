from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import partial
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any
from urllib.parse import urlparse

import polars as pl

from lakepulse.analytics import MedallionAnalytics
from lakepulse.cdc import (
    BronzeCdcIngestor,
    JsonlTopicBroker,
    atomic_write_json,
    read_checkpoint_json,
    read_watermark_meta,
    resolve_contained_path,
    validate_identifier,
)
from lakepulse.medallion import MedallionPipeline
from lakepulse.oltp import OltpStore
from lakepulse.simulator import run_simulation_wave

UI_HTML_PATH = Path(__file__).resolve().parent / "ui" / "dashboard.html"
MAX_POST_BODY_BYTES = 4096
ALLOWED_LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

REQUIRED_PARQUET_FILES = (
    ("silver", "orders.parquet"),
    ("silver", "wallet_ledger.parquet"),
    ("silver", "quarantine_orders.parquet"),
    ("silver", "quarantine_wallet_ledger.parquet"),
    ("gold", "daily_sku_revenue.parquet"),
    ("gold", "user_wallet_reconciliation.parquet"),
    ("gold", "contract_audit_summary.parquet"),
)


def _count_bronze_table(bronze_dir: Path, table_name: str) -> dict[str, int]:
    validate_identifier(table_name, "table_name")
    part_dir = resolve_contained_path(bronze_dir, f"table={table_name}")
    files = sorted(part_dir.glob("*.parquet")) if part_dir.exists() else []
    if not files:
        return {"files": 0, "events": 0}
    df = pl.read_parquet(files, columns=["lsn_seq"]).unique(subset=["lsn_seq"])
    return {"files": len(files), "events": int(df.height)}


def _read_oltp_counts(db_path: Path) -> dict[str, int] | None:
    if not db_path.exists():
        return None
    conn = sqlite3.connect(str(db_path))
    try:
        orders = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        wallet = conn.execute("SELECT COUNT(*) FROM wallet_ledger").fetchone()[0]
        wal = conn.execute("SELECT COUNT(*) FROM cdc_outbox_wal").fetchone()[0]
        return {
            "orders": int(orders),
            "wallet_ledger": int(wallet),
            "cdc_outbox_wal": int(wal),
        }
    finally:
        conn.close()


def collect_quality_snapshot(data_dir: str | Path) -> dict[str, Any]:
    """Collect a real-time Medallion lineage and DuckDB quality snapshot from disk."""
    root = Path(data_dir)
    missing = [
        f"{layer}/{filename}"
        for layer, filename in REQUIRED_PARQUET_FILES
        if not (root / layer / filename).exists()
    ]
    if len(missing) == len(REQUIRED_PARQUET_FILES):
        return {
            "status": "empty",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_dir": root.name or ".",
            "message": "No Medallion Parquet artifacts found yet. Run a sample CDC wave to populate Bronze, Silver, and Gold layers.",
        }
    if missing:
        raise FileNotFoundError(
            f"Incomplete Medallion artifacts: missing {', '.join(missing)}"
        )

    watermark = read_watermark_meta(root / "checkpoints" / "watermark.json")
    bronze_orders = _count_bronze_table(root / "bronze", "orders")
    bronze_wallet = _count_bronze_table(root / "bronze", "wallet_ledger")
    oltp_counts = _read_oltp_counts(root / "oltp.db")

    with MedallionAnalytics(silver_dir=root / "silver", gold_dir=root / "gold") as analytics:
        contract_audit = analytics.query_dicts(
            "SELECT table_name, valid_records, quarantined_records, total_evaluated, pass_rate "
            "FROM gold_contract_audit_summary ORDER BY table_name ASC"
        )
        quarantine_breakdown = analytics.query_dicts(
            "SELECT table_name, violation_rule, rejected_occurrences "
            "FROM v_quarantine_breakdown"
        )
        sku_leaderboard = analytics.query_dicts(
            "SELECT sku, currency, total_orders, paid_orders, units_sold, "
            "net_paid_revenue, refunded_gmv, avg_paid_order_value, revenue_rank "
            "FROM v_sku_leaderboard"
        )
        reconciliation = analytics.query_dicts(
            "SELECT user_id, currency, order_count, paid_order_total, "
            "wallet_tx_count, wallet_purchase_total, ledger_discrepancy, reconciliation_status "
            "FROM v_user_ledger_reconciliation"
        )

    audit_by_table = {row["table_name"]: row for row in contract_audit}
    orders_audit = audit_by_table.get("orders", {})
    wallet_audit = audit_by_table.get("wallet_ledger", {})
    discrepancy_count = sum(
        1 for row in reconciliation if row.get("reconciliation_status") == "DISCREPANCY"
    )

    return {
        "status": "ready",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "data_dir": root.name or ".",
        "watermark": watermark,
        "lineage": {
            "oltp": oltp_counts,
            "bronze": {
                "orders_events": bronze_orders["events"],
                "wallet_events": bronze_wallet["events"],
                "total_files": bronze_orders["files"] + bronze_wallet["files"],
            },
            "silver": {
                "orders_valid": int(orders_audit.get("valid_records", 0)),
                "orders_quarantined": int(orders_audit.get("quarantined_records", 0)),
                "wallet_valid": int(wallet_audit.get("valid_records", 0)),
                "wallet_quarantined": int(wallet_audit.get("quarantined_records", 0)),
            },
            "gold": {
                "sku_rows": len(sku_leaderboard),
                "reconciliation_users": len(reconciliation),
                "discrepancy_users": discrepancy_count,
            },
        },
        "contract_audit": contract_audit,
        "quarantine_breakdown": quarantine_breakdown,
        "sku_leaderboard": sku_leaderboard,
        "reconciliation": reconciliation,
    }


def run_local_demo(
    data_dir: str | Path,
    *,
    num_orders: int = 40,
    dirty_rate: float = 0.2,
    seed: int | None = None,
) -> dict[str, Any]:
    """Execute one deterministic CDC wave (OLTP -> Bronze -> Silver/Gold) and return the snapshot."""
    root = Path(data_dir)
    checkpoints_dir = root / "checkpoints"
    checkpoints_dir.mkdir(parents=True, exist_ok=True)
    wave_meta_path = checkpoints_dir / "demo_wave.json"

    wave_num = 1
    if wave_meta_path.exists():
        meta = read_checkpoint_json(wave_meta_path)
        raw_wave = meta.get("wave_num", 0)
        if not isinstance(raw_wave, int) or isinstance(raw_wave, bool) or raw_wave < 0:
            raise ValueError("Invalid wave_num in demo_wave.json")
        wave_num = raw_wave + 1

    wave_seed = seed if seed is not None else (41 + wave_num)
    with OltpStore(root / "oltp.db") as store:
        summary = run_simulation_wave(
            store,
            num_orders=num_orders,
            dirty_rate=dirty_rate,
            seed=wave_seed,
            wave_prefix=f"w{wave_num}",
        )
        ingestor = BronzeCdcIngestor(
            store=store,
            bronze_dir=root / "bronze",
            checkpoint_path=checkpoints_dir / "watermark.json",
            broker=JsonlTopicBroker(root / "streams"),
        )
        ingestion = ingestor.sync_once()

    pipeline = MedallionPipeline(
        bronze_dir=root / "bronze",
        silver_dir=root / "silver",
        gold_dir=root / "gold",
    )
    pipeline.run()

    atomic_write_json(wave_meta_path, {"wave_num": wave_num})

    snapshot = collect_quality_snapshot(root)
    snapshot["last_wave"] = {
        "wave_num": wave_num,
        "orders_inserted": summary.orders_inserted,
        "dirty_records_injected": summary.dirty_records_injected,
        "events_ingested": ingestion.events_read,
    }
    return snapshot


class _DashboardState:
    def __init__(self, data_dir: Path, ui_html_path: Path = UI_HTML_PATH) -> None:
        self.data_dir = data_dir
        self.ui_html_path = ui_html_path
        self.lock = threading.Lock()


class DashboardRequestHandler(BaseHTTPRequestHandler):
    """Lightweight HTTP handler serving the LakePulse quality ledger and live JSON APIs."""

    server_version = "LakePulseHTTP/0.1"

    def __init__(
        self,
        *args: Any,
        state: _DashboardState,
        **kwargs: Any,
    ) -> None:
        self.state = state
        super().__init__(*args, **kwargs)

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _sanitize_error(self, exc: Exception) -> str:
        if not isinstance(exc, (FileNotFoundError, ValueError)):
            return "Internal lakehouse snapshot error."
        msg = str(exc)
        for prefix in (
            str(self.state.data_dir.resolve()),
            self.state.data_dir.resolve().as_posix(),
            str(self.state.data_dir),
            self.state.data_dir.as_posix(),
        ):
            if prefix and prefix != ".":
                msg = msg.replace(prefix, "<data_dir>")
        return msg

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html_text: str) -> None:
        body = html_text.encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        )
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/" or path == "/index.html":
            if not self.state.ui_html_path.exists():
                self._send_json(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"status": "error", "error": "Dashboard HTML template not found."},
                )
                return
            self._send_html(self.state.ui_html_path.read_text(encoding="utf-8"))
            return

        if path == "/api/health":
            self._send_json(HTTPStatus.OK, {"status": "ok"})
            return

        if path == "/api/snapshot":
            with self.state.lock:
                try:
                    snapshot = collect_quality_snapshot(self.state.data_dir)
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.INTERNAL_SERVER_ERROR,
                        {"status": "error", "error": self._sanitize_error(exc)},
                    )
                    return
            self._send_json(HTTPStatus.OK, snapshot)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"status": "error", "error": f"Unknown route: {path}"})

    def do_POST(self) -> None:
        fetch_site = self.headers.get("Sec-Fetch-Site", "").strip().lower()
        if fetch_site == "cross-site":
            self._send_json(HTTPStatus.FORBIDDEN, {"status": "error", "error": "Cross-site POST forbidden"})
            return

        origin = self.headers.get("Origin")
        if origin:
            parsed_origin = urlparse(origin)
            bound_host = str(self.server.server_address[0])
            allowed_hosts = ALLOWED_LOCAL_HOSTS | {bound_host}
            if parsed_origin.scheme not in {"http", "https"} or (parsed_origin.hostname or "").lower() not in allowed_hosts:
                self._send_json(HTTPStatus.FORBIDDEN, {"status": "error", "error": "Cross-origin POST forbidden"})
                return

        raw_len = self.headers.get("Content-Length", "0")
        try:
            content_len = int(raw_len)
        except ValueError:
            self._send_json(HTTPStatus.BAD_REQUEST, {"status": "error", "error": "Invalid Content-Length"})
            return
        if content_len < 0:
            self._send_json(HTTPStatus.BAD_REQUEST, {"status": "error", "error": "Invalid Content-Length"})
            return
        if content_len > MAX_POST_BODY_BYTES:
            self._send_json(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                {"status": "error", "error": f"Payload exceeds {MAX_POST_BODY_BYTES} bytes"},
            )
            return
        if content_len > 0:
            self.rfile.read(content_len)

        path = urlparse(self.path).path
        if path == "/api/simulate":
            with self.state.lock:
                try:
                    snapshot = run_local_demo(self.state.data_dir)
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.INTERNAL_SERVER_ERROR,
                        {"status": "error", "error": self._sanitize_error(exc)},
                    )
                    return
            self._send_json(HTTPStatus.OK, snapshot)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"status": "error", "error": f"Unknown route: {path}"})


def create_server(
    data_dir: str | Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
) -> ThreadingHTTPServer:
    state = _DashboardState(Path(data_dir))
    handler = partial(DashboardRequestHandler, state=state)
    return ThreadingHTTPServer((host, port), handler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="LakePulse Lineage & Data Quality Dashboard")
    parser.add_argument("--data-dir", default="data", help="Lakehouse data directory (default: data)")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080)")
    parser.add_argument("--demo", action="store_true", help="Run one initial sample CDC wave before serving")
    args = parser.parse_args(argv)

    data_path = Path(args.data_dir)
    if args.demo:
        run_local_demo(data_path)

    server = create_server(data_path, host=args.host, port=args.port)
    print(f"LakePulse dashboard listening at http://{args.host}:{server.server_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
