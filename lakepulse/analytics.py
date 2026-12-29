from __future__ import annotations

from pathlib import Path
import duckdb
import polars as pl

DEFAULT_VIEWS_SQL = Path(__file__).resolve().parent.parent / "sql" / "02_medallion_views.sql"


class MedallionAnalytics:
    """Zero-copy DuckDB analytical SQL view layer over Silver, Quarantine, and Gold Parquet files."""

    def __init__(
        self,
        *,
        silver_dir: str | Path,
        gold_dir: str | Path,
        db_path: str | Path = ":memory:",
        views_sql_path: str | Path = DEFAULT_VIEWS_SQL,
    ) -> None:
        self.silver_dir = Path(silver_dir)
        self.gold_dir = Path(gold_dir)
        self.views_sql_path = Path(views_sql_path)
        self.conn = duckdb.connect(str(db_path))
        try:
            self.refresh_views()
        except BaseException:
            self.conn.close()
            raise

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> MedallionAnalytics:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    @staticmethod
    def _sql_parquet_literal(path: Path) -> str:
        escaped = path.resolve().as_posix().replace("'", "''")
        return f"'{escaped}'"

    def refresh_views(self) -> None:
        parquet_bindings = {
            "silver_orders": self.silver_dir / "orders.parquet",
            "silver_wallet_ledger": self.silver_dir / "wallet_ledger.parquet",
            "quarantine_orders": self.silver_dir / "quarantine_orders.parquet",
            "quarantine_wallet_ledger": self.silver_dir / "quarantine_wallet_ledger.parquet",
            "gold_daily_sku_revenue": self.gold_dir / "daily_sku_revenue.parquet",
            "gold_user_wallet_reconciliation": self.gold_dir / "user_wallet_reconciliation.parquet",
            "gold_contract_audit_summary": self.gold_dir / "contract_audit_summary.parquet",
        }
        for view_name, file_path in parquet_bindings.items():
            if not file_path.exists():
                raise FileNotFoundError(f"Expected Medallion Parquet file not found: {file_path}")
            lit = self._sql_parquet_literal(file_path)
            self.conn.execute(f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_parquet({lit})")

        self.conn.execute(self.views_sql_path.read_text(encoding="utf-8"))

    def query_dicts(self, sql: str) -> list[dict[str, object]]:
        cur = self.conn.execute(sql)
        cols = [desc[0] for desc in (cur.description or [])]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def query_polars(self, sql: str) -> pl.DataFrame:
        cur = self.conn.execute(sql)
        cols = [desc[0] for desc in (cur.description or [])]
        rows = cur.fetchall()
        if not rows:
            return pl.DataFrame({c: [] for c in cols})
        return pl.DataFrame(rows, schema=cols, orient="row")
