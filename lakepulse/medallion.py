from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
import json
from pathlib import Path
import polars as pl

from lakepulse.contracts import (
    BRONZE_EXPECTED_SCHEMA,
    FreshnessViolationError,
    ORDERS_CONTRACT,
    SchemaDriftError,
    TableContract,
    WALLET_LEDGER_CONTRACT,
    validate_freshness,
    validate_schema,
    validate_table,
)

GOLD_DAILY_SKU_SCHEMA: dict[str, pl.DataType] = {
    "event_date": pl.String,
    "sku": pl.String,
    "currency": pl.String,
    "total_orders": pl.Int64,
    "paid_orders": pl.Int64,
    "refunded_orders": pl.Int64,
    "pending_orders": pl.Int64,
    "units_sold": pl.Int64,
    "gross_gmv": pl.Float64,
    "net_paid_revenue": pl.Float64,
    "refunded_gmv": pl.Float64,
}

GOLD_USER_RECON_SCHEMA: dict[str, pl.DataType] = {
    "user_id": pl.String,
    "currency": pl.String,
    "order_count": pl.Int64,
    "paid_order_total": pl.Float64,
    "refunded_order_total": pl.Float64,
    "wallet_tx_count": pl.Int64,
    "wallet_purchase_total": pl.Float64,
    "wallet_refund_total": pl.Float64,
    "ledger_discrepancy": pl.Float64,
}

GOLD_CONTRACT_AUDIT_SCHEMA: dict[str, pl.DataType] = {
    "table_name": pl.String,
    "valid_records": pl.Int64,
    "quarantined_records": pl.Int64,
    "total_evaluated": pl.Int64,
    "pass_rate": pl.Float64,
}


@dataclass(frozen=True)
class SilverTableMetrics:
    table_name: str
    bronze_events: int
    deleted_tombstones: int
    valid_rows: int
    quarantined_rows: int
    rule_violation_counts: dict[str, int]


@dataclass(frozen=True)
class MedallionRunResult:
    silver_metrics: dict[str, SilverTableMetrics]
    gold_row_counts: dict[str, int]


def _write_parquet_atomic(df: pl.DataFrame, target_path: Path) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".parquet.tmp")
    df.write_parquet(tmp_path)
    tmp_path.replace(target_path)


class MedallionPipeline:
    """Idempotent Bronze -> Silver -> Gold Polars lakehouse transformer."""

    def __init__(
        self,
        *,
        bronze_dir: str | Path,
        silver_dir: str | Path,
        gold_dir: str | Path,
        fail_on_schema_drift: bool = False,
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.silver_dir = Path(silver_dir)
        self.gold_dir = Path(gold_dir)
        self.fail_on_schema_drift = fail_on_schema_drift
        self.silver_dir.mkdir(parents=True, exist_ok=True)
        self.gold_dir.mkdir(parents=True, exist_ok=True)

    def _read_bronze_table(self, table_name: str) -> pl.DataFrame:
        part_dir = self.bronze_dir / f"table={table_name}"
        files = sorted(part_dir.glob("*.parquet")) if part_dir.exists() else []
        if not files:
            return pl.DataFrame(schema=BRONZE_EXPECTED_SCHEMA)

        for file_path in files:
            file_schema = dict(pl.read_parquet_schema(file_path))
            validate_schema(file_schema, BRONZE_EXPECTED_SCHEMA, table_name=f"bronze.{table_name}")

        return (
            pl.read_parquet(files)
            .sort(["lsn_seq", "ingested_at"])
            .unique(subset=["lsn_seq"], keep="last")
            .sort("lsn_seq")
        )

    def _decode_active_cdc(
        self,
        bronze_df: pl.DataFrame,
        contract: TableContract,
    ) -> tuple[pl.DataFrame, list[str | None], int]:
        full_schema = {**contract.expected_schema, **contract.allowed_meta_columns}
        if bronze_df.height == 0:
            return pl.DataFrame(schema=full_schema), [], 0

        # Preserve initial arrival LSN per PK so subsequent UPDATEs do not invert duplicate ordering.
        folded = (
            bronze_df.with_columns(
                pl.col("lsn_seq").min().over("record_pk").alias("_created_lsn")
            )
            .sort("lsn_seq")
            .unique(subset=["record_pk"], keep="last")
        )
        deleted_count = int(folded.filter(pl.col("op") == "DELETE").height)
        active = folded.filter(pl.col("op") != "DELETE").sort(["_created_lsn", "record_pk"])

        expected_keys = set(contract.expected_schema.keys())
        rows: list[dict[str, object]] = []
        pre_violations: list[str | None] = []

        for rec in active.iter_rows(named=True):
            raw_json = rec["after_json"]
            drifted = False
            missing: list[str] = []
            unexpected: list[str] = []
            mismatches: dict[str, tuple[str, str]] = {}
            payload: dict[str, object] = {}

            if not isinstance(raw_json, str):
                drifted = True
            else:
                try:
                    parsed = json.loads(raw_json)
                    if isinstance(parsed, dict):
                        payload = parsed
                    else:
                        drifted = True
                except json.JSONDecodeError:
                    drifted = True

            if not drifted:
                actual_keys = set(payload.keys())
                missing = sorted(expected_keys - actual_keys)
                unexpected = sorted(actual_keys - expected_keys)
                if missing or unexpected:
                    drifted = True

            typed_row: dict[str, object] = {}
            for col, dtype in contract.expected_schema.items():
                val = payload.get(col)
                if val is None:
                    typed_row[col] = None
                elif dtype == pl.String:
                    if isinstance(val, str):
                        typed_row[col] = val
                    else:
                        drifted = True
                        mismatches[col] = (str(dtype), type(val).__name__)
                        typed_row[col] = None
                elif dtype == pl.Int64:
                    if isinstance(val, int) and not isinstance(val, bool):
                        typed_row[col] = val
                    else:
                        drifted = True
                        mismatches[col] = (str(dtype), type(val).__name__)
                        typed_row[col] = None
                elif dtype == pl.Float64:
                    if isinstance(val, (int, float)) and not isinstance(val, bool):
                        typed_row[col] = float(val)
                    else:
                        drifted = True
                        mismatches[col] = (str(dtype), type(val).__name__)
                        typed_row[col] = None
                else:
                    typed_row[col] = val

            if drifted and self.fail_on_schema_drift:
                raise SchemaDriftError(
                    contract.table_name,
                    missing_columns=missing,
                    unexpected_columns=unexpected,
                    type_mismatches=mismatches,
                    detail=f"record_pk={rec['record_pk']}",
                )

            typed_row["lsn_seq"] = int(rec["lsn_seq"])
            typed_row["captured_at"] = str(rec["captured_at"])
            typed_row["ingested_at"] = str(rec["ingested_at"])
            rows.append(typed_row)
            pre_violations.append("schema_drift" if drifted else None)

        decoded_df = pl.DataFrame(rows, schema=full_schema) if rows else pl.DataFrame(schema=full_schema)
        return decoded_df, pre_violations, deleted_count

    def build_silver(
        self,
        *,
        max_staleness: timedelta | None = None,
        reference_time: datetime | None = None,
    ) -> dict[str, SilverTableMetrics]:
        metrics: dict[str, SilverTableMetrics] = {}
        checked_any_freshness = False

        for contract in (ORDERS_CONTRACT, WALLET_LEDGER_CONTRACT):
            bronze_df = self._read_bronze_table(contract.table_name)
            decoded_df, pre_violations, deleted_count = self._decode_active_cdc(bronze_df, contract)

            if max_staleness is not None and decoded_df.height > 0:
                validate_freshness(
                    decoded_df,
                    contract.timestamp_column,
                    max_staleness=max_staleness,
                    reference_time=reference_time,
                    table_name=contract.table_name,
                    raise_on_violation=True,
                )
                checked_any_freshness = True

            res = validate_table(decoded_df, contract, pre_violations=pre_violations)
            valid_sorted = res.valid_df.sort(contract.primary_key)
            quarantine_sorted = res.quarantine_df.sort(["lsn_seq", contract.primary_key], nulls_last=True)

            _write_parquet_atomic(valid_sorted, self.silver_dir / f"{contract.table_name}.parquet")
            _write_parquet_atomic(
                quarantine_sorted,
                self.silver_dir / f"quarantine_{contract.table_name}.parquet",
            )

            metrics[contract.table_name] = SilverTableMetrics(
                table_name=contract.table_name,
                bronze_events=bronze_df.height,
                deleted_tombstones=deleted_count,
                valid_rows=valid_sorted.height,
                quarantined_rows=quarantine_sorted.height,
                rule_violation_counts=res.rule_violation_counts,
            )

        if max_staleness is not None and not checked_any_freshness:
            raise FreshnessViolationError(
                "medallion.silver",
                staleness_seconds=None,
                max_staleness_seconds=max_staleness.total_seconds(),
                latest_timestamp=None,
                reference_time=reference_time or datetime.now(),
            )

        return metrics

    def build_gold(self) -> dict[str, int]:
        orders_df = pl.read_parquet(self.silver_dir / "orders.parquet")
        wallet_df = pl.read_parquet(self.silver_dir / "wallet_ledger.parquet")
        quarantine_orders_df = pl.read_parquet(self.silver_dir / "quarantine_orders.parquet")
        quarantine_wallet_df = pl.read_parquet(self.silver_dir / "quarantine_wallet_ledger.parquet")

        if orders_df.height == 0:
            daily_sku_df = pl.DataFrame(schema=GOLD_DAILY_SKU_SCHEMA)
        else:
            daily_sku_df = (
                orders_df.with_columns(
                    pl.col("updated_at").str.slice(0, 10).alias("event_date"),
                    (pl.col("quantity") * pl.col("unit_price")).alias("_line_total"),
                )
                .group_by(["event_date", "sku", "currency"])
                .agg(
                    pl.len().cast(pl.Int64).alias("total_orders"),
                    (pl.col("status") == "paid").sum().cast(pl.Int64).alias("paid_orders"),
                    (pl.col("status") == "refunded").sum().cast(pl.Int64).alias("refunded_orders"),
                    (pl.col("status") == "pending").sum().cast(pl.Int64).alias("pending_orders"),
                    pl.when(pl.col("status") == "paid")
                    .then(pl.col("quantity"))
                    .otherwise(0)
                    .sum()
                    .cast(pl.Int64)
                    .alias("units_sold"),
                    pl.col("_line_total").sum().round(2).alias("gross_gmv"),
                    pl.when(pl.col("status") == "paid")
                    .then(pl.col("_line_total"))
                    .otherwise(0.0)
                    .sum()
                    .round(2)
                    .alias("net_paid_revenue"),
                    pl.when(pl.col("status") == "refunded")
                    .then(pl.col("_line_total"))
                    .otherwise(0.0)
                    .sum()
                    .round(2)
                    .alias("refunded_gmv"),
                )
                .select(list(GOLD_DAILY_SKU_SCHEMA.keys()))
                .sort(["event_date", "sku", "currency"])
            )

        order_user_agg = (
            orders_df.with_columns((pl.col("quantity") * pl.col("unit_price")).alias("_line_total"))
            .group_by(["user_id", "currency"])
            .agg(
                pl.len().cast(pl.Int64).alias("order_count"),
                pl.when(pl.col("status") == "paid")
                .then(pl.col("_line_total"))
                .otherwise(0.0)
                .sum()
                .round(2)
                .alias("paid_order_total"),
                pl.when(pl.col("status") == "refunded")
                .then(pl.col("_line_total"))
                .otherwise(0.0)
                .sum()
                .round(2)
                .alias("refunded_order_total"),
            )
            if orders_df.height > 0
            else pl.DataFrame(
                schema={
                    "user_id": pl.String,
                    "currency": pl.String,
                    "order_count": pl.Int64,
                    "paid_order_total": pl.Float64,
                    "refunded_order_total": pl.Float64,
                }
            )
        )

        wallet_user_agg = (
            wallet_df.group_by(["user_id", "currency"]).agg(
                pl.len().cast(pl.Int64).alias("wallet_tx_count"),
                pl.when(pl.col("tx_type") == "purchase")
                .then(pl.col("amount"))
                .otherwise(0.0)
                .sum()
                .round(2)
                .alias("wallet_purchase_total"),
                pl.when(pl.col("tx_type") == "refund")
                .then(pl.col("amount"))
                .otherwise(0.0)
                .sum()
                .round(2)
                .alias("wallet_refund_total"),
            )
            if wallet_df.height > 0
            else pl.DataFrame(
                schema={
                    "user_id": pl.String,
                    "currency": pl.String,
                    "wallet_tx_count": pl.Int64,
                    "wallet_purchase_total": pl.Float64,
                    "wallet_refund_total": pl.Float64,
                }
            )
        )

        if order_user_agg.height == 0 and wallet_user_agg.height == 0:
            user_recon_df = pl.DataFrame(schema=GOLD_USER_RECON_SCHEMA)
        else:
            user_recon_df = (
                order_user_agg.join(wallet_user_agg, on=["user_id", "currency"], how="full", coalesce=True)
                .with_columns(
                    pl.col("order_count").fill_null(0),
                    pl.col("paid_order_total").fill_null(0.0),
                    pl.col("refunded_order_total").fill_null(0.0),
                    pl.col("wallet_tx_count").fill_null(0),
                    pl.col("wallet_purchase_total").fill_null(0.0),
                    pl.col("wallet_refund_total").fill_null(0.0),
                )
                .with_columns(
                    (pl.col("paid_order_total") - pl.col("wallet_purchase_total"))
                    .round(2)
                    .alias("ledger_discrepancy")
                )
                .select(list(GOLD_USER_RECON_SCHEMA.keys()))
                .sort(["user_id", "currency"])
            )

        audit_rows = []
        for tname, v_df, q_df in (
            ("orders", orders_df, quarantine_orders_df),
            ("wallet_ledger", wallet_df, quarantine_wallet_df),
        ):
            valid_n = v_df.height
            quar_n = q_df.height
            total_n = valid_n + quar_n
            audit_rows.append(
                {
                    "table_name": tname,
                    "valid_records": valid_n,
                    "quarantined_records": quar_n,
                    "total_evaluated": total_n,
                    "pass_rate": round(valid_n / total_n, 4) if total_n > 0 else 1.0,
                }
            )
        audit_df = pl.DataFrame(audit_rows, schema=GOLD_CONTRACT_AUDIT_SCHEMA).sort("table_name")

        _write_parquet_atomic(daily_sku_df, self.gold_dir / "daily_sku_revenue.parquet")
        _write_parquet_atomic(user_recon_df, self.gold_dir / "user_wallet_reconciliation.parquet")
        _write_parquet_atomic(audit_df, self.gold_dir / "contract_audit_summary.parquet")

        return {
            "daily_sku_revenue": daily_sku_df.height,
            "user_wallet_reconciliation": user_recon_df.height,
            "contract_audit_summary": audit_df.height,
        }

    def run(
        self,
        *,
        max_staleness: timedelta | None = None,
        reference_time: datetime | None = None,
    ) -> MedallionRunResult:
        silver_metrics = self.build_silver(
            max_staleness=max_staleness,
            reference_time=reference_time,
        )
        gold_counts = self.build_gold()
        return MedallionRunResult(silver_metrics=silver_metrics, gold_row_counts=gold_counts)
