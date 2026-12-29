from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import polars as pl


class ContractViolationError(Exception):
    """Base error raised when a hard data contract fails."""


class SchemaDriftError(ContractViolationError):
    """Raised when a dataset's columns or dtypes drift from its declared contract."""

    def __init__(
        self,
        table_name: str,
        *,
        missing_columns: list[str] | None = None,
        unexpected_columns: list[str] | None = None,
        type_mismatches: dict[str, tuple[str, str]] | None = None,
        detail: str | None = None,
    ) -> None:
        self.table_name = table_name
        self.missing_columns = missing_columns or []
        self.unexpected_columns = unexpected_columns or []
        self.type_mismatches = type_mismatches or {}
        parts = [f"Schema drift detected on '{table_name}'"]
        if self.missing_columns:
            parts.append(f"missing={self.missing_columns}")
        if self.unexpected_columns:
            parts.append(f"unexpected={self.unexpected_columns}")
        if self.type_mismatches:
            parts.append(f"type_mismatches={self.type_mismatches}")
        if detail:
            parts.append(detail)
        super().__init__("; ".join(parts))


class FreshnessViolationError(ContractViolationError):
    """Raised when dataset event timestamps breach the configured freshness SLA."""

    def __init__(
        self,
        table_name: str,
        *,
        staleness_seconds: float | None,
        max_staleness_seconds: float,
        latest_timestamp: datetime | None,
        reference_time: datetime,
    ) -> None:
        self.table_name = table_name
        self.staleness_seconds = staleness_seconds
        self.max_staleness_seconds = max_staleness_seconds
        self.latest_timestamp = latest_timestamp
        self.reference_time = reference_time
        super().__init__(
            f"Freshness SLA breached on '{table_name}': "
            f"staleness={staleness_seconds}s > max={max_staleness_seconds}s "
            f"(latest={latest_timestamp}, ref={reference_time})"
        )


@dataclass(frozen=True)
class TableContract:
    table_name: str
    primary_key: str
    expected_schema: dict[str, pl.DataType]
    allowed_meta_columns: dict[str, pl.DataType]
    non_null_columns: tuple[str, ...]
    unique_columns: tuple[str, ...]
    positive_columns: tuple[str, ...]
    timestamp_column: str


@dataclass(frozen=True)
class FreshnessResult:
    table_name: str
    is_fresh: bool
    latest_timestamp: datetime | None
    reference_time: datetime
    staleness_seconds: float | None
    max_staleness_seconds: float


@dataclass(frozen=True)
class ContractValidationResult:
    table_name: str
    valid_df: pl.DataFrame
    quarantine_df: pl.DataFrame
    rule_violation_counts: dict[str, int]
    freshness: FreshnessResult | None = None


BRONZE_EXPECTED_SCHEMA: dict[str, pl.DataType] = {
    "lsn_seq": pl.Int64,
    "op": pl.String,
    "table_name": pl.String,
    "record_pk": pl.String,
    "before_json": pl.String,
    "after_json": pl.String,
    "captured_at": pl.String,
    "ingested_at": pl.String,
}

SILVER_META_SCHEMA: dict[str, pl.DataType] = {
    "lsn_seq": pl.Int64,
    "captured_at": pl.String,
    "ingested_at": pl.String,
}

ORDERS_CONTRACT = TableContract(
    table_name="orders",
    primary_key="order_id",
    expected_schema={
        "order_id": pl.String,
        "event_uid": pl.String,
        "user_id": pl.String,
        "sku": pl.String,
        "quantity": pl.Int64,
        "unit_price": pl.Float64,
        "currency": pl.String,
        "status": pl.String,
        "updated_at": pl.String,
    },
    allowed_meta_columns=SILVER_META_SCHEMA,
    non_null_columns=(
        "order_id",
        "event_uid",
        "user_id",
        "sku",
        "quantity",
        "unit_price",
        "currency",
        "status",
        "updated_at",
    ),
    unique_columns=("order_id", "event_uid"),
    positive_columns=("quantity", "unit_price"),
    timestamp_column="updated_at",
)

WALLET_LEDGER_CONTRACT = TableContract(
    table_name="wallet_ledger",
    primary_key="tx_id",
    expected_schema={
        "tx_id": pl.String,
        "user_id": pl.String,
        "tx_type": pl.String,
        "amount": pl.Float64,
        "currency": pl.String,
        "created_at": pl.String,
    },
    allowed_meta_columns=SILVER_META_SCHEMA,
    non_null_columns=(
        "tx_id",
        "user_id",
        "tx_type",
        "amount",
        "currency",
        "created_at",
    ),
    unique_columns=("tx_id",),
    positive_columns=("amount",),
    timestamp_column="created_at",
)

TABLE_CONTRACTS: dict[str, TableContract] = {
    "orders": ORDERS_CONTRACT,
    "wallet_ledger": WALLET_LEDGER_CONTRACT,
}


def _normalize_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_iso_utc(raw: str) -> datetime | None:
    if not isinstance(raw, str) or len(raw) < 10 or raw[4] != "-" or raw[7] != "-":
        return None
    try:
        return _normalize_utc(datetime.fromisoformat(raw))
    except ValueError:
        return None


def validate_schema(
    schema_or_df: pl.DataFrame | dict[str, pl.DataType],
    contract: TableContract | dict[str, pl.DataType],
    *,
    table_name: str | None = None,
) -> None:
    actual_schema = dict(schema_or_df.schema) if isinstance(schema_or_df, pl.DataFrame) else dict(schema_or_df)
    if isinstance(contract, TableContract):
        expected = contract.expected_schema
        allowed = {**contract.expected_schema, **contract.allowed_meta_columns}
        resolved_name = table_name or contract.table_name
    else:
        expected = contract
        allowed = contract
        resolved_name = table_name or "dataset"

    missing = [col for col in expected if col not in actual_schema]
    unexpected = [col for col in actual_schema if col not in allowed]
    type_mismatches: dict[str, tuple[str, str]] = {}
    for col, exp_dtype in allowed.items():
        if col in actual_schema and actual_schema[col] != exp_dtype:
            type_mismatches[col] = (str(exp_dtype), str(actual_schema[col]))

    if missing or unexpected or type_mismatches:
        raise SchemaDriftError(
            resolved_name,
            missing_columns=missing,
            unexpected_columns=unexpected,
            type_mismatches=type_mismatches,
        )


def validate_freshness(
    df: pl.DataFrame,
    timestamp_column: str,
    *,
    max_staleness: timedelta,
    reference_time: datetime | None = None,
    table_name: str = "dataset",
    raise_on_violation: bool = True,
) -> FreshnessResult:
    if timestamp_column not in df.columns:
        raise SchemaDriftError(table_name, missing_columns=[timestamp_column])

    ref = _normalize_utc(reference_time or datetime.now(timezone.utc))
    max_sec = max_staleness.total_seconds()
    parsed = [
        ts
        for raw in df.get_column(timestamp_column).drop_nulls().to_list()
        if isinstance(raw, str) and (ts := _parse_iso_utc(raw)) is not None
    ]

    if not parsed:
        result = FreshnessResult(
            table_name=table_name,
            is_fresh=False,
            latest_timestamp=None,
            reference_time=ref,
            staleness_seconds=None,
            max_staleness_seconds=max_sec,
        )
    else:
        latest = max(parsed)
        staleness = (ref - latest).total_seconds()
        result = FreshnessResult(
            table_name=table_name,
            is_fresh=staleness <= max_sec,
            latest_timestamp=latest,
            reference_time=ref,
            staleness_seconds=staleness,
            max_staleness_seconds=max_sec,
        )

    if not result.is_fresh and raise_on_violation:
        raise FreshnessViolationError(
            table_name,
            staleness_seconds=result.staleness_seconds,
            max_staleness_seconds=max_sec,
            latest_timestamp=result.latest_timestamp,
            reference_time=ref,
        )
    return result


def validate_table(
    df: pl.DataFrame,
    contract: TableContract,
    *,
    pre_violations: list[str | None] | None = None,
    max_staleness: timedelta | None = None,
    reference_time: datetime | None = None,
) -> ContractValidationResult:
    validate_schema(df, contract)

    freshness: FreshnessResult | None = None
    if max_staleness is not None:
        freshness = validate_freshness(
            df,
            contract.timestamp_column,
            max_staleness=max_staleness,
            reference_time=reference_time,
            table_name=contract.table_name,
            raise_on_violation=True,
        )

    work_df = df
    has_pre = pre_violations is not None
    if has_pre:
        if len(pre_violations) != df.height:
            raise ValueError("pre_violations length must match DataFrame row count")
        work_df = work_df.with_columns(
            pl.Series("_pre_violation", pre_violations, dtype=pl.String)
        )

    not_drifted = pl.col("_pre_violation").is_null() if has_pre else pl.lit(True)
    checks: list[tuple[str, pl.Expr]] = []
    if has_pre:
        checks.append(("schema_drift", pl.col("_pre_violation").is_not_null()))

    for col in contract.non_null_columns:
        if contract.expected_schema[col] == pl.String:
            expr = not_drifted & (pl.col(col).is_null() | (pl.col(col).str.strip_chars() == ""))
        else:
            expr = not_drifted & pl.col(col).is_null()
        checks.append((f"null_{col}", expr))

    for col in contract.positive_columns:
        if contract.expected_schema[col] == pl.Float64:
            expr = not_drifted & pl.col(col).is_not_null() & (~pl.col(col).is_finite() | (pl.col(col) <= 0))
        else:
            expr = not_drifted & pl.col(col).is_not_null() & (pl.col(col) <= 0)
        checks.append((f"negative_or_zero_{col}", expr))

    ts_col = contract.timestamp_column
    has_ts_check = ts_col in work_df.columns
    if has_ts_check and df.height > 0:
        bad_ts = [
            isinstance(v, str) and v.strip() != "" and _parse_iso_utc(v) is None
            for v in work_df.get_column(ts_col).to_list()
        ]
        work_df = work_df.with_columns(pl.Series("_bad_ts", bad_ts, dtype=pl.Boolean))
        checks.append((f"invalid_{ts_col}", not_drifted & pl.col("_bad_ts")))
    elif has_ts_check:
        checks.append((f"invalid_{ts_col}", pl.lit(False)))

    for col in contract.unique_columns:
        expr = not_drifted & pl.col(col).is_not_null() & (~pl.col(col).is_first_distinct())
        checks.append((f"duplicate_{col}", expr))

    if df.height == 0:
        return ContractValidationResult(
            table_name=contract.table_name,
            valid_df=df.clone(),
            quarantine_df=df.with_columns(pl.lit("", dtype=pl.String).alias("violation_reasons")),
            rule_violation_counts={name: 0 for name, _ in checks},
            freshness=freshness,
        )

    reason_exprs = [
        pl.when(expr).then(pl.lit(name)).otherwise(pl.lit(None, dtype=pl.String))
        for name, expr in checks
    ]
    annotated = work_df.with_columns(
        pl.concat_list(reason_exprs).list.drop_nulls().alias("_reasons_list")
    ).with_columns(
        pl.col("_reasons_list").list.join(",").alias("violation_reasons")
    )

    counts_row = work_df.select([expr.sum().alias(name) for name, expr in checks]).row(0, named=True)
    rule_counts = {name: int(counts_row[name] or 0) for name, _ in checks}

    drop_temp = ["_reasons_list"]
    if has_pre:
        drop_temp.append("_pre_violation")
    if has_ts_check:
        drop_temp.append("_bad_ts")
    is_clean = pl.col("_reasons_list").list.len() == 0
    valid_df = annotated.filter(is_clean).drop([*drop_temp, "violation_reasons"])
    quarantine_df = annotated.filter(~is_clean).drop(drop_temp)

    return ContractValidationResult(
        table_name=contract.table_name,
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        rule_violation_counts=rule_counts,
        freshness=freshness,
    )
