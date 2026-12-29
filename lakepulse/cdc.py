from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Protocol
import uuid

import polars as pl

from lakepulse.contracts import BRONZE_EXPECTED_SCHEMA, validate_schema
from lakepulse.oltp import CdcEvent, OltpStore

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def validate_identifier(name: str, label: str = "identifier") -> str:
    if not isinstance(name, str) or ".." in name or not _SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid {label}: {name!r}")
    return name


def resolve_contained_path(base_dir: Path, child_name: str) -> Path:
    base_resolved = base_dir.resolve()
    candidate = (base_resolved / child_name).resolve()
    if candidate == base_resolved or not candidate.is_relative_to(base_resolved):
        raise ValueError(f"Path escapes base directory: {child_name!r}")
    return candidate


def atomic_write_json(target_path: Path, payload: dict[str, Any]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.{uuid.uuid4().hex}.tmp"
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, allow_nan=False), encoding="utf-8")
        tmp_path.replace(target_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def atomic_write_parquet(df: pl.DataFrame, target_path: Path) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.{uuid.uuid4().hex}.tmp"
    try:
        df.write_parquet(tmp_path)
        tmp_path.replace(target_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def read_checkpoint_json(checkpoint_path: Path) -> dict[str, Any]:
    try:
        raw = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Corrupt checkpoint JSON in {checkpoint_path.name}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Checkpoint JSON in {checkpoint_path.name} must be an object")
    return raw


def read_watermark_meta(checkpoint_path: Path) -> dict[str, Any]:
    if not checkpoint_path.exists():
        return {"last_lsn_seq": 0, "updated_at": None}
    raw = read_checkpoint_json(checkpoint_path)
    last_lsn = raw.get("last_lsn_seq", 0)
    if not isinstance(last_lsn, int) or isinstance(last_lsn, bool) or last_lsn < 0:
        raise ValueError(f"Invalid last_lsn_seq in {checkpoint_path.name}")
    updated_at = raw.get("updated_at")
    if updated_at is not None and not isinstance(updated_at, str):
        raise ValueError(f"Invalid updated_at in {checkpoint_path.name}")
    return {"last_lsn_seq": last_lsn, "updated_at": updated_at}


def read_bronze_partition(
    bronze_dir: Path,
    table_name: str,
    *,
    check_schema: bool = False,
) -> pl.DataFrame:
    validate_identifier(table_name, "table_name")
    part_dir = resolve_contained_path(bronze_dir, f"table={table_name}")
    files = sorted(part_dir.glob("*.parquet")) if part_dir.exists() else []
    if not files:
        return pl.DataFrame(schema=BRONZE_EXPECTED_SCHEMA)
    if check_schema:
        for file_path in files:
            file_schema = dict(pl.read_parquet_schema(file_path))
            validate_schema(file_schema, BRONZE_EXPECTED_SCHEMA, table_name=f"bronze.{table_name}")
    return (
        pl.read_parquet(files)
        .sort(["lsn_seq", "ingested_at"])
        .unique(subset=["lsn_seq"], keep="last")
        .sort("lsn_seq")
    )


class TopicBroker(Protocol):
    def publish(self, topic: str, events: list[CdcEvent]) -> None: ...


class JsonlTopicBroker:
    """Append-only Kafka/Redpanda-style local topic log for deterministic local & CI runs."""

    def __init__(self, stream_dir: str | Path) -> None:
        self.stream_dir = Path(stream_dir)
        self.stream_dir.mkdir(parents=True, exist_ok=True)

    def publish(self, topic: str, events: list[CdcEvent]) -> None:
        if not events:
            return
        validate_identifier(topic, "topic")
        topic_file = resolve_contained_path(self.stream_dir, f"{topic}.jsonl")
        with topic_file.open("a", encoding="utf-8") as fh:
            for ev in events:
                fh.write(json.dumps(asdict(ev), separators=(",", ":"), allow_nan=False) + "\n")


@dataclass(frozen=True)
class IngestionResult:
    events_read: int
    previous_watermark: int
    new_watermark: int
    tables_written: list[str]


class BronzeCdcIngestor:
    """Watermark-checkpointed CDC streamer writing immutable Bronze Parquet batches.

    Guarantees at-least-once delivery from cdc_outbox_wal into Bronze Parquet partitions
    and deduplicates on lsn_seq when reading Bronze so crash-before-checkpoint replays
    remain strictly idempotent.
    """

    def __init__(
        self,
        *,
        store: OltpStore,
        bronze_dir: str | Path,
        checkpoint_path: str | Path,
        broker: TopicBroker | None = None,
        topic: str = "lakepulse.cdc.raw",
    ) -> None:
        self.store = store
        self.bronze_dir = Path(bronze_dir)
        self.checkpoint_path = Path(checkpoint_path)
        self.broker = broker
        self.topic = validate_identifier(topic, "topic")
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)

    def load_watermark(self) -> int:
        return int(read_watermark_meta(self.checkpoint_path)["last_lsn_seq"])

    def _save_watermark(self, lsn_seq: int) -> None:
        atomic_write_json(
            self.checkpoint_path,
            {
                "last_lsn_seq": lsn_seq,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )

    def sync_once(self, *, batch_size: int = 500, commit_checkpoint: bool = True) -> IngestionResult:
        prev_lsn = self.load_watermark()
        events = self.store.fetch_cdc_batch(after_lsn=prev_lsn, limit=batch_size)
        if not events:
            return IngestionResult(
                events_read=0,
                previous_watermark=prev_lsn,
                new_watermark=prev_lsn,
                tables_written=[],
            )

        if self.broker is not None:
            self.broker.publish(self.topic, events)

        ingested_at = datetime.now(timezone.utc).isoformat()
        grouped: dict[str, list[dict[str, object]]] = {}
        for ev in events:
            grouped.setdefault(ev.table_name, []).append(
                {
                    "lsn_seq": ev.lsn_seq,
                    "op": ev.op,
                    "table_name": ev.table_name,
                    "record_pk": ev.record_pk,
                    "before_json": ev.before_json,
                    "after_json": ev.after_json,
                    "captured_at": ev.captured_at,
                    "ingested_at": ingested_at,
                }
            )

        tables_written: list[str] = []
        for table_name, rows in sorted(grouped.items()):
            validate_identifier(table_name, "table_name")
            part_dir = resolve_contained_path(self.bronze_dir, f"table={table_name}")
            min_lsn = rows[0]["lsn_seq"]
            max_lsn = rows[-1]["lsn_seq"]
            out_file = part_dir / f"batch_{min_lsn}_{max_lsn}.parquet"
            df = pl.DataFrame(rows, schema=BRONZE_EXPECTED_SCHEMA)
            atomic_write_parquet(df, out_file)
            tables_written.append(table_name)

        max_batch_lsn = events[-1].lsn_seq
        if commit_checkpoint:
            self._save_watermark(max_batch_lsn)

        return IngestionResult(
            events_read=len(events),
            previous_watermark=prev_lsn,
            new_watermark=max_batch_lsn if commit_checkpoint else prev_lsn,
            tables_written=tables_written,
        )

    def read_bronze_table(self, table_name: str) -> pl.DataFrame:
        return read_bronze_partition(self.bronze_dir, table_name)
