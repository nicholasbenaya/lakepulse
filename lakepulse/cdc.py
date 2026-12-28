from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Protocol

import polars as pl

from lakepulse.oltp import CdcEvent, OltpStore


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
        topic_file = self.stream_dir / f"{topic}.jsonl"
        with topic_file.open("a", encoding="utf-8") as fh:
            for ev in events:
                fh.write(json.dumps(asdict(ev), separators=(",", ":")) + "\n")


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
        self.topic = topic
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)

    def load_watermark(self) -> int:
        if not self.checkpoint_path.exists():
            return 0
        raw = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
        return int(raw.get("last_lsn_seq", 0))

    def _save_watermark(self, lsn_seq: int) -> None:
        tmp_path = self.checkpoint_path.with_suffix(".tmp")
        payload = {
            "last_lsn_seq": lsn_seq,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp_path.replace(self.checkpoint_path)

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
            part_dir = self.bronze_dir / f"table={table_name}"
            part_dir.mkdir(parents=True, exist_ok=True)
            min_lsn = rows[0]["lsn_seq"]
            max_lsn = rows[-1]["lsn_seq"]
            out_file = part_dir / f"batch_{min_lsn}_{max_lsn}.parquet"
            df = pl.DataFrame(
                rows,
                schema={
                    "lsn_seq": pl.Int64,
                    "op": pl.String,
                    "table_name": pl.String,
                    "record_pk": pl.String,
                    "before_json": pl.String,
                    "after_json": pl.String,
                    "captured_at": pl.String,
                    "ingested_at": pl.String,
                },
            )
            df.write_parquet(out_file)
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
        part_dir = self.bronze_dir / f"table={table_name}"
        files = sorted(part_dir.glob("*.parquet")) if part_dir.exists() else []
        if not files:
            return pl.DataFrame(
                schema={
                    "lsn_seq": pl.Int64,
                    "op": pl.String,
                    "table_name": pl.String,
                    "record_pk": pl.String,
                    "before_json": pl.String,
                    "after_json": pl.String,
                    "captured_at": pl.String,
                    "ingested_at": pl.String,
                }
            )
        return (
            pl.read_parquet(files)
            .sort(["lsn_seq", "ingested_at"])
            .unique(subset=["lsn_seq"], keep="last")
            .sort("lsn_seq")
        )
