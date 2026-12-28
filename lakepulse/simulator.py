from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import random

from lakepulse.oltp import OltpStore

SKUS = [
    ("GV-ELDEN-RING", 599000.0),
    ("GV-BALATRO", 139000.0),
    ("GV-HADES-II", 249000.0),
    ("GV-CYBERPUNK", 699000.0),
    ("GV-FACTORIO", 300000.0),
]


@dataclass(frozen=True)
class SimulationSummary:
    orders_inserted: int
    orders_updated: int
    orders_deleted: int
    wallet_txs_inserted: int
    dirty_records_injected: int


def run_simulation_wave(
    store: OltpStore,
    *,
    num_orders: int = 40,
    dirty_rate: float = 0.15,
    seed: int = 42,
    wave_prefix: str = "w1",
) -> SimulationSummary:
    """Generate realistic e-commerce & wallet OLTP activity with controlled dirty data.

    Dirty anomalies (negative prices, missing user_id/currency, duplicate event_uid)
    are injected deterministically so downstream Silver/Gold data contracts can detect
    and quarantine malformed events.
    """
    rng = random.Random(seed)
    base_time = datetime(2026, 12, 28, 9, 0, 0, tzinfo=timezone.utc)

    orders_inserted = 0
    orders_updated = 0
    orders_deleted = 0
    wallet_txs = 0
    dirty_count = 0
    previous_event_uid: str | None = None

    for idx in range(1, num_orders + 1):
        ts = (base_time + timedelta(seconds=idx * 7)).isoformat()
        order_id = f"ord-{wave_prefix}-{idx:04d}"
        event_uid = f"evt-{wave_prefix}-{idx:04d}"
        user_id: str | None = f"usr-{rng.randint(1, 18):03d}"
        sku, base_price = rng.choice(SKUS)
        quantity = rng.randint(1, 3)
        unit_price = base_price
        currency: str | None = "IDR"

        is_dirty = rng.random() < dirty_rate
        if is_dirty:
            dirty_count += 1
            anomaly_kind = idx % 3
            if anomaly_kind == 0:
                unit_price = -abs(base_price)
            elif anomaly_kind == 1:
                user_id = None
                currency = None
            elif previous_event_uid is not None:
                event_uid = previous_event_uid
            else:
                unit_price = -1000.0

        store.insert_order(
            order_id=order_id,
            event_uid=event_uid,
            user_id=user_id,
            sku=sku,
            quantity=quantity,
            unit_price=unit_price,
            currency=currency,
            status="pending",
            updated_at=ts,
        )
        orders_inserted += 1
        previous_event_uid = event_uid

        if idx % 2 == 0:
            next_status = "refunded" if idx % 10 == 0 else "paid"
            store.update_order_status(
                order_id,
                next_status,
                updated_at=(base_time + timedelta(seconds=idx * 7 + 3)).isoformat(),
            )
            orders_updated += 1

            store.insert_wallet_tx(
                tx_id=f"tx-{wave_prefix}-{idx:04d}",
                user_id=user_id,
                tx_type="refund" if next_status == "refunded" else "purchase",
                amount=unit_price * quantity,
                currency=currency,
                created_at=(base_time + timedelta(seconds=idx * 7 + 4)).isoformat(),
            )
            wallet_txs += 1

        if idx % 13 == 0:
            store.delete_order(order_id)
            orders_deleted += 1

    return SimulationSummary(
        orders_inserted=orders_inserted,
        orders_updated=orders_updated,
        orders_deleted=orders_deleted,
        wallet_txs_inserted=wallet_txs,
        dirty_records_injected=dirty_count,
    )
