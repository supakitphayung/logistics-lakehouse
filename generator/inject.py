"""ฉีด dirty data เข้าไปใน shipment events พร้อมเก็บเฉลยรายแถว

แต่ละแถวโดนฉีดได้ชนิดเดียว (สุ่มลำดับแถวครั้งเดียวแล้วแบ่งช่วงให้แต่ละชนิด) เฉลยจึงนับตรงได้
คอลัมน์ arrival_dt คือ "วันที่ไฟล์มาถึง" แยกจาก event_ts ("เวลาที่เกิดจริง")
  -> event มาช้า และการส่ง event ซ้ำ จะไปอยู่ในไฟล์ของวันหลังได้
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import polars as pl

VALID_STATUS = ["created", "picked_up", "in_transit", "delivered", "cancelled"]

RATES = {
    "exact_dup": 0.02,            # แถวซ้ำทุกคอลัมน์ ในไฟล์เดียวกัน
    "redelivered": 0.005,         # event_id เดิม ถูกส่งมาอีกรอบในไฟล์วันถัดไป
    "null_seller_state": 0.01,
    "null_shipment_id": 0.003,
    "invalid_status": 0.002,      # DELIVERED, deliverd, "delivered "
    "late_event": 0.01,           # event_ts เป็นวัน d แต่มาถึงในไฟล์วัน d+1..d+3
}

# typo ที่ดูเหมือนเกิดจากระบบต้นทางจริง (canceled = สะกดแบบอเมริกัน ตรงกับ Olist)
TYPO = {
    "created": "creatd",
    "picked_up": "pickedup",
    "in_transit": "in-transit",
    "delivered": "deliverd",
    "cancelled": "canceled",
}

MAX_LATE_DAYS = 3


def _pick(perm: np.ndarray, used: np.ndarray, eligible: np.ndarray, k: int) -> np.ndarray:
    """เลือก k แถวแรกตามลำดับสุ่ม ที่ยังไม่ถูกใช้และเข้าเงื่อนไข แล้วจองไว้"""
    cand = perm[~used[perm] & eligible[perm]]
    if len(cand) < k:
        raise ValueError(f"แถวที่เข้าเงื่อนไขมีไม่พอ ({len(cand)} < {k})")
    picked = np.sort(cand[:k])
    used[picked] = True
    return picked


def inject(
    events: pl.DataFrame, rng: np.random.Generator, last_day: date, rates: dict[str, float] = RATES
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """คืน (events ที่สกปรกแล้ว + คอลัมน์ arrival_dt, ตารางเฉลย)"""
    n = events.height
    ev = events.with_row_index("i").with_columns(arrival_dt=pl.col("event_ts").dt.date())
    day = ev["arrival_dt"].to_numpy()

    k = {kind: round(n * r) for kind, r in rates.items()}
    perm = rng.permutation(n)
    used = np.zeros(n, dtype=bool)
    anyrow = np.ones(n, dtype=bool)

    # ต้องมีวันถัดไปให้ไปตก ไม่อย่างนั้นไฟล์จะอยู่เลยวันนี้ (อนาคต)
    can_shift_1 = day <= np.datetime64(last_day - timedelta(days=1))
    can_shift_3 = day <= np.datetime64(last_day - timedelta(days=MAX_LATE_DAYS))

    idx = {
        "exact_dup": _pick(perm, used, anyrow, k["exact_dup"]),
        "redelivered": _pick(perm, used, can_shift_1, k["redelivered"]),
        "null_seller_state": _pick(perm, used, anyrow, k["null_seller_state"]),
        "null_shipment_id": _pick(perm, used, anyrow, k["null_shipment_id"]),
        "invalid_status": _pick(perm, used, anyrow, k["invalid_status"]),
        "late_event": _pick(perm, used, can_shift_3, k["late_event"]),
    }

    # --- แก้ค่าในแถวเดิม -----------------------------------------------------
    variant = rng.integers(0, 3, len(idx["invalid_status"]))   # 0 = ตัวใหญ่, 1 = typo, 2 = มีช่องว่างท้าย
    lag = rng.integers(1, MAX_LATE_DAYS + 1, len(idx["late_event"]))

    bad_status = (
        ev.select("i", "status")
        .filter(pl.col("i").is_in(idx["invalid_status"]))
        .with_columns(v=pl.Series(variant))
        .with_columns(
            bad_status=pl.when(pl.col("v") == 0).then(pl.col("status").str.to_uppercase())
            .when(pl.col("v") == 1).then(pl.col("status").replace_strict(TYPO))
            .otherwise(pl.col("status") + " ")
        )
        .select("i", "bad_status")
    )
    late = pl.DataFrame({"i": idx["late_event"], "lag": lag}, schema={"i": pl.UInt32, "lag": pl.Int32})

    ev = (
        ev.join(bad_status, on="i", how="left")
        .join(late, on="i", how="left")
        .with_columns(
            seller_state=pl.when(pl.col("i").is_in(idx["null_seller_state"])).then(None).otherwise(pl.col("seller_state")),
            shipment_id=pl.when(pl.col("i").is_in(idx["null_shipment_id"])).then(None).otherwise(pl.col("shipment_id")),
            status=pl.coalesce("bad_status", "status"),
            arrival_dt=pl.col("arrival_dt") + pl.duration(days=pl.col("lag").fill_null(0)),
        )
        .drop("bad_status")
    )

    # --- เพิ่มแถวใหม่ --------------------------------------------------------
    dups = ev.filter(pl.col("i").is_in(idx["exact_dup"]))
    redelivered = ev.filter(pl.col("i").is_in(idx["redelivered"])).with_columns(
        arrival_dt=pl.col("arrival_dt") + pl.duration(days=1)
    )
    dirty = pl.concat([ev, dups, redelivered]).sort("arrival_dt", "event_ts", "event_id")

    # --- เฉลย ----------------------------------------------------------------
    def truth_of(df: pl.DataFrame, kind: str, detail: pl.Expr) -> pl.DataFrame:
        return df.select("event_id", kind=pl.lit(kind), arrival_dt="arrival_dt", detail=detail.cast(pl.String))

    by_i = lambda kind: ev.filter(pl.col("i").is_in(idx[kind]))   # noqa: E731
    truth = pl.concat([
        truth_of(dups, "exact_dup", pl.lit(None)),
        truth_of(redelivered, "redelivered", pl.lit("first arrival ") + (pl.col("arrival_dt") - pl.duration(days=1)).cast(pl.String)),
        truth_of(by_i("null_seller_state"), "null_seller_state", pl.lit(None)),
        truth_of(by_i("null_shipment_id"), "null_shipment_id", pl.lit(None)),
        truth_of(by_i("invalid_status"), "invalid_status", pl.col("status")),
        truth_of(by_i("late_event"), "late_event", pl.lit("+") + pl.col("lag").cast(pl.String) + pl.lit("d")),
    ]).sort("kind", "event_id")

    return dirty.drop("i", "lag"), truth


def pick_drift_days(days: list[date], rng: np.random.Generator) -> dict[str, str]:
    """เลือก 2 วันกลางหน้าต่างให้ schema เปลี่ยน (เว้นหัวท้าย 7 วัน)"""
    middle = days[7:-7]
    a, b = sorted(rng.choice(len(middle), 2, replace=False))
    return {middle[a].isoformat(): "added courier_id", middle[b].isoformat(): "renamed status -> event_status"}


def apply_drift(part: pl.DataFrame, change: str | None, rng: np.random.Generator) -> pl.DataFrame:
    if change == "added courier_id":
        ids = pl.Series("courier_id", rng.integers(1, 51, part.height)).cast(pl.String).str.zfill(3)
        return part.with_columns(ids).with_columns(courier_id=pl.lit("CR") + pl.col("courier_id"))
    if change == "renamed status -> event_status":
        return part.rename({"status": "event_status"})
    return part
