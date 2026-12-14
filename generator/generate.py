"""ขยายชุดข้อมูล Olist เป็น shipment events รายวัน ฉีด dirty data แล้วเขียนเป็น Parquet ลง data/landing/

    python generator/generate.py --scale 14 --days 90 --seed 42
    python generator/generate.py --clean          # ไม่ฉีด dirty data

ผลลัพธ์:
    data/landing/shipments/dt=YYYY-MM-DD/part-0.parquet   event ที่ "มาถึง" วันนั้น (arrival date, UTC)
    data/landing/_truth/truth.parquet                     เฉลยรายแถว: event_id, kind, arrival_dt, detail
    data/landing/_manifest.json                           พารามิเตอร์ จำนวนแถว จำนวนที่ฉีด และวันที่ schema เปลี่ยน

รันด้วย --seed และ --end ชุดเดิม จะได้ไฟล์เหมือนเดิมทุกครั้ง
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import polars as pl

from inject import RATES, apply_drift, inject, pick_drift_days

ROOT = Path(__file__).resolve().parent.parent
TS_FMT = "%Y-%m-%d %H:%M:%S"
SCHEMA_VERSION = 1

# ช่วงที่ Olist มีข้อมูลหนาแน่น: ปี 2016 มีแค่หลักร้อย order (พ.ย. 2016 ไม่มีเลย) และ ก.ย.–ต.ค. 2018 เหลือ 20 order
# ถ้าเอามาด้วย ต้นหน้าต่างจะโหรงเหรงจนมีวันที่ไม่มีไฟล์
SOURCE_FROM = datetime(2017, 1, 1)
SOURCE_TO = datetime(2018, 9, 1)   # ไม่รวม

# คอลัมน์เวลาของ orders -> ชื่อใหม่ที่สั้นลง
TS_COLS = {
    "order_purchase_timestamp": "purchase_ts",
    "order_approved_at": "approved_ts",
    "order_delivered_carrier_date": "carrier_ts",
    "order_delivered_customer_date": "delivered_ts",
    "order_estimated_delivery_date": "promised_ts",
}


# ---------------------------------------------------------------------------
# 1) build_base: order ละ 1 แถว
# ---------------------------------------------------------------------------
def build_base(src: Path) -> pl.DataFrame:
    orders = (
        pl.read_csv(src / "olist_orders_dataset.csv", infer_schema=False)
        .with_columns(pl.col(c).str.to_datetime(TS_FMT, strict=True) for c in TS_COLS)
        .rename(TS_COLS | {"order_status": "status"})
    )

    # order หนึ่งมีได้หลาย item และหลาย seller -> ใช้ seller ของ item แรกเป็นผู้ส่ง
    items = (
        pl.read_csv(src / "olist_order_items_dataset.csv", schema_overrides={"price": pl.Float64, "freight_value": pl.Float64})
        .sort("order_id", "order_item_id")
        .group_by("order_id")
        .agg(
            pl.col("seller_id").first(),
            pl.len().alias("n_items"),
            (pl.col("price") + pl.col("freight_value")).sum().round(2).alias("order_value"),
        )
    )
    customers = pl.read_csv(src / "olist_customers_dataset.csv", infer_schema=False).select("customer_id", "customer_state")
    sellers = pl.read_csv(src / "olist_sellers_dataset.csv", infer_schema=False).select("seller_id", "seller_state")

    return (
        orders.join(items, on="order_id", how="inner")      # order ที่ไม่มี item (~775) ไม่มีผู้ส่ง ตัดทิ้ง
        .join(customers, on="customer_id", how="left")
        .join(sellers, on="seller_id", how="left")
        .select(
            "order_id", "status", "seller_id", "seller_state", "customer_state",
            "n_items", "order_value", *TS_COLS.values(),
        )
        .filter(pl.col("purchase_ts").is_between(SOURCE_FROM, SOURCE_TO, closed="left"))
        .sort("order_id")                                    # join ของ polars ไม่การันตีลำดับ ต้อง sort ให้สุ่มซ้ำได้
    )


# ---------------------------------------------------------------------------
# 2) scale: คูณจำนวน order และย้ายเวลามาไว้ใน N วันล่าสุด
# ---------------------------------------------------------------------------
def scale(base: pl.DataFrame, factor: int, days: int, end: datetime, rng: np.random.Generator) -> pl.DataFrame:
    copies = pl.DataFrame({"copy": pl.int_range(factor, eager=True)})
    df = base.join(copies, how="cross").sort("order_id", "copy")

    # ตำแหน่งสัมพัทธ์ของเวลาสั่งซื้อในช่วงข้อมูลเดิม (0..1) -> map เข้าหน้าต่าง N วัน
    # ทำให้แนวโน้ม (order เพิ่มขึ้นตามเวลา) ยังอยู่ แค่ถูกบีบให้สั้นลง
    p_min, p_max = base["purchase_ts"].min(), base["purchase_ts"].max()
    span_s = (p_max - p_min).total_seconds()
    window_s = days * 86_400
    start = end - timedelta(days=days)

    # สำเนาแต่ละชุดเลื่อนเวลาสุ่ม ±12 ชม. จะได้ไม่ซ้อนทับกันเป๊ะ
    jitter_s = rng.uniform(-12 * 3600, 12 * 3600, df.height)

    # ถ้าเลยขอบหน้าต่างให้สะท้อนกลับเข้ามา (ไม่ใช้ clip เพราะ clip ทำให้แถวไปกองที่ขอบเวลาเดียวกัน)
    t = pl.col("frac") * window_s + pl.col("jitter")
    t = pl.when(t < 0).then(-t).when(t >= window_s).then(2 * window_s - t - 1).otherwise(t)
    df = df.with_columns(
        frac=((pl.col("purchase_ts") - p_min).dt.total_seconds() / span_s),
        jitter=pl.Series(jitter_s),
    ).with_columns(
        new_purchase=pl.lit(start) + pl.duration(microseconds=(t * 1e6).cast(pl.Int64)),
    )

    # timestamp อื่นๆ = เวลาสั่งซื้อใหม่ + ระยะห่างเดิมจากเวลาสั่งซื้อ
    # -> ระยะเวลาขนส่งจริงของ Olist ยังอยู่ครบ (หัวใจของการวิเคราะห์ส่งช้า)
    shifted = [
        (pl.col("new_purchase") + (pl.col(c) - pl.col("purchase_ts"))).alias(c)
        for c in ("approved_ts", "carrier_ts", "delivered_ts", "promised_ts")
    ]
    return (
        df.with_columns(shifted)
        .with_columns(
            purchase_ts=pl.col("new_purchase"),
            order_id=pl.col("order_id") + "-" + pl.col("copy").cast(pl.String).str.zfill(3),
        )
        .drop("frac", "jitter", "new_purchase", "copy")
    )


# ---------------------------------------------------------------------------
# 3) explode_events: 1 order -> หลาย event ตามสถานะ
# ---------------------------------------------------------------------------
def explode_events(orders: pl.DataFrame, end: datetime, rng: np.random.Generator) -> tuple[pl.DataFrame, dict[str, int]]:
    carry = ["order_id", "purchase_ts", "seller_id", "seller_state", "customer_state", "n_items", "order_value", "promised_ts"]
    shipped_like = pl.col("status").is_in(["shipped", "delivered"])

    created = orders.select(*carry, event_ts=pl.col("purchase_ts"), status=pl.lit("created"))

    picked_up = orders.filter(shipped_like & pl.col("carrier_ts").is_not_null()).select(
        *carry, event_ts=pl.col("carrier_ts"), status=pl.lit("picked_up")
    )

    # Olist ไม่มีเวลา in_transit -> สุ่มให้อยู่ระหว่าง 20–60% ของช่วงรับของถึงส่งถึง
    # ถ้ายังไม่ส่งถึง (shipped) ใช้ 12–48 ชม. หลังรับของ
    tr = orders.filter(shipped_like & pl.col("carrier_ts").is_not_null())
    tr = tr.with_columns(
        u=pl.Series(rng.uniform(0.2, 0.6, tr.height)),
        h=pl.Series(rng.uniform(12, 48, tr.height)),
    ).filter(pl.col("delivered_ts").is_null() | (pl.col("delivered_ts") > pl.col("carrier_ts")))
    in_transit = tr.select(
        *carry,
        event_ts=pl.when(pl.col("delivered_ts").is_not_null())
        .then(pl.col("carrier_ts") + (pl.col("delivered_ts") - pl.col("carrier_ts")) * pl.col("u"))
        .otherwise(pl.col("carrier_ts") + pl.duration(seconds=pl.col("h") * 3600))
        .dt.truncate("1s"),
        status=pl.lit("in_transit"),
    )

    delivered = orders.filter((pl.col("status") == "delivered") & pl.col("delivered_ts").is_not_null()).select(
        *carry, event_ts=pl.col("delivered_ts"), status=pl.lit("delivered")
    )

    # ยกเลิก: 1–48 ชม. หลังอนุมัติ (หรือหลังสั่งซื้อ ถ้าไม่เคยอนุมัติ)
    cx = orders.filter(pl.col("status").is_in(["canceled", "unavailable"]))
    cancelled = cx.with_columns(h=pl.Series(rng.uniform(1, 48, cx.height))).select(
        *carry,
        event_ts=(pl.coalesce("approved_ts", "purchase_ts") + pl.duration(seconds=pl.col("h") * 3600)).dt.truncate("1s"),
        status=pl.lit("cancelled"),
    )

    events = pl.concat([created, picked_up, in_transit, delivered, cancelled])

    # ข้อมูลต้นทางของ Olist มีบางแถวที่ส่งให้ขนส่ง "ก่อน" สั่งซื้อ -> event ผิดลำดับ ตัดทิ้งและนับไว้
    # (ไม่ปล่อยไว้ เพราะจะปนกับ dirty data ที่ a5 ฉีดเองแล้วทำให้วัด recall ไม่ได้)
    before_purchase = pl.col("event_ts") < pl.col("purchase_ts")
    future = pl.col("event_ts") >= end   # event ที่ยังไม่เกิด ณ เวลา snapshot (เช่น ของที่ยังส่งไม่ถึง)
    dropped = events.select(
        source_anomaly=before_purchase.sum(),
        not_yet_happened=(future & ~before_purchase).sum(),
    ).row(0, named=True)

    events = (
        events.filter(~before_purchase & ~future)
        .with_columns(
            event_id=pl.col("order_id") + ":" + pl.col("status"),
            shipment_id="S" + pl.col("order_id"),
            schema_version=pl.lit(SCHEMA_VERSION, pl.Int32),
            n_items=pl.col("n_items").cast(pl.Int32),
            # เวลาในหน้าต่างใหม่เป็นเวลาสังเคราะห์ กำหนดให้เป็น UTC
            event_ts=pl.col("event_ts").dt.replace_time_zone("UTC"),
            promised_ts=pl.col("promised_ts").dt.replace_time_zone("UTC"),
        )
        .select(
            "event_id", "shipment_id", "order_id", "status", "event_ts",
            "seller_id", "seller_state", "customer_state", "n_items", "order_value", "promised_ts",
            "schema_version",
        )
        .sort("event_ts", "event_id")
    )
    return events, dropped


# ---------------------------------------------------------------------------
# 4) write_daily: แยกไฟล์ตามวันที่มาถึง (arrival_dt)
# ---------------------------------------------------------------------------
def write_daily(events: pl.DataFrame, out: Path, drift: dict[str, str], rng: np.random.Generator) -> dict[str, int]:
    target = out / "shipments"
    if target.exists():
        shutil.rmtree(target)   # ลบผลรอบก่อน กันไฟล์วันเก่าค้าง

    if "arrival_dt" not in events.columns:   # โหมด --clean: มาถึงวันเดียวกับที่เกิด
        events = events.with_columns(arrival_dt=pl.col("event_ts").dt.date())

    counts: dict[str, int] = {}
    for (dt,), part in events.partition_by("arrival_dt", as_dict=True, maintain_order=True).items():
        day = dt.isoformat()
        path = target / f"dt={day}" / "part-0.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        apply_drift(part.drop("arrival_dt"), drift.get(day), rng).write_parquet(path, compression="zstd", statistics=True)
        counts[day] = part.height
    return dict(sorted(counts.items()))


# ---------------------------------------------------------------------------
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scale", type=int, default=14, help="คูณจำนวน order กี่เท่า (14 ≈ 5 ล้าน event)")
    ap.add_argument("--days", type=int, default=90,
                    help="ย้ายข้อมูลมาไว้ใน N วันล่าสุด (สั้นเกินไป event ช่วงท้ายจะถูกตัดเยอะ เพราะส่งของเฉลี่ย ~12 วัน)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--end", type=date.fromisoformat, default=datetime.now(timezone.utc).date(),
                    help="วันสิ้นสุด (ไม่รวม) รูปแบบ YYYY-MM-DD ค่าเริ่มต้นคือวันนี้ (UTC)")
    ap.add_argument("--src", type=Path, default=ROOT / "data" / "olist")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "landing")
    ap.add_argument("--clean", action="store_true", help="ไม่ฉีด dirty data")
    args = ap.parse_args()

    t0 = time.perf_counter()
    rng = np.random.default_rng(args.seed)
    end = datetime.combine(args.end, datetime.min.time())

    base = build_base(args.src)
    print(f"base orders     : {base.height:,}")
    orders = scale(base, args.scale, args.days, end, rng)
    print(f"scaled orders   : {orders.height:,}  (x{args.scale})")
    events, dropped = explode_events(orders, end, rng)
    print(f"events          : {events.height:,}  (dropped {dropped})")
    clean_rows = events.height
    by_status = dict(events["status"].value_counts().sort("status").iter_rows())

    truth_dir = args.out / "_truth"
    if truth_dir.exists():
        shutil.rmtree(truth_dir)
    injected: dict[str, int] = {}
    drift: dict[str, str] = {}
    if not args.clean:
        last_day = args.end - timedelta(days=1)
        events, truth = inject(events, rng, last_day)
        days = sorted(events["arrival_dt"].unique().to_list())
        drift = pick_drift_days(days, rng)
        truth_dir.mkdir(parents=True)
        truth.write_parquet(truth_dir / "truth.parquet")
        injected = dict(truth["kind"].value_counts().sort("kind").iter_rows())
        print(f"injected        : {injected}")
        print(f"schema drift    : {drift}")

    per_day = write_daily(events, args.out, drift, rng)
    print(f"files written   : {len(per_day)} days  {min(per_day)} .. {max(per_day)}  rows {events.height:,}")

    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "params": {"scale": args.scale, "days": args.days, "seed": args.seed, "end": args.end.isoformat()},
        "schema_version": SCHEMA_VERSION,
        "rows": events.height,
        "clean_rows": clean_rows,
        "orders": orders.height,
        "dropped": dropped,
        "by_status": by_status,          # ก่อนฉีด
        "rates": {} if args.clean else RATES,
        "injected": injected,
        "schema_drift": drift,
        "by_day": per_day,               # ตาม arrival date หลังฉีด
    }
    (args.out / "_manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))
    print(f"done in {time.perf_counter() - t0:.1f}s -> {args.out}")


if __name__ == "__main__":
    main()
