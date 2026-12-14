"""ตรวจว่า dirty data ใน landing ตรงกับ manifest และเฉลย

    python generator/validate.py

นับจากไฟล์ Parquet โดยตรงด้วยกติกาของตัวเอง (ไม่ import โค้ดจาก inject.py)
แล้วเทียบกับ _manifest.json และ _truth/truth.parquet ถ้าไม่ตรงแม้แต่ตัวเดียวจะ exit 1
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
LANDING = ROOT / "data" / "landing"
VALID_STATUS = ["created", "picked_up", "in_transit", "delivered", "cancelled"]
BASE_COLS = [
    "event_id", "shipment_id", "order_id", "status", "event_ts",
    "seller_id", "seller_state", "customer_state", "n_items", "order_value", "promised_ts",
    "schema_version",
]


def load(landing: Path) -> tuple[pl.DataFrame, dict[str, str]]:
    """อ่านทีละไฟล์ (schema ไม่เหมือนกันทุกวัน) จด schema ที่เพี้ยน แล้วปรับให้เป็นรูปเดียวกัน"""
    parts, drift = [], {}
    for f in sorted((landing / "shipments").glob("dt=*/part-0.parquet")):
        day = f.parent.name.removeprefix("dt=")
        df = pl.read_parquet(f)
        cols = df.columns
        if cols != BASE_COLS:
            added = [c for c in cols if c not in BASE_COLS]
            missing = [c for c in BASE_COLS if c not in cols]
            if added == ["courier_id"] and not missing:
                drift[day] = "added courier_id"
            elif added == ["event_status"] and missing == ["status"]:
                drift[day] = "renamed status -> event_status"
            else:
                drift[day] = f"unexpected: +{added} -{missing}"
        df = df.rename({"event_status": "status"}, strict=False).select(BASE_COLS)
        parts.append(df.with_columns(dt=pl.lit(day).str.to_date()))
    return pl.concat(parts), drift


def detect(ev: pl.DataFrame) -> dict[str, pl.Series]:
    """คืน event_id ของแถวที่ตรวจเจอ แยกตามชนิด (ซ้ำได้ ถ้า event เดียวกันโดนหลายครั้ง)"""
    # แถวซ้ำทุกคอลัมน์ในไฟล์เดียวกัน: จำนวนแถว - จำนวนแถวที่ไม่ซ้ำ
    exact_dup = ev.filter(ev.is_duplicated()).group_by(ev.columns).agg(n=pl.len() - 1).select(
        pl.col("event_id").repeat_by("n").explode(empty_as_null=False)
    )["event_id"]

    # หลังตัดแถวซ้ำในไฟล์เดียวกัน ถ้า event_id เดียวกันอยู่หลายวัน
    # วันแรกที่เจอคือของจริง วันต่อๆ ไปคือ redelivered
    one_per_file = ev.unique(["event_id", "dt"])
    first_seen = one_per_file.group_by("event_id").agg(first_dt=pl.col("dt").min())
    one_per_file = one_per_file.join(first_seen, on="event_id")
    redelivered = one_per_file.filter(pl.col("dt") > pl.col("first_dt"))["event_id"]

    # มาช้า: ครั้งแรกที่มาถึงอยู่หลังวันที่เกิดจริง
    late_event = one_per_file.filter(
        (pl.col("dt") == pl.col("first_dt")) & (pl.col("event_ts").dt.date() < pl.col("dt"))
    )["event_id"]

    one = ev.unique(["event_id"])   # null / สถานะผิด นับครั้งเดียวต่อ event (แถวซ้ำไม่ได้ถูกฉีดชนิดอื่นอยู่แล้ว)
    return {
        "exact_dup": exact_dup,
        "redelivered": redelivered,
        "late_event": late_event,
        "null_seller_state": one.filter(pl.col("seller_state").is_null())["event_id"],
        "null_shipment_id": one.filter(pl.col("shipment_id").is_null())["event_id"],
        "invalid_status": one.filter(~pl.col("status").is_in(VALID_STATUS))["event_id"],
    }


def main() -> int:
    manifest = json.loads((LANDING / "_manifest.json").read_text())
    truth_path = LANDING / "_truth" / "truth.parquet"
    truth = pl.read_parquet(truth_path) if truth_path.exists() else pl.DataFrame(
        schema={"event_id": pl.String, "kind": pl.String}
    )

    ev, drift = load(LANDING)
    found = detect(ev)

    # จำนวนต้องตรงทั้ง 3 ทาง และ event_id ที่ตรวจเจอต้องตรงกับเฉลยทุกแถว (เทียบแบบ multiset)
    ok = True
    print(f"{'kind':<20}{'found':>10}{'manifest':>10}{'truth':>10}{'same ids':>10}")
    for kind in sorted(found):
        exp_ids = truth.filter(pl.col("kind") == kind)["event_id"].sort()
        got_ids = found[kind].sort()
        exp = manifest["injected"].get(kind, 0)
        same_ids = got_ids.len() == exp_ids.len() and (got_ids == exp_ids).all()
        good = got_ids.len() == exp == exp_ids.len() and same_ids
        ok &= good
        print(f"{kind:<20}{got_ids.len():>10,}{exp:>10,}{exp_ids.len():>10,}{str(same_ids):>10}  {'OK' if good else 'MISMATCH'}")

    rows_ok = ev.height == manifest["rows"]
    ok &= rows_ok
    print(f"{'rows':<20}{ev.height:>10,}{manifest['rows']:>10,}{'':>10}  {'OK' if rows_ok else 'MISMATCH'}")

    drift_ok = drift == manifest["schema_drift"]
    ok &= drift_ok
    print(f"schema drift        found={drift}\n                    manifest={manifest['schema_drift']}  {'OK' if drift_ok else 'MISMATCH'}")

    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
