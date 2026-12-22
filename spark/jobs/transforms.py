"""ฟังก์ชัน transform ล้วนๆ: รับ DataFrame คืน DataFrame ไม่อ่าน/เขียน storage จึงทดสอบด้วย pytest ได้"""
from pyspark.sql import Window
from pyspark.sql import functions as F

# ---------------------------------------------------------------- bronze

BRONZE_COLS = ["event_id", "shipment_id", "order_id", "status", "event_ts",
               "seller_id", "seller_state", "customer_state", "n_items",
               "order_value", "promised_ts", "schema_version", "courier_id"]


def fix_drift(df):
    if "event_status" in df.columns:                    # 2026-12-03 มีการเปลี่ยนชื่อคอลัมน์
        df = df.withColumnRenamed("event_status", "status")
    if "courier_id" not in df.columns:                  # ไฟล์ส่วนใหญ่ไม่มีคอลัมน์นี้
        df = df.withColumn("courier_id", F.lit(None).cast("string"))
    extra = set(df.columns) - set(BRONZE_COLS)
    if extra:                                           # drift แบบที่ไม่รู้จัก → หยุดทันที
        raise ValueError(f"unexpected columns: {extra}")
    return df.select(BRONZE_COLS)


# ---------------------------------------------------------------- silver

VALID_STATUS = ["created", "picked_up", "in_transit", "delivered", "cancelled"]
STATUS_TYPO = {"creatd": "created", "pickedup": "picked_up", "in-transit": "in_transit",
               "deliverd": "delivered", "canceled": "cancelled"}


def normalize_status(df):
    """DELIVERED / "delivered " / deliverd → delivered  ค่าที่แก้ไม่ได้ปล่อยไว้ให้ split_quarantine จับ"""
    s = F.lower(F.trim(F.col("status")))
    typo_map = F.create_map(*[F.lit(x) for kv in STATUS_TYPO.items() for x in kv])
    return df.withColumn("status", F.coalesce(typo_map[s], s))


def dedupe(df, key="event_id", order_by=("arrival_dt", "ingested_at")):
    """เก็บแถวแรกที่มาถึงของแต่ละ key (ต่างจาก dropDuplicates ที่เลือกแถวเองแบบสุ่ม)"""
    w = Window.partitionBy(key).orderBy(*order_by)
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))


def seller_lookup(df):
    """seller_id → seller_state จากแถวที่มีค่า (seller 1 รายอยู่รัฐเดียว: ยืนยันแล้วใน profiling)"""
    return (df.where(F.col("seller_state").isNotNull())
              .groupBy("seller_id").agg(F.first("seller_state").alias("_ss")))


def fill_seller_state(df, lookup):
    return (df.join(F.broadcast(lookup), "seller_id", "left")
              .withColumn("seller_state", F.coalesce("seller_state", "_ss"))
              .select(df.columns))


def split_quarantine(df):
    """คืน (good, bad)  bad มีคอลัมน์ dq_reason บอกว่าผิดกฎข้อไหน"""
    reason = (F.when(F.col("shipment_id").isNull(), "null_shipment_id")
               # status null → isin ได้ null ไม่ใช่ False จึงต้อง coalesce ไม่งั้นหลุดเข้า good
               .when(~F.coalesce(F.col("status").isin(VALID_STATUS), F.lit(False)), "invalid_status"))
    df = df.withColumn("dq_reason", reason)
    good = df.filter("dq_reason IS NULL").drop("dq_reason")
    bad = df.filter("dq_reason IS NOT NULL")
    return good, bad
