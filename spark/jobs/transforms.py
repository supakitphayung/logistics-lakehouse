from pyspark.sql import functions as F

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