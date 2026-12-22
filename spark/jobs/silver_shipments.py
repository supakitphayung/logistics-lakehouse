"""bronze → silver (event_id ละ 1 แถว สะอาดแล้ว) + quarantine (แถวที่ซ่อมไม่ได้)

ประมวลผลทีละ arrival_dt ตามลำดับวัน:
  normalize_status → dedupe (ซ้ำในวันเดียวกัน) → เติม seller_state → แยก quarantine
  → MERGE INTO ... WHEN NOT MATCHED (ข้ามวัน: redelivered ถูกข้าม, late event ลง partition วันที่เกิดจริง)

ต้องรันเรียงวันจากเก่าไปใหม่ ใครมาก่อนได้เก็บไว้
rebuild: DROP TABLE ... PURGE ทั้งสองตาราง แล้วรันใหม่ทั้งช่วง (MERGE ไม่อัปเดตแถวที่มีอยู่แล้ว)
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F

from transforms import (dedupe, fill_seller_state, normalize_status,
                        seller_lookup, split_quarantine)

BRONZE = "iceberg.bronze.shipment_events"
SILVER = "iceberg.silver.shipment_events"
QUARANTINE = "iceberg.silver.shipment_events_quarantine"

COLS = """event_id string, shipment_id string, order_id string, status string,
  event_ts timestamp, seller_id string, seller_state string, customer_state string,
  n_items int, order_value double, promised_ts timestamp, schema_version int,
  courier_id string, arrival_dt date, source_file string, ingested_at timestamp"""


def merge(spark, df, table):
    df.createOrReplaceTempView("batch")
    spark.sql(f"""
      MERGE INTO {table} t USING batch s
      ON t.event_id = s.event_id
      WHEN NOT MATCHED THEN INSERT *""")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True)
    p.add_argument("--end")                      # ถ้าไม่ใส่ = วันเดียว
    a = p.parse_args()
    start = date.fromisoformat(a.start)
    end = date.fromisoformat(a.end or a.start)

    spark = SparkSession.builder.appName("silver").getOrCreate()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER} ({COLS}) "
              "USING iceberg PARTITIONED BY (days(event_ts))")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {QUARANTINE} ({COLS}, dq_reason string) "
              "USING iceberg PARTITIONED BY (arrival_dt)")

    bronze = spark.table(BRONZE)
    lookup = seller_lookup(bronze).cache()       # คำนวณครั้งเดียว ใช้ทุกวัน

    d = start
    while d <= end:
        batch = bronze.where(F.col("arrival_dt") == F.lit(d))
        batch = fill_seller_state(dedupe(normalize_status(batch)), lookup).cache()
        good, bad = split_quarantine(batch)
        merge(spark, good, SILVER)
        merge(spark, bad, QUARANTINE)
        print(f"{d}: batch {batch.count():,}  quarantine {bad.count():,}")
        batch.unpersist()
        d += timedelta(days=1)


if __name__ == "__main__":
    main()
