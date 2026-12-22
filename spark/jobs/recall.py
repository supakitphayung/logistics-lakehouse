"""วัดว่า silver + quarantine จัดการ dirty data ที่ฉีดไว้ได้ครบไหม โดยเทียบกับเฉลย _truth/truth.parquet

recall = (event_id ในเฉลยที่ถูกจัดการถูกต้อง) / (event_id ในเฉลยทั้งหมด) แยกตามชนิด
ถูกต้องแปลว่า:
  exact_dup          silver มี event_id นี้ 1 แถวพอดี
  redelivered        silver มี 1 แถว และเป็นแถวต้นฉบับ (arrival_dt ก่อนวันที่ส่งซ้ำ)
  late_event         silver มี 1 แถว และยังเป็นแถวที่มาช้า (event_ts < arrival_dt) คือไม่ถูกทิ้ง
  invalid_status     silver มี 1 แถว และ status อยู่ใน 5 ค่าที่ถูกต้อง
  null_shipment_id   อยู่ใน quarantine ด้วย dq_reason = null_shipment_id และไม่อยู่ใน silver
  null_seller_state  silver มี 1 แถว และ seller_state ไม่เป็น null (เติมสำเร็จ)
exit 1 ถ้ามีชนิดไหน recall < 100% หรือ silver มี event_id ซ้ำ
"""
import sys

from pyspark.sql import SparkSession, functions as F

from transforms import VALID_STATUS

SILVER = "iceberg.silver.shipment_events"
QUARANTINE = "iceberg.silver.shipment_events_quarantine"
TRUTH = "s3a://landing/_truth/truth.parquet"


def main():
    spark = SparkSession.builder.appName("recall").getOrCreate()

    truth = (spark.read.parquet(TRUTH)
                  .select("event_id", "kind", F.col("arrival_dt").alias("truth_dt"))
                  .dropDuplicates(["event_id", "kind"]))

    silver = (spark.table(SILVER)
                   .groupBy("event_id")
                   .agg(F.count("*").alias("n"),
                        F.first("status").alias("status"),
                        F.first("seller_state").alias("seller_state"),
                        F.first("arrival_dt").alias("arrival_dt"),
                        F.first("event_ts").alias("event_ts")))
    quarantine = (spark.table(QUARANTINE)
                       .groupBy("event_id").agg(F.first("dq_reason").alias("dq_reason")))

    j = (truth.join(silver, "event_id", "left")
              .join(quarantine, "event_id", "left")
              .withColumn("n", F.coalesce("n", F.lit(0))))

    one = F.col("n") == 1
    kind = F.col("kind")
    ok = (F.when(kind == "exact_dup", one)
           .when(kind == "redelivered", one & (F.col("arrival_dt") < F.col("truth_dt")))
           .when(kind == "late_event", one & (F.to_date("event_ts") < F.col("arrival_dt")))
           .when(kind == "invalid_status", one & F.col("status").isin(VALID_STATUS))
           .when(kind == "null_shipment_id", (F.col("n") == 0) & (F.col("dq_reason") == "null_shipment_id"))
           .when(kind == "null_seller_state", one & F.col("seller_state").isNotNull()))

    result = (j.withColumn("ok", F.coalesce(ok, F.lit(False)))
               .groupBy("kind")
               .agg(F.count("*").alias("truth"), F.sum(F.col("ok").cast("int")).alias("handled"))
               .withColumn("recall_pct", F.round(F.col("handled") / F.col("truth") * 100, 2))
               .orderBy("kind"))
    rows = result.collect()

    s = spark.table(SILVER).agg(F.count("*").alias("rows"), F.countDistinct("event_id").alias("ids")).first()
    q = spark.table(QUARANTINE).count()

    print("\n" + "=" * 60)
    print(f"{'kind':20} {'truth':>10} {'handled':>10} {'recall':>9}")
    for r in rows:
        print(f"{r.kind:20} {r.truth:>10,} {r.handled:>10,} {r.recall_pct:>8.2f}%")
    print("-" * 60)
    print(f"silver rows {s.rows:,}  distinct event_id {s.ids:,}  quarantine {q:,}")

    failed = [r.kind for r in rows if r.handled != r.truth]
    if s.rows != s.ids:
        failed.append("silver has duplicate event_id")
    print("PASS" if not failed else f"FAIL: {failed}")
    print("=" * 60)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
