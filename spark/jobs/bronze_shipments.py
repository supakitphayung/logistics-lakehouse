import argparse
from datetime import date, timedelta
from pyspark.sql import SparkSession, functions as F
from transforms import fix_drift

TABLE = "iceberg.bronze.shipment_events"

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True)
    p.add_argument("--end")                      # ถ้าไม่ใส่ = วันเดียว
    a = p.parse_args()
    start = date.fromisoformat(a.start)
    end = date.fromisoformat(a.end or a.start)

    spark = SparkSession.builder.appName("bronze").getOrCreate()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {TABLE} (
        event_id string, shipment_id string, order_id string, status string,
        event_ts timestamp, seller_id string, seller_state string,
        customer_state string, n_items int, order_value double,
        promised_ts timestamp, schema_version int, courier_id string,
        arrival_dt date, source_file string, ingested_at timestamp)
      USING iceberg PARTITIONED BY (arrival_dt)""")

    d = start
    while d <= end:
        df = spark.read.parquet(f"s3a://landing/shipments/dt={d}/")
        out = (fix_drift(df)
               .withColumn("arrival_dt", F.lit(d))
               .withColumn("source_file", F.col("_metadata.file_path"))
               .withColumn("ingested_at", F.current_timestamp()))
        out.writeTo(TABLE).overwritePartitions()   # ← ทำให้รันซ้ำได้
        print(f"{d}: {out.count():,}")
        d += timedelta(days=1)

if __name__ == "__main__":
    main()