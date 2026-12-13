# งาน 1 · Logistics Lakehouse: สรุปและคู่มือทำทีละขั้น

> เป้าหมาย: โปรเจกต์ Data Engineering สาย batch lakehouse สำหรับยื่น **CJ Express, Shopee (SPX) และ LINE MAN**
> เวลาโดยประมาณ: 16 วัน (ถ้ามีแค่ 2 สัปดาห์ ข้าม Superset ได้)

---

## 1. ภาพรวมโปรเจกต์

**โจทย์:** วิเคราะห์การส่งพัสดุของ e-commerce ว่าส่งตรงเวลาไหม ล่าช้าที่ภูมิภาคไหน และร้านค้าไหนมีปัญหา

**ข้อมูลตั้งต้น:** ชุดข้อมูล Olist Brazilian E-commerce บน Kaggle ขยายด้วย generator เป็น 5–50 ล้าน event และฉีดข้อมูลสกปรกเข้าไปเอง เพื่อพิสูจน์ว่า pipeline ตรวจจับได้

**Stack**

| ส่วน | เครื่องมือ | ตอบโจทย์ |
|---|---|---|
| Object storage | RustFS (S3-compatible) | CJ (lakehouse) |
| Table format | Apache Iceberg + REST catalog | CJ, LINE MAN |
| Processing | PySpark 3.5 | LINE MAN, Shopee |
| Query engine | Trino (ตระกูล Presto ตัวเดียวกับที่ Shopee ใช้) | Shopee |
| Modeling | dbt-trino (fact/dim, tests, docs) | Shopee |
| Data quality | Soda Core v4 + Grafana | Shopee, CJ |
| Orchestration | Airflow | ทุกที่ |
| CI | GitHub Actions | ทุกที่ |

**Flow**

```
Generator → RustFS landing (Parquet รายวัน)
          → Spark → bronze (Iceberg, append)   → [Soda: วัดความสกปรก ไม่หยุด pipeline]
          → Spark → silver (Iceberg, MERGE)    → [Soda: ถ้าไม่ผ่าน หยุด pipeline]
          → dbt on Trino → gold marts → Dashboard
ผล Soda ทุก check → Postgres (dq_results) → Grafana dashboard + alert
```

**4 จุดที่ต้องโชว์ใน README**

1. ตารางเทียบก่อนและหลังจูน query (partition `day(order_ts)` และ compaction) พร้อมตัวเลขจริง
2. ข้อมูลสกปรกที่ฉีดเข้าไปถูกตรวจเจอครบ วัดเป็น recall จากไฟล์เฉลย
3. event ที่มาช้าถูกอัปเดตด้วย `MERGE INTO` โดยไม่ต้องรันข้อมูลใหม่ทั้งหมด
4. ตารางพร้อมให้ AI ใช้ต่อ: มี description ทุกคอลัมน์และ lineage จาก dbt docs

---

## 2. เรื่องที่ต้องรู้ก่อนเริ่ม

- **ใช้ RustFS แทน MinIO:** MinIO เลิกปล่อย Docker image ของ community edition ไปตั้งแต่ ต.ค. 2025 คำสั่ง `docker pull minio/minio` จึงใช้ไม่ได้แล้ว ส่วน RustFS รองรับ S3 API และ Apache Polaris ก็ใช้ในคู่มือทางการ (จดเหตุผลไว้ใน `docs/decisions.md` เอาไปเล่าตอนสัมภาษณ์ได้)
- **Soda Core v4 เปลี่ยนวิธีเขียนเป็น Data Contracts:** แพ็กเกจชื่อ `soda-trino` บทความเก่าที่ใช้ `checks for ...` เป็นแบบ v3 อย่าเอามาปนกัน
- **RAM:** ทั้ง stack ใช้ประมาณ 10–12 GB ถ้าเครื่องมี 8 GB ให้เปิดเฉพาะ service ที่ใช้อยู่ และพัฒนาที่ขนาดประมาณ 5 ล้านแถวก่อน

---

## 3. Setup ทีละขั้น (วันที่ 1–3)

### a1. สร้าง repo และโครงโฟลเดอร์

```
logistics-lakehouse/
├── docker-compose.yml
├── .env                  # credential ของ dev (ใส่ใน .gitignore)
├── Makefile              # make up / make smoke / make generate
├── trino/catalog/iceberg.properties
├── spark/conf/spark-defaults.conf
├── spark/jobs/
├── generator/
├── dbt/  airflow/  soda/
├── data/                 # ใส่ใน .gitignore
└── docs/                 # decisions.md, diagram, benchmark
```

- [x] ใส่ `data/` และ `.env` ใน `.gitignore` ตั้งแต่ commit แรก
- [ ] เริ่มเขียน `docs/decisions.md`

**เสร็จเมื่อ:** push repo ที่มีโครงนี้ขึ้น GitHub แล้ว

### a2. โหลดชุดข้อมูล Olist

```bash
pip install kaggle
# kaggle.com → Settings → API → Create New Token
# เอาไฟล์ไปไว้ที่ ~/.kaggle/kaggle.json แล้วรัน chmod 600 ~/.kaggle/kaggle.json
kaggle datasets download -d olistbr/brazilian-ecommerce -p data/olist --unzip
```

ไฟล์ที่ใช้: `olist_orders_dataset.csv`, `olist_order_items_dataset.csv`, `olist_customers_dataset.csv`, `olist_sellers_dataset.csv`

**เสร็จเมื่อ:** โหลด orders ได้ประมาณ 99k แถว และจดไว้ว่าคอลัมน์เวลาแต่ละตัวมี null กี่ % คอลัมน์ `order_delivered_customer_date` มี null อยู่แล้วตั้งแต่ต้น จะได้ไม่สับสนกับ null ที่ฉีดเอง

### a3. docker-compose: RustFS + Iceberg REST + Spark + Trino

ทำทีละ service แล้วทดสอบทีละตัว

```yaml
services:
  rustfs:
    image: rustfs/rustfs:1.0.0-beta.8      # เช็ก tag ล่าสุดบน Docker Hub
    environment:
      RUSTFS_ACCESS_KEY: admin
      RUSTFS_SECRET_KEY: password
      RUSTFS_VOLUMES: /data
      RUSTFS_ADDRESS: ":9000"
      RUSTFS_CONSOLE_ENABLE: "true"
      RUSTFS_CONSOLE_ADDRESS: ":9001"
    ports: ["9000:9000", "9001:9001"]
    volumes: [rustfs-data:/data]
    healthcheck:
      test: ["CMD-SHELL", "curl --fail http://127.0.0.1:9000/health"]
      interval: 10s
      retries: 10

  create-buckets:
    image: amazon/aws-cli:2.42.6
    depends_on: { rustfs: { condition: service_healthy } }
    environment:
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password
      AWS_ENDPOINT_URL: http://rustfs:9000
      AWS_REGION: us-east-1
    entrypoint: ["/bin/sh", "-c",
      "aws s3 mb s3://warehouse || true; aws s3 mb s3://landing || true"]

  iceberg-rest:
    image: apache/iceberg-rest-fixture:1.10.1
    depends_on: { create-buckets: { condition: service_completed_successfully } }
    environment:
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password
      AWS_REGION: us-east-1
      CATALOG_WAREHOUSE: s3://warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://rustfs:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"
      CATALOG_URI: jdbc:sqlite:file:/catalog/iceberg.db   # เก็บ catalog ลงไฟล์ ไม่หายตอน restart
    volumes: [catalog-data:/catalog]
    ports: ["8181:8181"]

  trino:
    image: trinodb/trino:latest            # ทำงานได้แล้วค่อยล็อกเลขเวอร์ชัน
    depends_on: [iceberg-rest]
    ports: ["8080:8080"]
    volumes: ["./trino/catalog:/etc/trino/catalog"]

  spark:
    image: spark:3.5.8-java17-python3
    command: ["sleep", "infinity"]
    environment:
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: password
      AWS_REGION: us-east-1
    volumes:
      - ./spark/conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf
      - ./spark/jobs:/opt/project/jobs
    ports: ["4040:4040"]

volumes: { rustfs-data: {}, catalog-data: {} }
```

**`trino/catalog/iceberg.properties`**

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
iceberg.rest-catalog.warehouse=s3://warehouse/
fs.s3.enabled=true
s3.endpoint=http://rustfs:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=admin
s3.aws-secret-key=password
```

> ถ้า Trino start ไม่ขึ้นเพราะไม่รู้จัก `fs.s3.enabled` ให้เปลี่ยนเป็นชื่อเก่า `fs.native-s3.enabled=true`

**`spark/conf/spark-defaults.conf`**

```properties
spark.jars.packages  org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1,org.apache.iceberg:iceberg-aws-bundle:1.10.1,org.apache.hadoop:hadoop-aws:3.3.4
spark.jars.ivy       /tmp/.ivy2
spark.driver.memory  2g
spark.sql.extensions org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.defaultCatalog                     iceberg
spark.sql.catalog.iceberg                    org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg.type               rest
spark.sql.catalog.iceberg.uri                http://iceberg-rest:8181
spark.sql.catalog.iceberg.warehouse          s3://warehouse/
spark.sql.catalog.iceberg.io-impl            org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.iceberg.s3.endpoint        http://rustfs:9000
spark.sql.catalog.iceberg.s3.path-style-access true
spark.hadoop.fs.s3a.endpoint                 http://rustfs:9000
spark.hadoop.fs.s3a.path.style.access        true
spark.hadoop.fs.s3a.access.key               admin
spark.hadoop.fs.s3a.secret.key               password
spark.hadoop.fs.s3a.connection.ssl.enabled   false
```

- **ทำไมต้องตั้ง S3 สองชุด:** Iceberg ใช้ S3FileIO ของตัวเองกับตาราง ส่วนการอ่านไฟล์ดิบจาก bucket `landing` ด้วย `s3a://` ต้องใช้ hadoop-aws
- **`spark.jars.ivy=/tmp/.ivy2`:** image ของ Spark รันด้วย user `spark` ที่เขียนโฟลเดอร์ home ไม่ได้ ถ้าไม่ตั้ง การดาวน์โหลด jar จะ error

**Smoke test (เกณฑ์ว่าข้อ a3 เสร็จ)**

```bash
docker compose up -d
docker compose exec spark /opt/spark/bin/spark-sql -e "
  CREATE NAMESPACE IF NOT EXISTS iceberg.smoke;
  CREATE TABLE IF NOT EXISTS iceberg.smoke.t (id INT) USING iceberg;
  INSERT INTO iceberg.smoke.t VALUES (1), (2);"
docker compose exec trino trino --execute "SELECT * FROM iceberg.smoke.t"
```

**เสร็จเมื่อ:** Trino คืนผลมา 2 แถว

**ถ้าเจอปัญหา**

| อาการ | ทางแก้ |
|---|---|
| iceberg-rest เขียน `/catalog` ไม่ได้ (permission) | ลบ `CATALOG_URI` ไปใช้แบบ in-memory ชั่วคราว และเขียนสคริปต์สร้างตารางให้รันซ้ำได้ |
| Trino ขึ้น error 403 หรือ endpoint ผิด | เช็กว่าตั้ง path-style access ครบทั้ง Trino, Spark และ iceberg-rest |
| RAM ไม่พอ | `docker compose stop spark` ตอนไม่ได้ใช้ |

### a4. เขียน generator ขยายข้อมูล Olist

ใช้ **polars** แบ่งเป็น 4 ฟังก์ชัน

1. **`build_base()`:** join orders, items, customers, sellers ให้ได้ order ละ 1 แถว พร้อม `seller_state`, `customer_state` และ timestamp ทั้ง 4 ตัว
2. **`scale(base, factor)`:** คูณจำนวน order ให้แต่ละสำเนามี `order_id` ใหม่และสุ่มเลื่อนเวลาเล็กน้อย แล้ว **ย้ายช่วงเวลาทั้งหมดมาเป็น N วันล่าสุด** เพื่อให้ freshness check ใช้งานได้
3. **`explode_events()`:** แตก 1 order เป็นหลาย event `created → picked_up → in_transit → delivered` (หรือ `cancelled`) แต่ละ event มี `event_id`, `shipment_id`, `order_id`, `status`, `event_ts`, `schema_version`
4. **`write_daily()`:** เขียน `data/landing/shipments/dt=YYYY-MM-DD/part-0.parquet` แยกวันละไฟล์

ใส่ `--scale`, `--days`, `--seed` เป็น argument ข้อมูลจะได้สร้างซ้ำได้เหมือนเดิม

| scale | ประมาณจำนวน event | ใช้ตอน |
|---|---|---|
| 12 | 5 ล้าน | พัฒนา |
| 125 | 50 ล้าน | benchmark |

**เสร็จเมื่อ:** ได้ประมาณ 5 ล้านแถว และอัปขึ้น RustFS ได้

```bash
aws s3 sync data/landing s3://landing/ --endpoint-url http://localhost:9000
```

### a5. ฉีด dirty data และเก็บ log

หลักการสำคัญคือต้องเก็บ **เฉลยรายแถว** ไว้ด้วย ไม่ใช่แค่จำนวนแถว

| ชนิด | วิธีฉีด | อัตราแนะนำ |
|---|---|---|
| แถวซ้ำแบบตรงทุกคอลัมน์ | สุ่มแถวมาคัดลอกซ้ำ | 2% |
| ส่ง event ซ้ำ | `event_id` เดิม แต่อยู่ในไฟล์ของวันถัดไป | 0.5% |
| null | `seller_state` / `shipment_id` เป็น null | 1% / 0.3% |
| สถานะผิดรูปแบบ | เช่น `DELIVERED`, `deliverd` | 0.2% |
| event มาช้า | `event_ts` เป็นวัน d แต่อยู่ในไฟล์ของวัน d+1 ถึง d+3 | 1% |
| schema drift | 1 วันมีคอลัมน์ใหม่ `courier_id` และอีก 1 วันเปลี่ยนชื่อ `status` เป็น `event_status` | 2 วัน |

**โค้ดแกนหลัก**

```python
def inject(events: pl.DataFrame, rng, rates) -> tuple[pl.DataFrame, pl.DataFrame]:
    truth = []
    n = events.height

    dup_idx = rng.choice(n, int(n * rates["dup"]), replace=False)
    dups = events[dup_idx]
    truth.append(dups.select("event_id").with_columns(pl.lit("exact_dup").alias("kind")))

    null_idx = rng.choice(n, int(n * rates["null_seller_state"]), replace=False)
    events = events.with_row_index("i").with_columns(
        pl.when(pl.col("i").is_in(null_idx)).then(None)
          .otherwise(pl.col("seller_state")).alias("seller_state")
    ).drop("i")
    truth.append(events[null_idx].select("event_id").with_columns(pl.lit("null_seller_state").alias("kind")))
    # ... ทำแบบเดียวกันกับ invalid_status และ late_event

    return pl.concat([events, dups]), pl.concat(truth)
```

**ผลที่ได้**

- `data/landing/_truth/truth.parquet`: เก็บ `event_id` และ `kind` ของทุกแถวที่ฉีด
- `data/landing/_manifest.json`: สรุปจำนวน เช่น

```json
{"rows": 5012345, "seed": 42,
 "injected": {"exact_dup": 100246, "null_seller_state": 50123},
 "schema_drift": {"2026-12-03": "added courier_id"}}
```

**เสร็จเมื่อ:** `generator/validate.py` อ่านไฟล์ใน landing ใหม่ นับแถวซ้ำ null และสถานะผิด แล้วตัวเลขตรงกับ manifest ทุกตัว ถ้าไม่ตรง ให้แก้ generator ก่อนไปทำ Spark

---

## 4. ขั้นถัดไป (วันที่ 4–16) แบบย่อ

**Spark: bronze → silver (วันที่ 4–7)**
- อ่านไฟล์จาก landing เขียนเป็นตาราง Iceberg ชั้น bronze แบบ append และเพิ่มคอลัมน์ `ingested_at`
- dedupe ด้วย window function
- ใช้ `MERGE INTO` จัดการ event ที่มาช้า
- รองรับ schema evolution
- เขียน unit test ด้วย pytest

**dbt: gold (วันที่ 8–10)**
- ทำ staging models
- สร้าง `fact_shipments`, `dim_seller`, `dim_customer`, `dim_date`
- สร้าง mart on-time rate
- ใส่ tests, source freshness และ description ทุกคอลัมน์

**Orchestration และ monitoring (วันที่ 11–13)**
- เขียน Airflow DAG
- ทำ Soda contracts และ Grafana (รายละเอียดในหัวข้อ 5)
- Superset ถ้ามีเวลา

**Showcase (วันที่ 14–16)**
- ขยายข้อมูลเป็น 50 ล้านแถว
- วัดเวลา query ก่อนและหลังทำ partition และ compaction
- ตั้ง GitHub Actions
- เขียน README พร้อมภาพ

---

## 5. Data quality monitoring ด้วย Soda + Grafana

### 5.1 ต่อ Soda กับ Trino

```bash
pip install soda-trino
```

`soda/ds_config.yml`

```yaml
type: trino
name: lakehouse
connection:
  host: trino
  catalog: iceberg
  port: 8080
  http_scheme: http
  auth_type: NoAuthentication
```

ทดสอบ: `soda data-source test -ds soda/ds_config.yml`

### 5.2 Contract ของชั้น silver

`soda/contracts/silver_shipments.yml`

```yaml
dataset: lakehouse/iceberg/silver/shipments
checks:
  - row_count:
  - freshness:
      column: ingested_at
      threshold:
        unit: hour
        must_be_less_than: 24
  - duplicate:
      columns: ['order_id', 'event_ts', 'status']
columns:
  - name: shipment_id
    checks:
      - missing:
      - duplicate:
  - name: status
    checks:
      - invalid:
          valid_values: ['created', 'picked_up', 'in_transit', 'delivered', 'cancelled']
  - name: seller_state
    checks:
      - missing:
          threshold:
            metric: percent
            must_be_less_than: 1
```

- ชื่อ dataset เขียนเป็น `datasource/db/schema/dataset` สำหรับ Trino ส่วน db น่าจะเป็นชื่อ catalog ให้ลองกับตารางเล็กก่อนเพื่อยืนยัน
- ใช้ freshness กับ `ingested_at` ไม่ใช้กับเวลาของ order
- ทำ `bronze_shipments.yml` ด้วย check ชุดเดียวกัน ฝั่งนี้คาดไว้แล้วว่าไม่ผ่าน เพราะใช้วัดปริมาณข้อมูลสกปรก

ลองรันด้วยมือ:

```bash
soda contract verify -ds soda/ds_config.yml -c soda/contracts/silver_shipments.yml
```

### 5.3 ตารางเก็บผล (Postgres แยกจาก metadata ของ Airflow)

```sql
CREATE TABLE dq_results (
  run_id text, run_ts timestamptz, layer text, dataset text,
  check_name text, check_type text, column_name text,
  outcome text, threshold text, metrics jsonb
);
```

### 5.4 สคริปต์รัน contract แล้วบันทึกผล

`dq/run_dq.py`

```python
import json, uuid, datetime as dt
import psycopg
from soda_core.contracts import verify_contract_locally

DQ_DB = "postgresql://dq:dq@postgres-dq:5432/dq"

def run(contract: str, layer: str, fail_pipeline: bool):
    res = verify_contract_locally(
        data_source_file_path="soda/ds_config.yml",
        contract_file_path=contract,
        publish=False,
    )
    run_id, now = str(uuid.uuid4()), dt.datetime.now(dt.timezone.utc)
    rows = []
    for cvr in res.contract_verification_results:
        for cr in cvr.check_results:
            rows.append((
                run_id, now, layer, cvr.contract.dataset_name,
                cr.check.name, cr.check.type, cr.check.column_name,
                getattr(cr.outcome, "name", str(cr.outcome)),
                str(cr.threshold_value),
                json.dumps(cr.diagnostic_metric_values, default=str),
            ))
    with psycopg.connect(DQ_DB) as con:
        con.cursor().executemany(
            "INSERT INTO dq_results VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", rows)
    if fail_pipeline and not res.is_ok:
        raise RuntimeError(res.get_errors_str() or f"{layer} contract failed")
```

รันครั้งแรกให้ `print(cr.diagnostic_metric_values)` ดูก่อนว่ามี key อะไร จะได้เอาไปใช้ใน Grafana

### 5.5 ต่อเข้า Airflow

```python
from airflow.sdk import task   # Airflow 3 (ถ้าเป็น Airflow 2 ใช้ airflow.decorators)

@task.virtualenv(requirements=["soda-trino", "psycopg[binary]"])
def dq_bronze():
    from dq.run_dq import run
    run("soda/contracts/bronze_shipments.yml", "bronze", fail_pipeline=False)

@task.virtualenv(requirements=["soda-trino", "psycopg[binary]"])
def dq_silver():
    from dq.run_dq import run
    run("soda/contracts/silver_shipments.yml", "silver", fail_pipeline=True)

spark_bronze >> dq_bronze() >> spark_silver >> dq_silver() >> dbt_gold
```

ใช้ `@task.virtualenv` เพราะไลบรารีของ Soda มักชนเวอร์ชันกับไลบรารีของ Airflow

### 5.6 Grafana

`grafana/provisioning/datasources/dq.yml`

```yaml
apiVersion: 1
datasources:
  - name: dq
    type: grafana-postgresql-datasource
    url: postgres-dq:5432
    user: dq
    jsonData: { database: dq, sslmode: disable }
    secureJsonData: { password: dq }
```

**Panel**

```sql
-- 1) Stat: % check ที่ผ่านในรอบล่าสุดของ silver
SELECT 100.0 * avg((outcome = 'PASSED')::int) AS pass_rate
FROM dq_results
WHERE run_id = (SELECT run_id FROM dq_results WHERE layer = 'silver'
                ORDER BY run_ts DESC LIMIT 1);

-- 2) Time series: จำนวน check ที่ไม่ผ่านต่อรอบ แยก bronze กับ silver
SELECT run_ts AS time, layer,
       count(*) FILTER (WHERE outcome = 'FAILED') AS failed
FROM dq_results
WHERE $__timeFilter(run_ts)
GROUP BY 1, 2 ORDER BY 1;

-- 3) Table: ผลรอบล่าสุดของทุก check
SELECT DISTINCT ON (layer, check_name, column_name)
       layer, check_name, column_name, outcome, threshold, metrics, run_ts
FROM dq_results
ORDER BY layer, check_name, column_name, run_ts DESC;
```

Panel ที่ใช้โชว์ได้ดีที่สุด: จำนวนแถวซ้ำใน bronze เทียบกับ silver วางคู่กับตัวเลขใน manifest ของ generator

**Alert**
- **Silver ไม่ผ่าน:** `failed > 0` ในชั้น silver
- **Pipeline หยุดรัน:** `now() - max(run_ts) > interval '26 hours'`
- **ช่องทางแจ้งเตือน:** webhook ของ Discord หรือ Slack

---

## 6. Checklist ก่อนส่งงาน

- [ ] README มี architecture diagram, วิธีรัน (`make up`) และหัวข้อ Problem / What I built / What I learned
- [ ] ตาราง benchmark ก่อนและหลังจูน พร้อมตัวเลขจริง
- [ ] ภาพ Grafana ที่เห็นว่า bronze สกปรกแต่ silver สะอาด และภาพ alert
- [ ] ตาราง recall: จำนวนที่ฉีดเทียบกับจำนวนที่ตรวจเจอ แยกตามชนิด
- [ ] `docs/decisions.md` อธิบายเหตุผลที่เลือกเครื่องมือแต่ละตัว
- [ ] Bullet ในเรซูเม่ใส่ตัวเลขจริง

> Built a logistics lakehouse on Spark, Iceberg and Trino processing 50M+ synthetic shipment events. Cut query time X% via partitioning and compaction, and caught 100% of injected duplicates and late events with automated data quality checks.

---

## แหล่งอ้างอิง

- MinIO เลิกปล่อย image ของ community edition: https://itsfoss.com/news/minio-moves-away-from-open-source/
- Apache Polaris + Trino + RustFS: https://polaris.apache.org/guides/trino/
- Iceberg REST fixture image: https://hub.docker.com/r/apache/iceberg-rest-fixture
- Soda Core กับ Trino: https://docs.soda.io/reference/data-source-reference-for-soda-core/trino
- Soda Contract Language: https://docs.soda.io/reference/contract-language-reference
- Soda Python API: https://docs.soda.io/reference/soda-apis/python-api
- ชุดข้อมูล Olist: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
