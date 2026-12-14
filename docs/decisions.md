# Decisions

บันทึกการตัดสินใจและปัญหาที่เจอระหว่างทำ เรียงตามเวลา

---

## D1 · ใช้ RustFS แทน MinIO

- **บริบท:** ต้องมี object storage ที่ใช้ S3 API ได้ รันบนเครื่องตัวเองด้วย Docker
- **ตัดสินใจ:** ใช้ RustFS (`rustfs/rustfs:1.0.0-beta.8`)
- **เหตุผล:** MinIO เลิกปล่อย Docker image ของ community edition ตั้งแต่ ต.ค. 2025 ส่วน RustFS รองรับ S3 API และคู่มือทางการของ Apache Polaris ก็ใช้ตัวนี้
- **ข้อแลก:** ยังเป็นเวอร์ชัน beta ต้องล็อก tag ไว้ และ console อยู่ที่ path `/rustfs/console/` ไม่ใช่ `/`

## D2 · ใช้ Spark คู่กับ Trino บน Iceberg ชุดเดียวกัน

- **ตัดสินใจ:** Spark ทำ ETL ตั้งแต่ landing ถึง bronze และ silver ส่วน Trino เป็น query engine ให้ dbt (gold), Soda และ dashboard
- **เหตุผล:**
  - Spark retry ได้ทีละ task เขียน logic ด้วย Python ได้ และมี procedure สำหรับดูแลตาราง Iceberg ครบ (`MERGE INTO`, `rewrite_data_files`, `expire_snapshots`)
  - Trino ตอบ query แบบ interactive ได้เร็ว ไม่ต้องรอ start job และใช้กับ dbt-trino / soda-trino ได้ตรงๆ
  - ทั้งสอง engine ใช้ตารางชุดเดียวกันผ่าน Iceberg REST catalog โดยไม่ต้อง copy ข้อมูล

## D3 · Iceberg REST catalog เก็บ state ใน SQLite บน volume

- **ปัญหา:** ถ้าไม่ตั้ง `CATALOG_URI` catalog จะเก็บไว้ใน memory พอ restart รายชื่อตารางหายหมด แม้ไฟล์ใน RustFS จะยังอยู่
- **ตัดสินใจ:** `CATALOG_URI=jdbc:sqlite:file:/home/iceberg/iceberg.db` และ mount volume `catalog-data` ไว้ที่ `/home/iceberg`
- **ทดสอบแล้ว:** สร้างตาราง → restart container → ตารางยังอยู่

## D4 · Volume permission ของ container ที่รันเป็น non-root

- **อาการ:** iceberg-rest ล้มด้วย `SQLITE_CANTOPEN` เมื่อ mount volume ที่ `/catalog` ตามไกด์
- **สาเหตุ:** image รันด้วย user `iceberg` (uid 1000) แต่ใน image ไม่มี path `/catalog` Docker จึงสร้าง named volume ใหม่เป็นของ root ทำให้ user `iceberg` เขียนไม่ได้
- **แก้:** mount volume ทับ path ที่มีอยู่แล้วใน image และเป็นของ user นั้น ตอน volume ยังว่าง Docker จะ copy เจ้าของเดิมมาให้ด้วย ไม่ต้องรัน container เป็น root
  - iceberg-rest: `/home/iceberg` (uid 1000)
  - spark: `/opt/spark/work-dir` (uid 185) ใช้เก็บ ivy jar cache ด้วย (`spark.jars.ivy=/opt/spark/work-dir/.ivy2`) jar ประมาณ 380 MB จึงโหลดครั้งเดียว

## D5 · พอร์ต RustFS ฝั่งเครื่องเป็น 19000 / 19001

- **ปัญหา:** พอร์ต 9000/9001 บนเครื่อง dev ถูก Jupyter kernel ใช้อยู่
- **ตัดสินใจ:** map พอร์ตฝั่งเครื่องผ่าน `.env` (`RUSTFS_API_PORT`, `RUSTFS_CONSOLE_PORT`) ส่วนภายใน Docker network ยังใช้ `rustfs:9000` เหมือนเดิม จึงไม่ต้องแก้ config ของ Spark, Trino หรือ catalog
- **ผลกระทบ:** คำสั่งที่รันจากเครื่องต้องใช้ `--endpoint-url http://localhost:19000`

## D6 · Credential อยู่ใน `.env` อย่างเดียว

- `docker-compose.yml`, `trino/catalog/iceberg.properties` และ `spark/conf/spark-defaults.conf` ไม่มี password อยู่ในไฟล์
  - Trino อ่านค่าด้วย `${ENV:S3_ACCESS_KEY}`
  - Spark (S3FileIO และ S3A) อ่านจาก env `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` ตาม default credential chain
- commit `.env.example` ไว้ให้คนที่ clone repo รู้ว่าต้องตั้ง key อะไรบ้าง

## D7 · แต่ละตารางมี engine เขียนได้ตัวเดียว

- **อาการ:** Spark อ่านตารางที่ Trino เขียนแล้วล้มด้วย `Cannot support vectorized reads for column ... with encoding DELTA_LENGTH_BYTE_ARRAY`
- **สาเหตุ:** Trino 484 เขียน Parquet ด้วย encoding แบบ v2 ซึ่ง vectorized reader ของ Iceberg 1.10.1 ใน Spark ยังไม่รองรับ (ทิศทาง Spark เขียน → Trino อ่าน ใช้ได้ปกติ)
- **ตัดสินใจ:** ไม่ปิด vectorization ทั้งระบบ เพราะจะทำให้ Spark อ่านช้าลงและตัวเลข benchmark เพี้ยน ให้ใช้กติกานี้แทน
  - bronze / silver: Spark เขียน, Trino อ่าน
  - gold: Trino (dbt) เขียน, Spark ไม่อ่าน
- **ทางออกถ้าจำเป็น:** ตั้ง table property `read.parquet.vectorization.enabled=false` เฉพาะตารางที่ Trino เขียนแล้ว Spark ต้องอ่าน

## D8 · Makefile เป็นทางเข้าหลัก

- `make up && make smoke` คือเกณฑ์ว่า stack ทำงานได้ (Spark เขียน → Trino อ่านได้ 2 แถว)
- `make smoke` รันซ้ำได้ (ลบตารางก่อนสร้างและหลังทดสอบ) และคืน exit code 1 เมื่อล้ม จึงใช้ใน CI ได้ตรงๆ
