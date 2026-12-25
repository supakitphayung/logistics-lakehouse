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

## D9 · ขนาดและช่วงของข้อมูลจำลอง: scale 14, 90 วัน, Olist ม.ค. 2017 – ส.ค. 2018

- **scale 14 (ไม่ใช่ 12 ตามไกด์):** event ที่ยังไม่เกิด ณ วันตัด (`--end`) ถูกตัดทิ้ง จึงต้องขยายมากขึ้นเพื่อให้ได้ ~5M event
- **90 วัน (ไม่ใช่ 30):** shipment ใช้เวลาหลายวันกว่าจะ delivered ถ้าหน้าต่างสั้น event ช่วงท้ายจะหายไปราว 40%
- **ตัดปี 2016 และหลัง ส.ค. 2018:** ข้อมูล Olist ช่วงนั้นบางมาก ทำให้มีวันที่ไม่มีไฟล์ และกองอยู่ที่ขอบหน้าต่าง
- **ผลข้างเคียง:** วันแรกๆ ของหน้าต่างมี event น้อย (warm-up) เพราะ order ที่ซื้อก่อนวันเริ่มไม่อยู่ในชุดข้อมูล ไม่ใช่ข้อมูลหาย

## D10 · แยกไฟล์ landing ตาม `arrival_dt` ไม่ใช่ `event_ts`

- ไฟล์รายวันแทน "สิ่งที่ระบบต้นทางส่งมาในวันนั้น" event ที่มาช้า หรือถูกส่งซ้ำ จึงอยู่ในไฟล์ของวันที่มาถึง ไม่ใช่วันที่เกิด
- bronze partition ตาม `arrival_dt` (1 ไฟล์ = 1 partition) ส่วน silver partition ตาม `days(event_ts)` (วันที่เกิดจริง ซึ่งเป็นสิ่งที่ query ใช้ filter)

## D11 · Bronze อ่านทีละไฟล์และตรวจ schema ก่อนโหลด

- **อาการ:** อ่านโฟลเดอร์ landing ทั้งก้อน Spark ใช้ schema ของไฟล์เดียว ได้ `status` = null 87,603 แถว และ `courier_id` หายไป โดยไม่มี error
- **ตัดสินใจ:** อ่านทีละวันแล้วผ่าน `fix_drift` ซึ่งรู้จัก drift ที่เคยเจอ (rename `event_status`, คอลัมน์ `courier_id`) ถ้าเจอคอลัมน์ที่ไม่รู้จักให้ล้มทันที
- **รันซ้ำได้:** เขียนด้วย `overwritePartitions()` partition ของวันนั้นถูกแทนที่ใน commit เดียว (ไฟล์เก่ายังอยู่บน S3 จนกว่าจะ `expire_snapshots`)

## D12 · Silver ใช้ `MERGE INTO ... WHEN NOT MATCHED` ไม่ใช่ append หรือ overwrite

- silver partition ตาม `event_ts` แถวจาก 1 วันของ bronze จึงกระจายหลาย partition `overwritePartitions()` จะลบข้อมูลวันเก่าที่ไม่เกี่ยวทิ้ง
- MERGE ด้วย `event_id`: ซ้ำข้ามวัน (redelivered) ถูกข้าม, มาช้า (late event) ถูก insert ลง partition ของวันที่เกิด, รันซ้ำไม่ซ้อน
- ซ้ำภายในวันเดียวกันต้อง `dedupe` ก่อน ไม่งั้น MERGE ล้มเพราะต้นทางมี key ซ้ำ
- **ข้อจำกัด:** ต้องรันเรียงวัน และแก้ logic แล้วต้อง rebuild (DROP ... PURGE แล้วรันใหม่) เพราะ MERGE ไม่อัปเดตแถวที่มีอยู่แล้ว
- dedupe ด้วย key ไม่ใช่ทุกคอลัมน์: profiling เจอแถวซ้ำวัน 2026-11-18 ที่ต่างกันแค่ `courier_id`

## D13 · กติกาของ silver: ซ่อมได้ก็ซ่อม ซ่อมไม่ได้ส่ง quarantine

| ปัญหา | การจัดการ |
|---|---|
| status ตัวพิมพ์ใหญ่ / มีช่องว่าง / สะกดผิด | normalize เป็น 5 ค่ามาตรฐาน |
| `seller_state` null | เติมจาก seller เดียวกัน (profiling ยืนยันว่า seller 1 ราย = 1 รัฐ) |
| `shipment_id` null | quarantine (`dq_reason = null_shipment_id`) |
| status ที่แก้ไม่ได้ หรือ null | quarantine (`dq_reason = invalid_status`) |

- `shipment_id` เติมจาก `"S" + order_id` ได้ (profiling ยืนยัน) แต่เลือก quarantine เพื่อให้เห็นเส้นทางของแถวที่ซ่อมไม่ได้ ถ้าเปลี่ยนใจให้ย้ายไปเป็นการซ่อม

## D14 · pytest รันใน container ของ Spark

- เครื่อง dev มี Java 23 ซึ่ง Spark 3.5 ไม่รองรับ จึงรัน pytest ด้วย python3 + pyspark ที่มากับ image (`make test`)
- pytest ลงไว้ที่ `/opt/spark/work-dir/pylib` บน volume จึงไม่หายตอน recreate container
- CI ใช้ `actions/setup-java` (17) + `pip install pyspark==3.5.*` แทน

## D15 · จำกัด RAM ของ Trino: heap 2.5 GB, container 3.5 GB

- **อาการ:** Trino ตาย (exit 137 = OOM kill) ตอน Spark รัน silver และ pytest พร้อมกัน
- **สาเหตุ:** image ของ Trino ตั้ง `-XX:MaxRAMPercentage=80` คือใช้ heap ได้ 80% ของ RAM ที่ container เห็น ซึ่งถ้าไม่จำกัดคือ RAM ทั้ง Docker VM (~7.6 GB) ส่วน Spark driver ใช้อีก 2 GB
- **ลองแล้วไม่พอ:** ใส่แค่ `mem_limit: 3g` → heap 80% = 2.4 GB + หน่วยความจำนอก heap (metaspace, thread, buffer) เกิน 3 GB ก็ยังโดน kill
- **ตัดสินใจ:**
  - `trino/jvm.config` กำหนด heap ตายตัว `-Xmx2560M` (ที่เหลือเหมือน default ของ image)
  - `mem_limit: 3584m` เหลือ ~1 GB ให้ส่วนนอก heap
  - `trino/config.properties`: `query.max-memory-per-node=1200MB` (default 30% ของ heap ไม่พอสำหรับ `count(DISTINCT)` หลายคอลัมน์บน 5M แถว)
- **ถ้าข้อมูลใหญ่ขึ้น (วันที่ 7):** เพิ่ม RAM ให้ Docker แล้วขยับ 3 ค่านี้ตามกัน

## D16 · shipment ที่ `picked_up` หลัง `delivered`: ติด flag ไม่ตัดทิ้ง

- **อาการ:** profiling (ส่วนที่ 10) เจอ shipment ที่ `picked_up` เกิดหลัง `delivered` มาจาก timestamp ของ Olist ต้นฉบับ ไม่ได้ฉีดเอง จึงไม่อยู่ใน `truth.parquet`
- **ตัวเลข:** anomaly จริง (`picked_up_ts > delivered_ts`) = **263 shipment** · อีก 112 มีเวลาเท่ากันพอดี ไม่นับเป็น anomaly (ระยะเวลา = 0 ถูกต้องแล้ว)
  - notebook นับได้ 335 เพราะเรียงตาม `event_ts` แล้วเทียบแถวก่อนหน้า กรณีเวลาเท่ากันลำดับเป็นแบบสุ่ม ตัวเลขจึงไม่แน่นอน (บน staging ได้ 340)
  - shipment ที่ลำดับผิดไม่มี event `in_transit` (generator กรองออก) ลำดับจึงผิดได้แบบเดียว: `picked_up` กับ `delivered`
- **ตัดสินใจ:** เก็บไว้และติด flag `is_sequence_anomaly` ระดับ shipment
  - ระยะเวลาแต่ละขั้น (เช่น `picked_up → delivered`) ของ shipment ที่มี flag ให้เป็น null ไม่เอามาเฉลี่ย
  - `is_late` และ on-time rate ยังนับ เพราะใช้แค่ `delivered` เทียบ `promised_ts`
- **ทำที่ gold (dbt `fact_shipments`) ไม่ใช่ silver:** ต้องเห็นทุก event ของ shipment ก่อนถึงจะรู้ว่าลำดับผิด แต่ silver รับทีละ `arrival_dt` ด้วย `MERGE ... WHEN NOT MATCHED` จึงย้อนไปแก้แถวที่ลงไปแล้วไม่ได้ (D12) และไม่ต้อง rebuild silver
- **ไม่ส่ง quarantine:** แถวพวกนี้ไม่ได้เสีย แค่ลำดับเวลาผิด และ recall ที่วัดไว้จะไม่เปลี่ยน
- **ไม่ตัดใน generator:** ต่างจากกรณี event ก่อนสั่งซื้อที่ตัดใน `generator/generate.py` ตรงที่อันนี้ใช้เป็นตัวอย่างใน README ว่า profiling เจอปัญหาที่ไม่มีใครบอกไว้ก่อน

## D17 · Iceberg REST catalog (SQLite): เปิด WAL + busy_timeout

- **อาการ:** dbt สร้าง view และ table ผ่าน Trino ไม่ได้ (`ICEBERG_CATALOG_ERROR` / `ICEBERG_COMMIT_ERROR` 500) log ของ `iceberg-rest` บอกว่า `SQLITE_BUSY: database is locked`
- **สาเหตุ:** SQLite ให้เขียนได้ทีละ connection และค่าเริ่มต้นคือ error ทันทีถ้ามีคนเขียนอยู่ Spark ส่ง request ไปที่ catalog ทีละอัน จึงไม่เจอ แต่ Trino ส่งหลายอันพร้อมกัน (เช่น commit ตารางไปพร้อมกับเช็กว่ามี view ชื่อเดียวกันไหม)
- **ตัดสินใจ:** `CATALOG_URI: jdbc:sqlite:file:/home/iceberg/iceberg.db?journal_mode=WAL&busy_timeout=10000`
  - `journal_mode=WAL`: อ่านได้ระหว่างที่มีคนเขียน
  - `busy_timeout=10000`: รอได้นานสุด 10 วินาที แทนที่จะ error ทันที
- **ผล:** dbt สร้าง table ใน `iceberg.gold` ได้ (staging, fact, dim, mart) และข้อมูลเดิมใน catalog ไม่หาย เพราะอยู่บน volume
- **view:** หลังเปิด WAL สร้าง staging เป็น `view` ได้แล้ว (ยืนยัน 2026-12-25: `SHOW CREATE VIEW iceberg.gold.stg_shipment_events`)
- **หลังเปลี่ยน materialization (table ↔ view):** `dbt test` ล้มแบบสุ่มด้วย `TABLE_NOT_FOUND` และแต่ละรอบล้มคนละ test log ของ `iceberg-rest` บอกว่ายังมีคนขอโหลด metadata ของ table ตัวเก่าที่ถูกลบไปแล้ว (`Location does not exist: .../stg_shipment_events-d91fdccb.../metadata/...`) ทั้งที่ catalog บันทึกเป็น VIEW ถูกต้อง
  - แก้: `docker compose restart iceberg-rest trino` เพื่อล้าง cache แล้วผ่านทั้งหมด (`PASS=21 WARN=1 ERROR=0`) โดยใช้ `threads: 4` เหมือนเดิม
  - สรุป: เป็น cache ค้าง ไม่ใช่ปัญหาของการรันพร้อมกัน ถ้าเปลี่ยน materialization อีก ให้ restart สองตัวนี้
- **เขียนพร้อมกันไม่ได้ (2026-12-25):** `dbt build` ที่ `threads: 4` สร้างตารางล้มไป 4 model (`SQLITE_BUSY_SNAPSHOT` / rename `__dbt_backup` ไม่สำเร็จ) ใน WAL mode connection ที่เริ่มอ่านไว้แล้วจะ upgrade ไปเขียนไม่ได้ถ้ามีคนอื่นเขียนก่อน และ `busy_timeout` ช่วยไม่ได้
  - commit ที่ล้มทำให้ cache ค้างอีก (`dim_customer` อ่านไม่ได้ ทั้งที่ catalog ชี้ไปที่ไฟล์ที่มีอยู่จริง) restart `iceberg-rest` + `trino` แล้วหาย
  - **ตัดสินใจ:** `threads: 1` ใน `dbt/profiles.yml` build ทั้งหมดยังใช้ราว 1 นาที
  - สรุป: อ่านพร้อมกันได้ (test) แต่เขียนพร้อมกันไม่ได้ ทางแก้ระยะยาวคือย้าย catalog ไป Postgres (พิจารณาตอนวันที่ 5)
- commit ที่ล้มไปตอน `SQLITE_BUSY` ทิ้งไฟล์ข้อมูลไว้ใน `s3://warehouse/gold/` ไฟล์พวกนี้ไม่เป็นอันตราย และจะลบด้วย `remove_orphan_files` ในวันที่ 7
- **ระยะยาว:** ถ้า catalog ยังล็อกอีก ให้ย้ายไปใช้ Postgres (ต้องตั้งในวันที่ 5 อยู่แล้วสำหรับ `dq_results`)

## D18 · `fact_shipments.created_ts` null ได้: test เป็น warn

- **อาการ:** test `not_null` บน `created_ts` ไม่ผ่าน 4,020 shipment
- **สาเหตุ:** event `created` ของ shipment เหล่านี้มี `shipment_id` เป็น null จึงถูกส่งไป quarantine (D13) แต่ event อื่นของ shipment เดียวกันผ่านเข้า silver ตามปกติ
  - ตัวเลขเข้ากัน: event null_shipment_id 15,179 × สัดส่วน event `created` ~27% ≈ 4,100
- **ตัดสินใจ:** ตั้ง `severity: warn`: test ยังรายงานจำนวนทุกครั้ง แต่ไม่ทำให้ pipeline หยุด
- **ผลกระทบ:** `hours_to_pickup` / `hours_total` ของ shipment เหล่านี้เป็น null และ join กับ `dim_date` ผ่าน `created_ts` ไม่ได้
- **ไม่ซ่อมที่ gold** (เช่นดึงจาก quarantine) เพราะ gold ไม่ควรอ่าน quarantine ถ้าต้องการข้อมูลครบ ให้ไปซ่อมที่ silver (เติม `shipment_id = "S" + order_id`) แล้ว rebuild
- **ยังไม่ได้ตรวจ:** shipment น้อยกว่า order 164 รายการ อาจมาจากสาเหตุเดียวกัน (order ที่มีแค่ event `created` แล้วโดนส่ง quarantine)
