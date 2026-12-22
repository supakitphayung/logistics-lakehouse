SHELL := /bin/bash
COMPOSE := docker compose
SPARK_SQL := $(COMPOSE) exec -T spark /opt/spark/bin/spark-sql
TRINO := $(COMPOSE) exec -T trino trino
PY := .venv/bin/python
SPARK_SUBMIT := $(COMPOSE) exec -T spark /opt/spark/bin/spark-submit
# pytest ลงไว้บน volume spark-work (ไม่หายตอน recreate container) + ให้ python3 ใน container หา pyspark เจอ
SPARK_PYPATH := /opt/spark/work-dir/pylib:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# ช่วงวันของ bronze/silver เช่น make silver START=2026-09-15 END_DT=2026-12-13 (ไม่ใส่ END_DT = วันเดียว; END ใช้กับ generator)
START ?=
# generator: เปลี่ยนได้ตอนเรียก เช่น make generate SCALE=12 END=2026-12-14
SCALE ?= 14
DAYS ?= 90
SEED ?= 42
END ?= $(shell date -u +%F)

.DEFAULT_GOAL := help
.PHONY: help venv up down ps logs smoke generate validate upload bronze silver recall test trino spark-sql pyspark s3-ls nuke

help: ## แสดงคำสั่งทั้งหมด
	@grep -E '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'

up: ## เปิดทุก service และรอจน healthy
	$(COMPOSE) up -d --wait

down: ## หยุดทุก service (ข้อมูลใน volume ยังอยู่)
	$(COMPOSE) down

ps: ## ดูสถานะ service
	$(COMPOSE) ps -a

logs: ## ดู log สด เช่น make logs s=trino
	$(COMPOSE) logs -f $(s)

smoke: ## Spark เขียนตาราง Iceberg แล้ว Trino ต้องอ่านได้ 2 แถว
	@echo "==> Spark: สร้างตารางและ INSERT 2 แถว"
	@$(SPARK_SQL) -e "\
	  CREATE NAMESPACE IF NOT EXISTS iceberg.smoke; \
	  DROP TABLE IF EXISTS iceberg.smoke.t PURGE; \
	  CREATE TABLE iceberg.smoke.t (id INT) USING iceberg; \
	  INSERT INTO iceberg.smoke.t VALUES (1), (2);" > /dev/null 2>&1 \
	  || { echo "FAIL: Spark เขียนตารางไม่ได้ ดู error ด้วย: make spark-sql"; exit 1; }
	@echo "==> Trino: อ่านตารางที่ Spark เขียน"
	@n=$$($(TRINO) --execute "SELECT count(*) FROM iceberg.smoke.t" | tr -d '"'); \
	  $(TRINO) --execute "DROP TABLE iceberg.smoke.t" > /dev/null 2>&1; \
	  if [ "$$n" = "2" ]; then echo "PASS: Trino อ่านได้ $$n แถว"; \
	  else echo "FAIL: Trino อ่านได้ '$$n' แถว (ต้องได้ 2)"; exit 1; fi

venv: ## สร้าง .venv และลง dependency ของ generator
	python3 -m venv .venv && $(PY) -m pip install -q -r generator/requirements.txt

generate: ## สร้าง shipment events + dirty data ลง data/landing แล้วตรวจทันที (CLEAN=1 = ไม่ฉีด)
	$(PY) generator/generate.py --scale $(SCALE) --days $(DAYS) --seed $(SEED) --end $(END) $(if $(CLEAN),--clean)
	@$(MAKE) --no-print-directory validate

validate: ## ตรวจว่า dirty data ใน landing ตรงกับ manifest และเฉลยทุกแถว
	$(PY) generator/validate.py

upload: ## sync data/landing ขึ้น s3://landing/ (ไฟล์ที่ไม่มีในเครื่องจะถูกลบจาก bucket)
	$(COMPOSE) run --rm -v "$(CURDIR)/data/landing:/landing:ro" --entrypoint aws create-buckets \
	  s3 sync /landing s3://landing/ --delete --only-show-errors
	@$(MAKE) --no-print-directory s3-ls b=landing | tail -n 3

bronze: ## landing → bronze เช่น make bronze START=2026-09-15 END_DT=2026-12-13
	@test -n "$(START)" || { echo "ต้องใส่ START=YYYY-MM-DD"; exit 1; }
	$(SPARK_SUBMIT) /opt/project/jobs/bronze_shipments.py --start $(START) $(if $(END_DT),--end $(END_DT))

silver: ## bronze → silver + quarantine (รันเรียงวัน) เช่น make silver START=... END_DT=...
	@test -n "$(START)" || { echo "ต้องใส่ START=YYYY-MM-DD"; exit 1; }
	$(SPARK_SUBMIT) /opt/project/jobs/silver_shipments.py --start $(START) $(if $(END_DT),--end $(END_DT))

recall: ## เทียบ silver + quarantine กับเฉลย → recall แยกตามชนิด dirty data
	@$(SPARK_SUBMIT) /opt/project/jobs/recall.py 2>/dev/null | sed -n '/^=====/,/^=====/p'

test: ## pytest ฟังก์ชัน transform (รันใน container spark)
	@$(COMPOSE) exec -T spark bash -c '\
	  export PYTHONPATH=$(SPARK_PYPATH); \
	  python3 -c "import pytest" 2>/dev/null || pip install -q --no-cache-dir --target /opt/spark/work-dir/pylib pytest; \
	  python3 -m pytest -q -p no:cacheprovider /opt/project/tests'

trino: ## เปิด Trino CLI
	$(COMPOSE) exec trino trino

spark-sql: ## เปิด spark-sql shell
	$(COMPOSE) exec spark /opt/spark/bin/spark-sql

pyspark: ## เปิด pyspark shell
	$(COMPOSE) exec spark /opt/spark/bin/pyspark

s3-ls: ## ดูไฟล์ใน bucket เช่น make s3-ls b=landing (ค่าเริ่มต้น warehouse)
	$(COMPOSE) run --rm --entrypoint aws create-buckets s3 ls --recursive s3://$(or $(b),warehouse)/

nuke: ## ลบทุก service พร้อม volume (ข้อมูลใน RustFS และ catalog หายหมด)
	@read -p "ลบข้อมูลทั้งหมดใน RustFS และ catalog? [y/N] " a; [ "$$a" = "y" ] && $(COMPOSE) down -v || echo "ยกเลิก"
