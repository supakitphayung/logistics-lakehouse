from datetime import date

import pytest

from transforms import (BRONZE_COLS, dedupe, fill_seller_state, fix_drift,
                        normalize_status, seller_lookup, split_quarantine)

def rows(spark, records, schema):
    return spark.createDataFrame(records, schema)


# ---------------------------------------------------------------- fix_drift

def landing_df(spark, rename=False, courier=False, extra=None):
    cols = [c for c in BRONZE_COLS if c != "courier_id"]
    vals = [f"v_{c}" for c in cols]
    if rename:
        cols = ["event_status" if c == "status" else c for c in cols]
    if courier:
        cols, vals = cols + ["courier_id"], vals + ["CR001"]
    if extra:
        cols, vals = cols + [extra], vals + ["x"]
    return spark.createDataFrame([tuple(vals)], ", ".join(f"{c} string" for c in cols))


def test_fix_drift_normal_file_gets_null_courier(spark):
    out = fix_drift(landing_df(spark))
    assert out.columns == BRONZE_COLS
    assert out.first()["courier_id"] is None


def test_fix_drift_renamed_status(spark):
    out = fix_drift(landing_df(spark, rename=True))
    assert out.columns == BRONZE_COLS
    assert out.first()["status"] == "v_status"


def test_fix_drift_keeps_courier(spark):
    assert fix_drift(landing_df(spark, courier=True)).first()["courier_id"] == "CR001"


def test_fix_drift_unknown_column_fails(spark):
    with pytest.raises(ValueError, match="surprise"):
        fix_drift(landing_df(spark, extra="surprise"))


# ---------------------------------------------------------------- normalize_status

@pytest.mark.parametrize("raw, expected", [
    ("delivered", "delivered"),
    ("DELIVERED", "delivered"),
    ("delivered ", "delivered"),
    ("deliverd", "delivered"),
    ("IN_TRANSIT", "in_transit"),
    ("in-transit", "in_transit"),
    ("canceled", "cancelled"),
    ("lost", "lost"),              # แก้ไม่ได้ → ปล่อยไว้ให้ quarantine
])
def test_normalize_status(spark, raw, expected):
    df = rows(spark, [(raw,)], "status string")
    assert normalize_status(df).first()["status"] == expected


def test_normalize_status_keeps_null(spark):
    df = rows(spark, [(None,)], "status string")
    assert normalize_status(df).first()["status"] is None


# ---------------------------------------------------------------- dedupe

def test_dedupe_keeps_first_arrival(spark):
    df = rows(spark, [
        ("e1", date(2026, 1, 2), "redelivered"),
        ("e1", date(2026, 1, 1), "first"),
        ("e2", date(2026, 1, 1), "only"),
    ], "event_id string, arrival_dt date, ingested_at string")
    out = {r.event_id: r.ingested_at for r in dedupe(df).collect()}
    assert out == {"e1": "first", "e2": "only"}


def test_dedupe_exact_duplicates(spark):
    df = rows(spark, [("e1", date(2026, 1, 1), "t")] * 3,
              "event_id string, arrival_dt date, ingested_at string")
    assert dedupe(df).count() == 1


# ---------------------------------------------------------------- seller_state

def test_fill_seller_state(spark):
    df = rows(spark, [
        ("e1", "s1", "SP"),
        ("e2", "s1", None),     # เติมได้จาก e1
        ("e3", "s2", None),     # ไม่มีแถวอื่นของ s2 → ยัง null
    ], "event_id string, seller_id string, seller_state string")
    out = fill_seller_state(df, seller_lookup(df))
    assert out.columns == df.columns
    assert {r.event_id: r.seller_state for r in out.collect()} == {"e1": "SP", "e2": "SP", "e3": None}


# ---------------------------------------------------------------- split_quarantine

def test_split_quarantine(spark):
    df = rows(spark, [
        ("ok", "S1", "delivered"),
        ("no_ship", None, "delivered"),
        ("bad_status", "S3", "lost"),
        ("null_status", "S4", None),
    ], "event_id string, shipment_id string, status string")
    good, bad = split_quarantine(df)
    assert [r.event_id for r in good.collect()] == ["ok"]
    assert "dq_reason" not in good.columns
    assert {r.event_id: r.dq_reason for r in bad.collect()} == {
        "no_ship": "null_shipment_id",
        "bad_status": "invalid_status",
        "null_status": "invalid_status",
    }
