from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from tripwh import transform as t  # noqa: E402


def rows(df):
    return [r.asDict() for r in df.collect()]


def reasons(df):
    return {r["trip_id"]: r["reject_reason"] for r in t.with_reject_reason(t.parse(df)).collect()}


# ---------------------------------------------------------------- parse

def test_parse_casts_types(make_raw):
    r = rows(t.parse(make_raw({})))[0]
    assert r["pickup_zone_id"] == 1
    assert r["distance_km"] == 8.4
    assert r["fare_amount"] == Decimal("21.50")
    assert r["pickup_ts"].year == 2026


def test_parse_trims_whitespace(make_raw):
    r = rows(t.parse(make_raw({"trip_id": "  T9  ", "driver_id": " D002"})))[0]
    assert (r["trip_id"], r["driver_id"]) == ("T9", "D002")


@pytest.mark.parametrize("raw,expected", [
    (" Card", "card"), ("CASH ", "cash"), ("Wallet", "wallet"), ("card", "card"),
])
def test_parse_normalises_payment_case(make_raw, raw, expected):
    assert rows(t.parse(make_raw({"payment_type": raw})))[0]["payment_type"] == expected


def test_parse_blank_string_becomes_null(make_raw):
    assert rows(t.parse(make_raw({"trip_id": "   "})))[0]["trip_id"] is None


def test_parse_missing_tip_defaults_to_zero(make_raw):
    assert rows(t.parse(make_raw({"tip_amount": ""})))[0]["tip_amount"] == Decimal("0.00")


@pytest.mark.parametrize("bad", ["2026-13-45 99:00:00", "yesterday", "", "01/02/2026 10:00"])
def test_parse_bad_timestamp_is_null_not_an_error(make_raw, bad):
    assert rows(t.parse(make_raw({"pickup_ts": bad})))[0]["pickup_ts"] is None


def test_parse_non_numeric_fare_is_null(make_raw):
    assert rows(t.parse(make_raw({"fare_amount": "twelve"})))[0]["fare_amount"] is None


# ---------------------------------------------------------------- reject rules

def test_valid_row_has_no_reject_reason(make_raw):
    assert reasons(make_raw({})) == {"T1": None}


@pytest.mark.parametrize("override,expected", [
    ({"trip_id": ""}, "missing_trip_id"),
    ({"driver_id": ""}, "missing_driver"),
    ({"pickup_ts": "nonsense"}, "bad_timestamp"),
    ({"dropoff_ts": ""}, "bad_timestamp"),
    ({"dropoff_ts": "2026-01-05 08:00:00"}, "non_positive_duration"),
    ({"dropoff_ts": "2026-01-05 09:00:00"}, "non_positive_duration"),
    ({"fare_amount": "-4.00"}, "bad_fare"),
    ({"fare_amount": ""}, "bad_fare"),
    ({"distance_km": "-1"}, "bad_distance"),
    ({"distance_km": "250"}, "bad_distance"),
    ({"distance_km": "abc"}, "bad_distance"),
    ({"payment_type": "bitcoin"}, "bad_payment_type"),
    ({"payment_type": ""}, "bad_payment_type"),
    ({"status": "refunded"}, "bad_status"),
])
def test_reject_reason(make_raw, override, expected):
    out = reasons(make_raw({"trip_id": "X", **override}))
    assert out["X" if override.get("trip_id", "X") else None] == expected


def test_distance_at_the_limit_is_kept(make_raw):
    assert reasons(make_raw({"distance_km": "200"}))["T1"] is None


def test_zero_fare_is_allowed_for_cancelled_trips(make_raw):
    assert reasons(make_raw({"fare_amount": "0.00", "status": "cancelled"}))["T1"] is None


def test_first_failing_rule_names_the_row(make_raw):
    out = reasons(make_raw({"trip_id": "X", "fare_amount": "-1", "payment_type": "bitcoin"}))
    assert out["X"] == "bad_fare"


def test_reject_reason_list_matches_the_rules():
    assert len(set(t.REJECT_REASONS)) == len(t.REJECT_REASONS) == 8


# ---------------------------------------------------------------- dedupe

def test_dedupe_keeps_latest_updated_at(make_raw):
    df = make_raw({"tip_amount": "1.00"}, {"tip_amount": "3.00", "updated_at": "2026-01-05 12:00:00"})
    out = rows(t.dedupe(t.parse(df)))
    assert len(out) == 1 and out[0]["tip_amount"] == Decimal("3.00")


def test_dedupe_is_order_independent(make_raw):
    newer = {"tip_amount": "3.00", "updated_at": "2026-01-05 12:00:00"}
    out = rows(t.dedupe(t.parse(make_raw(newer, {"tip_amount": "1.00"}))))
    assert out[0]["tip_amount"] == Decimal("3.00")


def test_dedupe_exact_copies_collapse(make_raw):
    assert len(rows(t.dedupe(t.parse(make_raw({}, {}, {}))))) == 1


def test_dedupe_leaves_different_trips_alone(make_raw):
    assert len(rows(t.dedupe(t.parse(make_raw({"trip_id": "A"}, {"trip_id": "B"}))))) == 2


# ---------------------------------------------------------------- derived and clean

def test_add_derived_duration_and_date(make_raw):
    r = rows(t.add_derived(t.parse(make_raw({}))))[0]
    assert r["duration_min"] == 20.0
    assert str(r["trip_date"]) == "2026-01-05"


def test_trip_date_follows_pickup_not_dropoff(make_raw):
    df = make_raw({"pickup_ts": "2026-01-05 23:50:00", "dropoff_ts": "2026-01-06 00:10:00"})
    assert str(rows(t.add_derived(t.parse(df)))[0]["trip_date"]) == "2026-01-05"


def test_clean_splits_good_and_rejected(make_raw):
    df = make_raw({"trip_id": "A"}, {"trip_id": "B", "fare_amount": "-2"}, {"trip_id": "A"})
    good, rejected = t.clean(df)
    assert [r["trip_id"] for r in rows(good)] == ["A"]
    assert [r["trip_id"] for r in rows(rejected)] == ["B"]


def test_clean_output_has_no_reject_column(make_raw):
    good, _ = t.clean(make_raw({}))
    assert "reject_reason" not in good.columns and "trip_date" in good.columns


def test_clean_counts_add_up(make_raw):
    df = make_raw({"trip_id": "A"}, {"trip_id": "A"}, {"trip_id": ""}, {"trip_id": "C"})
    good, rejected = t.clean(df)
    assert good.count() + rejected.count() + 1 == df.count()


def test_rejected_row_keeps_its_reason(make_raw):
    _, rejected = t.clean(make_raw({"trip_id": "B", "distance_km": "999"}))
    assert rows(rejected)[0]["reject_reason"] == "bad_distance"
