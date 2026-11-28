import csv
from datetime import date, datetime
from itertools import pairwise

import pytest

from tripwh import generate as g

DAY = date(2026, 1, 5)


@pytest.fixture(scope="module")
def day_rows():
    return g.generate_day(DAY, seed=42)


def test_same_seed_same_rows():
    a, _ = g.generate_day(DAY, seed=1)
    b, _ = g.generate_day(DAY, seed=1)
    assert a == b


def test_other_seed_other_rows():
    a, _ = g.generate_day(DAY, seed=1)
    b, _ = g.generate_day(DAY, seed=2)
    assert a != b


def test_other_day_other_ids():
    a, _ = g.generate_day(DAY, seed=1)
    b, _ = g.generate_day(date(2026, 1, 6), seed=1)
    ids_a = {r["trip_id"] for r in a} - {""}
    ids_b = {r["trip_id"] for r in b} - {""}
    assert ids_a.isdisjoint(ids_b)


def test_every_row_has_every_column(day_rows):
    rows, _ = day_rows
    assert all(set(r) == set(g.COLUMNS) for r in rows)


def test_volume_is_in_the_expected_range(day_rows):
    rows, manifest = day_rows
    assert 500 < len(rows) < 2500
    assert manifest["rows"] == len(rows)


def test_manifest_counts_match_the_injected_rows(day_rows):
    rows, manifest = day_rows
    assert sum(1 for r in rows if r["trip_id"] == "") == manifest["null_trip_id"]
    assert sum(1 for r in rows if r["fare_amount"].startswith("-")) == manifest["negative_fare"]
    assert sum(1 for r in rows if r["payment_type"] in {"bitcoin", "voucher", "??"}) == (
        manifest["unknown_payment"])


def test_every_defect_kind_appears_in_a_day(day_rows):
    _, manifest = day_rows
    for kind in g.REJECTABLE + g.REPAIRABLE:
        assert manifest[kind] > 0, kind


def test_zero_defect_rate_gives_only_clean_rows():
    rows, manifest = g.generate_day(DAY, seed=3, defect_rate=0.0)
    assert set(manifest) == {"rows"}
    assert len({r["trip_id"] for r in rows}) == len(rows)


def test_trip_ids_unique_when_clean():
    rows, _ = g.generate_day(DAY, seed=3, defect_rate=0.0)
    assert len({r["trip_id"] for r in rows}) == len(rows)


def test_exact_duplicates_share_a_trip_id(day_rows):
    rows, manifest = day_rows
    ids = [r["trip_id"] for r in rows if r["trip_id"]]
    assert len(ids) - len(set(ids)) == manifest["dup_exact"] + manifest["dup_updated"]


def test_a_driver_never_has_overlapping_trips():
    rows, _ = g.generate_day(DAY, seed=9, defect_rate=0.0)
    by_driver: dict[str, list[tuple[str, str]]] = {}
    for r in rows:
        by_driver.setdefault(r["driver_id"], []).append((r["pickup_ts"], r["dropoff_ts"]))
    for trips in by_driver.values():
        trips.sort()
        for (_, prev_end), (next_start, _) in pairwise(trips):
            assert next_start >= prev_end


def test_trips_stay_inside_the_shift():
    drivers = {d.driver_id: d for d in g.load_drivers()}
    rows, _ = g.generate_day(DAY, seed=9, defect_rate=0.0)
    for r in rows:
        d = drivers[r["driver_id"]]
        start = datetime.strptime(r["pickup_ts"], g.TS_FMT)
        assert d.shift_start_hour <= start.hour < d.shift_start_hour + d.shift_hours


def test_cancelled_trips_have_no_fare():
    rows, _ = g.generate_day(DAY, seed=9, defect_rate=0.0)
    cancelled = [r for r in rows if r["status"] == "cancelled"]
    assert cancelled and all(float(r["fare_amount"]) == 0 for r in cancelled)


def test_seed_files_are_consistent():
    zones = g.load_zones()
    drivers = g.load_drivers()
    assert len(zones) == 12 and len(drivers) == 80
    assert all(d.home_zone_id in zones for d in drivers)
    assert all(d.shift_start_hour + d.shift_hours <= 24 for d in drivers)


def test_write_day_csv_in_two_parts(tmp_path):
    manifest = g.write_day(DAY, tmp_path, seed=5)
    files = sorted((tmp_path / "dt=2026-01-05").glob("part-*.csv"))
    assert [f.name for f in files] == ["part-0.csv", "part-1.csv"]
    total = 0
    for f in files:
        with open(f, newline="") as fh:
            total += sum(1 for _ in csv.DictReader(fh))
    assert total == manifest["rows"]


def test_write_day_twice_replaces_files(tmp_path):
    g.write_day(DAY, tmp_path, seed=5)
    g.write_day(DAY, tmp_path, seed=5)
    assert len(list((tmp_path / "dt=2026-01-05").iterdir())) == 2


def test_write_day_parquet(tmp_path):
    pq = pytest.importorskip("pyarrow.parquet")
    manifest = g.write_day(DAY, tmp_path, seed=5, fmt="parquet")
    files = sorted((tmp_path / "dt=2026-01-05").glob("part-*.parquet"))
    assert sum(pq.read_table(f).num_rows for f in files) == manifest["rows"]


def test_write_day_rejects_unknown_format(tmp_path):
    with pytest.raises(ValueError):
        g.write_day(DAY, tmp_path, fmt="avro")


def test_cli_writes_the_requested_days(tmp_path, capsys):
    g.main(["--out", str(tmp_path), "--start", "2026-02-01", "--days", "3"])
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "dt=2026-02-01", "dt=2026-02-02", "dt=2026-02-03"]
    assert "rows" in capsys.readouterr().out
