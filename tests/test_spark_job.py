import json
from datetime import date

import pytest

from tripwh import generate as g

pytest.importorskip("pyspark")

from tripwh.spark_job import read_raw, run  # noqa: E402

DAY = date(2026, 1, 5)


@pytest.fixture(scope="module")
def landed(tmp_path_factory):
    root = tmp_path_factory.mktemp("job")
    manifest = g.write_day(DAY, root / "raw", seed=11)
    return root, manifest


@pytest.fixture(scope="module")
def result(spark, landed):
    root, _ = landed
    stats = run(spark, str(root / "raw" / "dt=2026-01-05"), str(root / "clean"),
                str(root / "rej"), str(root / "stats" / "run.json"))
    return root, stats


def test_rows_in_matches_what_was_written(result, landed):
    assert result[1]["rows_in"] == landed[1]["rows"]


def test_rejected_matches_injected_defects(result, landed):
    assert result[1]["rows_rejected"] == sum(landed[1][k] for k in g.REJECTABLE)


def test_duplicates_dropped_matches_injected(result, landed):
    assert result[1]["duplicates_dropped"] == landed[1]["dup_exact"] + landed[1]["dup_updated"]


def test_every_reject_reason_is_known(result):
    from tripwh.transform import REJECT_REASONS
    assert set(result[1]["reject_reasons"]) <= set(REJECT_REASONS)


def test_reasons_line_up_with_defect_kinds(result, landed):
    r, m = result[1]["reject_reasons"], landed[1]
    assert r["missing_trip_id"] == m["null_trip_id"]
    assert r["bad_fare"] == m["negative_fare"]
    assert r["bad_payment_type"] == m["unknown_payment"]
    assert r["bad_distance"] == m["huge_distance"]


def test_output_is_partitioned_by_trip_date(result):
    assert [p.name for p in (result[0] / "clean").glob("trip_date=*")] == ["trip_date=2026-01-05"]


def test_stats_file_is_written(result):
    saved = json.loads((result[0] / "stats" / "run.json").read_text())
    assert saved == result[1]


def test_rejects_are_written(spark, result):
    assert spark.read.parquet(str(result[0] / "rej")).count() == result[1]["rows_rejected"]


def test_clean_output_has_unique_trip_ids(spark, result):
    df = spark.read.parquet(str(result[0] / "clean"))
    assert df.count() == df.select("trip_id").distinct().count() == result[1]["rows_out"]


def test_rerun_gives_the_same_counts(spark, result, landed):
    again = run(spark, str(landed[0] / "raw" / "dt=2026-01-05"), str(result[0] / "clean"))
    assert again == result[1]
    assert spark.read.parquet(str(result[0] / "clean")).count() == result[1]["rows_out"]


def test_late_updated_copy_wins(spark, result, landed):
    raw = read_raw(spark, str(landed[0] / "raw" / "dt=2026-01-05")).collect()
    ids = {}
    for r in raw:
        ids.setdefault(r["trip_id"], []).append(r)
    updated = [v for k, v in ids.items() if k and len(v) == 2 and v[0]["updated_at"] != v[1]["updated_at"]]
    assert updated
    pick = max(updated[0], key=lambda r: r["updated_at"])
    out = spark.read.parquet(str(result[0] / "clean")).filter(f"trip_id = '{pick['trip_id']}'").collect()
    assert float(out[0]["tip_amount"]) == float(pick["tip_amount"])


def test_read_raw_reads_parquet_input(spark, tmp_path):
    pytest.importorskip("pyarrow")
    g.write_day(DAY, tmp_path, seed=11, fmt="parquet")
    df = read_raw(spark, str(tmp_path / "dt=2026-01-05"))
    assert df.count() > 0 and "source_file" in df.columns
