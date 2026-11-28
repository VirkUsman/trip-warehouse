"""Clean one day of raw trips into partitioned Parquet. Local mode, safe to re-run."""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from tripwh.transform import RAW_SCHEMA, clean


def build_session(app: str = "tripwh", master: str = "local[2]") -> SparkSession:
    # Workers launch whatever `python3` is first on PATH. Pin them to this interpreter, or a
    # venv on a newer Python fails with a driver/worker version mismatch.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.master(master).appName(app)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read every csv or parquet file under path as strings and remember the file name."""
    p = Path(path)
    if any(p.glob("*.parquet")):
        df = spark.read.schema(RAW_SCHEMA).parquet(str(p))
    else:
        df = spark.read.schema(RAW_SCHEMA).option("header", True).csv(str(p))
    return df.withColumn("source_file", F.input_file_name())


def run(spark: SparkSession, input_dir: str, output_dir: str, rejects_dir: str | None = None,
        stats_path: str | None = None) -> dict:
    raw = read_raw(spark, input_dir).cache()
    rows_in = raw.count()
    good, rejected = clean(raw)
    good = good.cache()
    rows_out = good.count()
    reasons = {r["reject_reason"]: r["n"]
               for r in rejected.groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    rows_rejected = sum(reasons.values())
    stats = {
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_rejected": rows_rejected,
        "duplicates_dropped": rows_in - rows_out - rows_rejected,
        "reject_reasons": dict(sorted(reasons.items())),
    }
    good.write.mode("overwrite").partitionBy("trip_date").parquet(output_dir)
    if rejects_dir:
        (rejected.drop("source_file").coalesce(1)
         .write.mode("overwrite").parquet(rejects_dir))
    if stats_path:
        Path(stats_path).parent.mkdir(parents=True, exist_ok=True)
        Path(stats_path).write_text(json.dumps(stats, indent=2) + "\n")
    raw.unpersist()
    good.unpersist()
    return stats


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Clean raw trips into partitioned Parquet")
    p.add_argument("--input", required=True, help="directory with the day's raw files")
    p.add_argument("--output", required=True, help="clean Parquet root, partitioned by trip_date")
    p.add_argument("--rejects", help="directory for rejected rows")
    p.add_argument("--stats", help="path for the JSON run summary")
    a = p.parse_args(argv)
    spark = build_session()
    try:
        print(json.dumps(run(spark, a.input, a.output, a.rejects, a.stats), indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
