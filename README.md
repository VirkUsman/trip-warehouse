# trip-warehouse

A small batch pipeline for ride-hailing trip data. A generator writes raw daily files with known
defects, a PySpark job cleans them into Parquet partitioned by trip date, dbt (DuckDB) turns that
into daily zone revenue and driver utilisation, and an Airflow DAG runs the three steps once a day
with retries and an SLA.

```
generate.py -> data/raw/dt=YYYY-MM-DD/part-*.csv
   spark_job.py -> data/clean/trip_date=YYYY-MM-DD/*.parquet  (+ rejected rows, run stats)
      dbt build -> stg_* -> int_trips_enriched -> daily_zone_revenue, driver_utilisation
```

## Numbers from a real run

Fourteen days, 2026-01-01 to 2026-01-14, seed 42, 80 drivers, 12 zones, on a MacBook (M-series,
Spark 3.5.3 in `local[2]`, Temurin 17, Python 3.12). All figures measured.

| Stage | Result |
|---|---|
| Raw rows written | 29,095 |
| Rejected (one named reason each) | 941 |
| Duplicates dropped (latest `updated_at` kept) | 1,085 |
| Clean rows | 27,069 |
| dbt `build` | 39 of 39 pass: 2 seeds, 4 views, 2 tables, 31 tests |
| pytest | 103 cases, 0 failures (73 with Spark, 30 on the DAG) |
| Wall time, 14 days end to end | about 2 minutes, nearly all of it Spark starting 14 times |
| One day through `airflow dags test` | 14 seconds, all four tasks succeed |

The generator records how many defects of each kind it injected. The Spark tests compare the job's
reject and duplicate counts to that manifest, so the numbers above are checked against a known
answer and not against the job's own output. Rejected and duplicate counts match exactly.

## How a bad row is handled

Rows are read as strings, then parsed. Anything that does not parse becomes null instead of
raising. The first rule a row breaks names it:

| Reason | Rule |
|---|---|
| `missing_trip_id`, `missing_driver` | blank after trimming |
| `bad_timestamp` | pickup or dropoff does not match `yyyy-MM-dd HH:mm:ss` |
| `non_positive_duration` | dropoff at or before pickup |
| `bad_fare` | missing or negative |
| `bad_distance` | missing, negative or over 200 km |
| `bad_payment_type` | not card, cash or wallet after lower-casing |
| `bad_status` | not completed or cancelled |

Mixed-case payment types (`" Card"`, `"WALLET"`) are repaired, not rejected. A repeated `trip_id`
keeps the row with the latest `updated_at`, and the source file name breaks a tie. Rejected rows go
to their own Parquet folder with the reason attached.

## dbt models and checks

- `stg_trips` reads `data/clean/*/*.parquet` with hive partitioning. `stg_zones` and `stg_drivers`
  come from two small seed CSVs in `dbt/seeds`.
- `int_trips_enriched` joins the pickup zone and works out `total_amount` once.
- `daily_zone_revenue`: completed and cancelled trips, fare, tip, total and averages per pickup
  zone per day.
- `driver_utilisation`: busy minutes over scheduled shift minutes, per driver per day.

Generic tests: `unique`, `not_null`, `relationships` (driver and zone keys), `accepted_values`
(payment type, status), plus a small custom `unique_combination` test for the mart grain. Four
singular tests in `dbt/tests`: revenue in the mart equals completed revenue in staging to the
cent, utilisation stays between 0 and 1, no driver has overlapping trips, no negative money.

To see that the tests can fail, one partition file was copied into a second file in a scratch
copy of the clean data. `unique_stg_trips_trip_id` and `assert_no_overlapping_trips` both failed
with 483 rows and the run stopped.

## The DAG

`dags/trip_pipeline.py`: `ingest >> spark_clean >> check_reject_rate >> dbt_build`.

- Schedule `0 3 * * *`, `catchup=True`, start 2026-01-01, `max_active_runs=1` (DuckDB takes one
  writer).
- Retries 3 with exponential backoff from 5 minutes, one hour timeout per task, 3 hour run timeout.
- SLA of 45 minutes on the dbt step.
- Every path carries `{{ ds }}`. Spark overwrites only the partitions it writes, so re-running a
  day or backfilling a range does not touch other days.
- `check_reject_rate` fails the run when more than 10% of a day's rows were rejected, or the day is
  empty, so bad input stops before it reaches the marts.

The DAG tests load it through a real `DagBag` and check import errors, task order, retries, the
SLA, schedule and catchup. One of them found a real fault: the bash tasks broke when the checkout
path contained a space, and the fix is quoting.

## Try it

You need Java 17 for Spark and Python 3.10 or newer.

```
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt -e .
scripts/run_local.sh 2026-01-01 14      # generate, clean, dbt build
pytest --ignore=tests/test_dag.py       # 73 cases
```

The DAG tests need Airflow, which pins a lot of dependencies, so it goes in its own environment
with the project's constraints file:

```
python -m venv .venv-airflow && . .venv-airflow/bin/activate
pip install -r requirements-airflow.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
pytest tests/test_dag.py                # 30 cases
```

Set `TRIPWH_HOME` to the checkout and `TRIPWH_PYTHON` to the interpreter that has PySpark when the
DAG runs somewhere other than `/opt/tripwh`.

## Limits

- Spark ran in local mode only. It has not been run on a cluster, YARN, Kubernetes or EMR.
- Airflow was exercised with `airflow dags test` and the SequentialExecutor defaults on one laptop.
  It has not run on a managed Airflow or with a scheduler under load, so the SLA and retry
  settings are configuration that was inspected, never triggered.
- The "raw" data is synthetic. The ingest task regenerates a day rather than pulling from a real
  source, which also makes it safe to retry.
- dbt rebuilds the marts over every partition on each run. That is fine at 27,000 rows and would
  need an incremental model before it was fine at 27 billion.
- Utilisation only has rows for drivers who took a trip that day, so an idle driver does not show
  as 0.
- DuckDB is single-writer. Moving to Postgres or a warehouse means dropping `max_active_runs=1`
  as a constraint and checking the Parquet read path, which is DuckDB specific.

## Layout

```
src/tripwh/     generate.py, transform.py, spark_job.py
dags/           trip_pipeline.py
dbt/            models, seeds, singular and generic tests, profiles.yml
tests/          generator, transforms, job, DAG
scripts/        run_local.sh
```

MIT licence.
