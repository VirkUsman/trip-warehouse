import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("airflow")

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-home-"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")

from airflow.exceptions import AirflowFailException  # noqa: E402
from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def bag():
    # DagBag reads import-error and stat tables, so the throwaway SQLite file needs its schema.
    from airflow.utils import db

    db.initdb()
    return DagBag(dag_folder=str(DAGS), include_examples=False)


@pytest.fixture(scope="module")
def dag(bag):
    return bag.get_dag("trip_pipeline")


def test_dags_import_without_errors(bag):
    assert bag.import_errors == {}


def test_only_the_expected_dag_is_loaded(bag):
    assert list(bag.dag_ids) == ["trip_pipeline"]


def test_task_ids(dag):
    assert [t.task_id for t in dag.topological_sort()] == [
        "ingest", "spark_clean", "check_reject_rate", "dbt_build"]


@pytest.mark.parametrize("up,down", [
    ("ingest", "spark_clean"),
    ("spark_clean", "check_reject_rate"),
    ("check_reject_rate", "dbt_build"),
])
def test_task_order(dag, up, down):
    assert down in dag.get_task(up).downstream_task_ids


def test_dbt_cannot_start_before_spark(dag):
    assert dag.get_task("dbt_build").upstream_task_ids == {"check_reject_rate"}


def test_no_task_has_a_parallel_branch(dag):
    assert all(len(t.downstream_task_ids) <= 1 for t in dag.tasks)


@pytest.mark.parametrize("task_id", ["ingest", "spark_clean", "check_reject_rate", "dbt_build"])
def test_every_task_retries(dag, task_id):
    task = dag.get_task(task_id)
    assert task.retries == 3
    assert task.retry_delay.total_seconds() == 300
    assert task.retry_exponential_backoff is True


@pytest.mark.parametrize("task_id", ["ingest", "spark_clean", "check_reject_rate", "dbt_build"])
def test_every_task_has_a_timeout(dag, task_id):
    assert dag.get_task(task_id).execution_timeout.total_seconds() == 3600


def test_dbt_step_has_an_sla(dag):
    assert dag.get_task("dbt_build").sla.total_seconds() == 45 * 60


def test_schedule_is_daily_at_three(dag):
    assert str(dag.timetable.summary) == "0 3 * * *"


def test_catchup_is_on_for_backfills(dag):
    assert dag.catchup is True


def test_runs_do_not_overlap(dag):
    assert dag.max_active_runs == 1


def test_start_date_is_fixed_not_now(dag):
    assert dag.start_date.year == 2026 and dag.start_date.month == 1 and dag.start_date.day == 1


def test_dag_run_has_a_timeout(dag):
    assert dag.dagrun_timeout.total_seconds() == 3 * 3600


def test_ingest_and_spark_are_keyed_on_the_logical_date(dag):
    assert "{{ ds }}" in dag.get_task("ingest").bash_command
    spark = dag.get_task("spark_clean").bash_command
    assert spark.count("{{ ds }}") == 3


def test_dbt_command_points_at_the_clean_folder(dag):
    cmd = dag.get_task("dbt_build").bash_command
    assert "dbt build" in cmd and "clean_path" in cmd


def test_commands_survive_a_home_with_a_space(monkeypatch):
    monkeypatch.setenv("TRIPWH_HOME", "/srv/my pipeline")
    mod = _load_module()
    cmds = [t.bash_command for t in mod.dag.tasks if hasattr(t, "bash_command")]
    assert all("cd '/srv/my pipeline" in c for c in cmds)
    assert '"clean_path": "/srv/my pipeline/data/clean"' in cmds[-1]


def test_tags(dag):
    assert {"trips", "spark", "dbt"} <= set(dag.tags)


# ---------------------------------------------------------------- reject-rate check

def _stats(tmp_path, rows_in, rejected, ds="2026-01-05"):
    folder = tmp_path / "data" / "stats"
    folder.mkdir(parents=True)
    (folder / f"{ds}.json").write_text(f'{{"rows_in": {rows_in}, "rows_rejected": {rejected}}}')


def test_reject_rate_passes_under_the_limit(tmp_path):
    mod = _load_module()
    _stats(tmp_path, 1000, 60)
    assert mod.check_reject_rate("2026-01-05", home=str(tmp_path)) == pytest.approx(0.06)


def test_reject_rate_fails_over_the_limit(tmp_path):
    mod = _load_module()
    _stats(tmp_path, 1000, 150)
    with pytest.raises(AirflowFailException, match="15.0%"):
        mod.check_reject_rate("2026-01-05", home=str(tmp_path))


def test_reject_rate_fails_on_an_empty_day(tmp_path):
    mod = _load_module()
    _stats(tmp_path, 0, 0)
    with pytest.raises(AirflowFailException, match="no rows"):
        mod.check_reject_rate("2026-01-05", home=str(tmp_path))


def test_reject_rate_at_exactly_the_limit_passes(tmp_path):
    mod = _load_module()
    _stats(tmp_path, 1000, 100)
    assert mod.check_reject_rate("2026-01-05", home=str(tmp_path)) == pytest.approx(0.10)


def _load_module():
    import importlib.util

    spec = importlib.util.spec_from_file_location("trip_pipeline_mod", DAGS / "trip_pipeline.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
