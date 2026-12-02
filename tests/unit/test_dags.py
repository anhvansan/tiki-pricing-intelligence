"""Unit tests for Task 5.1a Airflow ingest DAGs and task callables."""

from __future__ import annotations

import importlib.util
import sys
import types
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from src.crawler.client import CategoryConfig, CrawlResult
from src.loader.bq_loader import BQLoadResult
from src.loader.ingest_tasks import (
    resolve_hot_run_slot,
    task_crawl_category,
    task_load_bigquery,
    task_validate_and_upload_gcs,
)
from src.loader.parquet_writer import ProcessPartitionResult

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = PROJECT_ROOT / "dags"
HAS_AIRFLOW = importlib.util.find_spec("airflow") is not None


def _has_cycle(edges: dict[str, set[str]]) -> bool:
    """Detect directed cycle using Kahn's topological sort."""
    in_degree: dict[str, int] = {node: 0 for node in edges}
    for targets in edges.values():
        for dst in targets:
            in_degree[dst] = in_degree.get(dst, 0) + 1

    queue = [node for node, deg in in_degree.items() if deg == 0]
    visited = 0
    while queue:
        cur = queue.pop()
        visited += 1
        for nxt in edges.get(cur, set()):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)
    return visited != len(in_degree)


@dataclass
class _StubDAG:
    dag_id: str
    description: str
    schedule: str
    start_date: Any
    catchup: bool
    max_active_runs: int
    default_args: dict[str, Any]
    tags: list[str]
    tasks: dict[str, _StubPythonOperator]

    def __init__(
        self,
        *,
        dag_id: str,
        description: str,
        schedule: str,
        start_date: Any,
        catchup: bool,
        max_active_runs: int,
        default_args: dict[str, Any],
        tags: list[str],
    ) -> None:
        self.dag_id = dag_id
        self.description = description
        self.schedule = schedule
        self.start_date = start_date
        self.catchup = catchup
        self.max_active_runs = max_active_runs
        self.default_args = default_args
        self.tags = tags
        self.tasks = {}

    def __enter__(self) -> _StubDAG:
        _StubDAG._active = self
        return self

    def __exit__(self, *_args: Any) -> None:
        _StubDAG._active = None

    _active: _StubDAG | None = None


class _StubPythonOperator:
    def __init__(
        self,
        *,
        task_id: str,
        python_callable: Any,
        op_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self.task_id = task_id
        self.python_callable = python_callable
        self.op_kwargs = op_kwargs or {}
        self.downstream_ids: set[str] = set()
        if _StubDAG._active is not None:
            _StubDAG._active.tasks[task_id] = self

    def __rshift__(self, other: Any) -> Any:
        self.downstream_ids.add(other.task_id)
        return other


class _StubBashOperator:
    def __init__(
        self,
        *,
        task_id: str,
        bash_command: str,
    ) -> None:
        self.task_id = task_id
        self.bash_command = bash_command
        self.downstream_ids: set[str] = set()
        if _StubDAG._active is not None:
            _StubDAG._active.tasks[task_id] = self

    def __rshift__(self, other: Any) -> Any:
        self.downstream_ids.add(other.task_id)
        return other


def _load_dag_with_stubs(dag_file: Path) -> _StubDAG:
    """Load an Airflow DAG file with lightweight Airflow/Pendulum stubs when Airflow is absent."""
    airflow_mod = types.ModuleType("airflow")
    airflow_mod.DAG = _StubDAG

    airflow_ops_mod = types.ModuleType("airflow.operators")
    airflow_py_mod = types.ModuleType("airflow.operators.python")
    airflow_py_mod.PythonOperator = _StubPythonOperator
    airflow_bash_mod = types.ModuleType("airflow.operators.bash")
    airflow_bash_mod.BashOperator = _StubBashOperator

    pendulum_mod = types.ModuleType("pendulum")
    pendulum_mod.datetime = lambda y, m, d, tz="UTC": datetime(y, m, d, tzinfo=ZoneInfo(tz))

    saved: dict[str, Any] = {}
    injected = {
        "airflow": airflow_mod,
        "airflow.operators": airflow_ops_mod,
        "airflow.operators.python": airflow_py_mod,
        "airflow.operators.bash": airflow_bash_mod,
        "pendulum": pendulum_mod,
    }
    for name, mod in injected.items():
        saved[name] = sys.modules.get(name)
        sys.modules[name] = mod

    try:
        spec = importlib.util.spec_from_file_location(dag_file.stem, dag_file)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.dag
    finally:
        for name, orig in saved.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig


@pytest.mark.parametrize(
    ("utc_dt", "expected_slot"),
    [
        # 2026-12-01 01:30 UTC == 08:30 Asia/Ho_Chi_Minh
        (datetime(2026, 12, 1, 1, 30, tzinfo=UTC), "0830"),
        # 2026-12-01 05:30 UTC == 12:30 Asia/Ho_Chi_Minh
        (datetime(2026, 12, 1, 5, 30, tzinfo=UTC), "1230"),
        # 2026-12-01 11:30 UTC == 18:30 Asia/Ho_Chi_Minh
        (datetime(2026, 12, 1, 11, 30, tzinfo=UTC), "1830"),
        # 2026-12-01 15:30 UTC == 22:30 Asia/Ho_Chi_Minh
        (datetime(2026, 12, 1, 15, 30, tzinfo=UTC), "2230"),
        # 2026-12-01 17:15 UTC == 2026-12-02 00:15 Asia/Ho_Chi_Minh -> 0830 slot
        (datetime(2026, 12, 1, 17, 15, tzinfo=UTC), "0830"),
    ],
)
def test_resolve_hot_run_slot(utc_dt: datetime, expected_slot: str) -> None:
    assert resolve_hot_run_slot(utc_dt) == expected_slot


def test_task_callables_chain_without_network(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    async def _fake_run_crawl(
        *,
        category_selector: str,
        run_slot: str,
        data_root: Path,
        max_pages_override: int | None = None,
        config_dir: Path | None = None,
    ) -> list[CrawlResult]:
        assert category_selector == "1789"
        assert run_slot == "daily"
        raw_dir = (
            data_root / "raw" / "category_id=1789" / "snapshot_date=2026-12-02" / "run_slot=daily"
        )
        raw_dir.mkdir(parents=True, exist_ok=True)
        cat_cfg = CategoryConfig(
            category_id="1789",
            url_key="dien-thoai-may-tinh-bang",
            name="Điện Thoại - Máy Tính Bảng",
            tier="standard",
            sort_mode="top_seller",
            max_pages=3,
        )
        return [
            CrawlResult(
                category=cat_cfg,
                run_id="1789_2026-12-02_daily",
                crawled_at=datetime(2026, 12, 1, 18, 0, tzinfo=UTC),
                snapshot_date="2026-12-02",
                run_slot="daily",
                items=[{"id": 1}],
                metadata={
                    "category_id": "1789",
                    "snapshot_date": "2026-12-02",
                    "run_slot": "daily",
                    "pages_succeeded": 1,
                    "circuit_breaker_tripped": False,
                    "items_collected": 1,
                    "coverage_rate": 1.0,
                },
            )
        ]

    monkeypatch.setattr("src.loader.ingest_tasks.run_crawl", _fake_run_crawl)
    crawl_info = task_crawl_category("1789", run_slot="daily", data_root=tmp_path)
    assert crawl_info["snapshot_date"] == "2026-12-02"
    assert crawl_info["run_slot"] == "daily"

    def _fake_process_and_upload(
        *,
        raw_dir: Path,
        data_root: Path,
        uploader: Any,
        dry_run: bool = False,
    ) -> tuple[ProcessPartitionResult, list[str]]:
        res = ProcessPartitionResult(
            run_id="1789_2026-12-02_daily",
            category_id="1789",
            snapshot_date="2026-12-02",
            run_slot="daily",
            raw_dir=raw_dir,
            raw_jsonl_path=raw_dir / "listings.jsonl.gz",
            metadata_path=raw_dir / "_metadata.json",
            parquet_path=data_root / "processed" / "listings.parquet",
            rejected_path=None,
            drift_path=data_root / "ops" / "drift.json",
            raw_count=1,
            valid_count=1,
            dedup_count=1,
            rejected_count=0,
            drift_count=0,
        )
        return res, ["gs://bucket/processed/listings.parquet"]

    monkeypatch.setattr(
        "src.loader.ingest_tasks.process_and_upload_partition",
        _fake_process_and_upload,
    )
    upload_info = task_validate_and_upload_gcs(crawl_info, data_root=tmp_path, dry_run=True)
    assert upload_info["uploaded_count"] == 1
    assert upload_info["snapshot_date"] == "2026-12-02"

    class _FakeBQLoader:
        def __init__(self) -> None:
            self.ensured = False

        def ensure_tables(self) -> None:
            self.ensured = True

        def load_partition(
            self,
            *,
            raw_dir: Path,
            data_root: Path,
            bucket_name: str,
        ) -> BQLoadResult:
            return BQLoadResult(
                run_id="1789_2026-12-02_daily",
                category_id="1789",
                snapshot_date="2026-12-02",
                run_slot="daily",
                gcs_parquet_uri=f"gs://{bucket_name}/processed/listings.parquet",
                listings_rows_loaded=1,
                crawl_run_rows_loaded=1,
                rejected_rows_loaded=0,
                drift_rows_loaded=0,
            )

    fake_loader = _FakeBQLoader()
    bq_info = task_load_bigquery(upload_info, data_root=tmp_path, loader=fake_loader)  # type: ignore[arg-type]
    assert fake_loader.ensured is True
    assert bq_info["listings_rows_loaded"] == 1
    assert bq_info["snapshot_date"] == "2026-12-02"


def test_task_crawl_category_raises_on_circuit_breaker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    async def _failed_crawl(**_kwargs: Any) -> list[CrawlResult]:
        cat_cfg = CategoryConfig(
            category_id="1815",
            url_key="thiet-bi-kts-phu-kien-so",
            name="Thiết Bị Số - Phụ Kiện Số",
            tier="hot",
            sort_mode="top_seller",
            max_pages=25,
        )
        return [
            CrawlResult(
                category=cat_cfg,
                run_id="1815_2026-12-01_0830",
                crawled_at=datetime(2026, 12, 1, 1, 30, tzinfo=UTC),
                snapshot_date="2026-12-01",
                run_slot="0830",
                items=[],
                metadata={
                    "category_id": "1815",
                    "pages_succeeded": 0,
                    "circuit_breaker_tripped": True,
                },
            )
        ]

    monkeypatch.setattr("src.loader.ingest_tasks.run_crawl", _failed_crawl)
    with pytest.raises(RuntimeError, match="Crawl failed"):
        task_crawl_category("1815", run_slot="0830", data_root=tmp_path)


def test_hot_dag_structure_and_rules() -> None:
    dag_file = DAGS_DIR / "tiki_ingest_hot_dag.py"
    source = dag_file.read_text(encoding="utf-8")
    assert "{{ ds" not in source and "ds_nodash" not in source

    dag = _load_dag_with_stubs(dag_file)
    assert dag.dag_id == "tiki_ingest_hot"
    assert dag.schedule == "30 8,12,18,22 * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert str(dag.start_date.tzinfo) == "Asia/Ho_Chi_Minh"
    assert dag.default_args["retries"] == 2
    assert dag.default_args["retry_delay"] == timedelta(minutes=5)
    assert dag.default_args["execution_timeout"] == timedelta(minutes=20)

    expected_tasks = {
        "crawl_1815",
        "validate_upload_gcs_1815",
        "load_bigquery_1815",
        "crawl_1520",
        "validate_upload_gcs_1520",
        "load_bigquery_1520",
    }
    assert set(dag.tasks.keys()) == expected_tasks

    edges = {tid: t.downstream_ids for tid, t in dag.tasks.items()}
    assert not _has_cycle(edges)
    for cat in ("1815", "1520"):
        assert edges[f"crawl_{cat}"] == {f"validate_upload_gcs_{cat}"}
        assert edges[f"validate_upload_gcs_{cat}"] == {f"load_bigquery_{cat}"}
    assert edges["load_bigquery_1815"] == {"load_bigquery_1520"}
    assert edges["load_bigquery_1520"] == set()


def test_daily_dag_structure_and_rules() -> None:
    dag_file = DAGS_DIR / "tiki_ingest_daily_dag.py"
    source = dag_file.read_text(encoding="utf-8")
    assert "{{ ds" not in source and "ds_nodash" not in source

    dag = _load_dag_with_stubs(dag_file)
    assert dag.dag_id == "tiki_ingest_daily"
    assert dag.schedule == "30 8 * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert str(dag.start_date.tzinfo) == "Asia/Ho_Chi_Minh"
    assert dag.default_args["retries"] == 2
    assert dag.default_args["retry_delay"] == timedelta(minutes=5)
    assert dag.default_args["execution_timeout"] == timedelta(minutes=30)

    expected_tasks = {
        "crawl_1789",
        "validate_upload_gcs_1789",
        "load_bigquery_1789",
        "crawl_1846",
        "validate_upload_gcs_1846",
        "load_bigquery_1846",
        "crawl_1883",
        "validate_upload_gcs_1883",
        "load_bigquery_1883",
    }
    assert set(dag.tasks.keys()) == expected_tasks

    edges = {tid: t.downstream_ids for tid, t in dag.tasks.items()}
    assert not _has_cycle(edges)
    for cat in ("1789", "1846", "1883"):
        assert edges[f"crawl_{cat}"] == {f"validate_upload_gcs_{cat}"}
        assert edges[f"validate_upload_gcs_{cat}"] == {f"load_bigquery_{cat}"}
    assert edges["load_bigquery_1789"] == {"load_bigquery_1846"}
    assert edges["load_bigquery_1846"] == {"load_bigquery_1883"}
    assert edges["load_bigquery_1883"] == set()


def test_transform_dag_structure_and_rules() -> None:
    dag_file = DAGS_DIR / "tiki_transform_dag.py"
    source = dag_file.read_text(encoding="utf-8")
    assert "{{ ds" not in source and "ds_nodash" not in source

    dag = _load_dag_with_stubs(dag_file)
    assert dag.dag_id == "tiki_transform_daily"
    assert dag.schedule == "15 9 * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert str(dag.start_date.tzinfo) == "Asia/Ho_Chi_Minh"
    assert dag.default_args["retries"] == 1
    assert dag.default_args["retry_delay"] == timedelta(minutes=5)
    assert dag.default_args["execution_timeout"] == timedelta(minutes=30)

    expected_tasks = {
        "dbt_source_freshness",
        "dbt_snapshot",
        "dbt_build_mvp",
        "send_discord_alerts",
    }
    assert set(dag.tasks.keys()) == expected_tasks

    edges = {tid: t.downstream_ids for tid, t in dag.tasks.items()}
    assert not _has_cycle(edges)
    assert edges["dbt_source_freshness"] == {"dbt_snapshot"}
    assert edges["dbt_snapshot"] == {"dbt_build_mvp"}
    assert edges["dbt_build_mvp"] == {"send_discord_alerts"}
    assert edges["send_discord_alerts"] == set()

    for tid in ("dbt_source_freshness", "dbt_snapshot", "dbt_build_mvp"):
        assert "/opt/dbt_venv/bin/dbt" in dag.tasks[tid].bash_command


@pytest.mark.skipif(not HAS_AIRFLOW, reason="apache-airflow is installed inside Docker container")
def test_airflow_dagbag_imports_cleanly() -> None:
    from airflow.models import DagBag

    dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert dagbag.import_errors == {}
    expected_dags = {"tiki_ingest_hot", "tiki_ingest_daily", "tiki_transform_daily"}
    assert expected_dags.issubset(set(dagbag.dags.keys()))
    for dag_id in expected_dags:
        dag = dagbag.get_dag(dag_id)
        assert dag.catchup is False
