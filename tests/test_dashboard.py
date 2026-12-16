from __future__ import annotations

from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from src.processor import process_logs

DASHBOARD = Path(__file__).resolve().parents[1] / "src" / "dashboard.py"


@pytest.fixture
def dashboard(
    temp_output_dirs: tuple[Path, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AppTest:
    lake, quarantine = temp_output_dirs
    monkeypatch.setenv("LOG_ANALYTICS_SILVER_PATH", f"{lake}/**/*.parquet")
    monkeypatch.setenv("LOG_ANALYTICS_QUARANTINE_PATH", f"{quarantine}/*.parquet")
    monkeypatch.setenv("DBT_DUCKDB_PATH", str(tmp_path / "missing.duckdb"))
    return AppTest.from_file(str(DASHBOARD), default_timeout=30)


def test_dashboard_mostra_kpis_do_lake(
    dashboard: AppTest, mock_log_file: Path, temp_output_dirs: tuple[Path, Path]
) -> None:
    process_logs(mock_log_file, *temp_output_dirs)

    dashboard.run()

    assert not dashboard.exception
    metrics = {metric.label: metric.value for metric in dashboard.metric}
    assert metrics["Total de Logs"] == "2"
    assert metrics["Score de Qualidade"] == "40.0%"
    assert "3 registros" in dashboard.warning[0].value


def test_dashboard_sem_lake_orienta_execucao(dashboard: AppTest) -> None:
    dashboard.run()

    assert not dashboard.exception
    assert "python -m src.main --generate" in dashboard.error[0].value
