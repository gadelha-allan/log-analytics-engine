from __future__ import annotations

import sys
from pathlib import Path

import pytest

from src import benchmark


def test_benchmark_imprime_tabela_e_remove_temporarios(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        sys,
        "argv",
        ["benchmark", "--lines", "500", "--runs", "1", "--work-dir", str(tmp_path)],
    )

    benchmark.main()

    report = capsys.readouterr().out
    assert "| Rows | 500 |" in report
    assert "| Throughput |" in report
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("value", ["0", "-1"])
def test_benchmark_recusa_contagens_invalidas(
    value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, "argv", ["benchmark", "--lines", value])

    with pytest.raises(SystemExit):
        benchmark.main()
