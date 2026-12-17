from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import fsspec
import pytest
import s3fs
from moto.server import ThreadedMotoServer

from src.main import run_pipeline
from src.object_storage import has_files, validate_destinations
from src.processor import FullRefreshRequiredError, process_logs
from src.publication import PublicationRecoveryError
from src.query_lake import run_analytics_queries

LAKE = "s3://logs/silver/logs_lake"
QUARANTINE = "s3://logs/silver/quarantine"
NEW_LINE = '10.0.0.1 - - [28/Jul/2026:12:00:00 +0000] "GET /new HTTP/1.1" 200 100\n'


@pytest.fixture(scope="module")
def s3_endpoint() -> Iterator[str]:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def s3(
    s3_endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> Iterator[s3fs.S3FileSystem]:
    for name in [name for name in os.environ if name.startswith("AWS_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("AWS_ENDPOINT_URL", s3_endpoint)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3fs.S3FileSystem.clear_instance_cache()
    fs = fsspec.filesystem("s3")
    fs.mkdir("logs")
    yield fs
    fs.invalidate_cache()
    fs.rm("logs", recursive=True)
    s3fs.S3FileSystem.clear_instance_cache()


@pytest.fixture
def replacement(tmp_path: Path) -> Path:
    path = tmp_path / "replacement.log"
    path.write_text(NEW_LINE)
    return path


def _snapshot(fs: s3fs.S3FileSystem) -> dict[str, bytes]:
    fs.invalidate_cache()
    return {key: fs.cat_file(key) for key in fs.find("logs")}


def test_pipeline_le_e_publica_no_s3(
    s3: s3fs.S3FileSystem, mock_log_file: Path
) -> None:
    s3.put_file(str(mock_log_file), "logs/raw/server.log")

    result = run_pipeline("s3://logs/raw/server.log", LAKE, QUARANTINE)

    assert result["metrics"]["valid_count"] == 2
    assert result["metrics"]["quarantine_count"] == 3
    assert (result["lake_path"], result["quarantine_path"]) == (LAKE, QUARANTINE)
    published = set(_snapshot(s3))
    assert "logs/silver/quarantine/quarantine.parquet" in published
    assert any("logs_lake/dt_partition=2026-07-27/" in key for key in published)
    assert not any(".backup-" in key for key in published)
    traffic = run_analytics_queries(f"{LAKE}/**/*.parquet", ["01_daily_traffic"])
    assert len(traffic["01_daily_traffic"]) == 1


def test_entrada_s3_com_saida_local(
    s3: s3fs.S3FileSystem, mock_log_file: Path, temp_output_dirs: tuple[Path, Path]
) -> None:
    s3.put_file(str(mock_log_file), "logs/raw/server.log")

    result = process_logs("s3://logs/raw/server.log", *temp_output_dirs)

    assert (result["lake_path"], result["quarantine_path"]) == tuple(
        str(directory) for directory in temp_output_dirs
    )
    assert list(temp_output_dirs[0].rglob("*.parquet"))


def test_entrada_s3_inexistente(s3: s3fs.S3FileSystem) -> None:
    with pytest.raises(FileNotFoundError):
        process_logs("s3://logs/raw/missing.log", LAKE, QUARANTINE)


def test_generate_recusa_entrada_remota() -> None:
    with pytest.raises(ValueError, match="caminho local"):
        run_pipeline("s3://logs/raw/server.log", generate_if_missing=True)


def test_full_refresh_remove_objetos_antigos(
    s3: s3fs.S3FileSystem, mock_log_file: Path, replacement: Path
) -> None:
    s3.pipe_file("logs/silver/logs_lake_v2/other.parquet", b"unrelated")
    process_logs(mock_log_file, LAKE, QUARANTINE)
    before = _snapshot(s3)

    with pytest.raises(FullRefreshRequiredError, match="--full-refresh"):
        process_logs(replacement, LAKE, QUARANTINE)
    assert _snapshot(s3) == before

    process_logs(replacement, LAKE, QUARANTINE, full_refresh=True)

    published = set(_snapshot(s3))
    assert "logs/silver/logs_lake_v2/other.parquet" in published
    published.remove("logs/silver/logs_lake_v2/other.parquet")
    assert len(published) == 1
    assert "dt_partition=2026-07-28" in published.pop()
    assert not has_files(QUARANTINE)


@pytest.mark.parametrize("operation", ["copy", "put", "rm"])
@pytest.mark.parametrize("after", [False, True])
def test_falha_na_publicacao_restaura_objetos(
    operation: str,
    after: bool,
    s3: s3fs.S3FileSystem,
    mock_log_file: Path,
    replacement: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process_logs(mock_log_file, LAKE, QUARANTINE)
    before = _snapshot(s3)
    original = getattr(s3, operation)
    failed = False

    def fail_once(*args, **kwargs):
        nonlocal failed
        if failed:
            return original(*args, **kwargs)
        failed = True
        if after:
            original(*args, **kwargs)
        raise OSError(f"falha em {operation}")

    monkeypatch.setattr(s3, operation, fail_once)
    with pytest.raises(OSError, match=f"falha em {operation}"):
        process_logs(replacement, LAKE, QUARANTINE, full_refresh=True)

    assert _snapshot(s3) == before


def test_falha_na_recuperacao_preserva_backup(
    s3: s3fs.S3FileSystem,
    mock_log_file: Path,
    replacement: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process_logs(mock_log_file, LAKE, QUARANTINE)
    before = _snapshot(s3)
    copy = s3.copy

    def fail_restore(source, target, **kwargs):
        if ".backup-" in source[0]:
            raise OSError("restauracao indisponivel")
        return copy(source, target, **kwargs)

    def fail_put(*args, **kwargs):
        raise OSError("upload indisponivel")

    monkeypatch.setattr(s3, "copy", fail_restore)
    monkeypatch.setattr(s3, "put", fail_put)
    with pytest.raises(PublicationRecoveryError, match=r"\.logs_lake\.backup-"):
        process_logs(replacement, LAKE, QUARANTINE, full_refresh=True)

    backups = [data for key, data in _snapshot(s3).items() if ".backup-" in key]
    assert sorted(backups) == sorted(before.values())


@pytest.mark.parametrize(
    ("lake", "quarantine", "message"),
    [
        (LAKE, "data/quarantine", "ambos"),
        ("s3://logs", QUARANTINE, "prefixo"),
        (LAKE, f"{LAKE}/quarantine", "sobreposicao"),
        (LAKE, LAKE, "sobreposicao"),
    ],
)
def test_destinos_invalidos_recusados(
    lake: str, quarantine: str, message: str, s3: s3fs.S3FileSystem
) -> None:
    with pytest.raises(ValueError, match=message):
        validate_destinations(lake, quarantine)
