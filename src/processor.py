from __future__ import annotations

import logging
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

import polars as pl
import pyarrow.parquet as pq
from polars.exceptions import ComputeError

from .object_storage import (
    has_files,
    is_remote,
    publish_remote,
    resolve,
    validate_destinations,
)
from .publication import publish_outputs

if TYPE_CHECKING:
    from polars import LazyFrame

logger = logging.getLogger(__name__)


class FullRefreshRequiredError(FileExistsError):
    """Published output cannot be replaced without explicit full-refresh intent."""


LOG_PATTERN = (
    r"^(?P<ip>(?:25[0-5]|2[0-4]\d|[01]?\d\d?)(?:\.(?:25[0-5]|2[0-4]\d|[01]?\d\d?)){3})"
    r" - - \[(?P<date>.*?)\] "
    r'"(?P<method>\S+) (?P<endpoint>.*?) HTTP/\S+" '
    r"(?P<status>\d{3}) "
    r"(?P<size>-?\d+)$"
)

_LOG_SCHEMA = pl.Schema(
    {
        "raw": pl.String,
        "ip": pl.String,
        "date": pl.String,
        "method": pl.String,
        "endpoint": pl.String,
        "status": pl.Int32,
        "size": pl.Int64,
        "dt_partition": pl.Date,
        "is_error": pl.Boolean,
    }
)
_QUARANTINE_SCHEMA = pl.Schema({**_LOG_SCHEMA, "rejection_reason": pl.String()})
_VALIDATION_BATCH_SIZE = 65_536


def _validate_prepared_output(
    directory: Path, expected_schema: pl.Schema, expected_count: int
) -> None:
    parquet_files = sorted(directory.rglob("*.parquet"))
    actual_count = 0
    for parquet_file in parquet_files:
        schema = pl.scan_parquet(parquet_file, hive_partitioning=False).collect_schema()
        if schema != expected_schema:
            raise ValueError(
                f"Schema invalido em {parquet_file}: "
                f"esperado {expected_schema}, encontrado {schema}"
            )

        # Metadata alone would miss corruption in the data pages.
        with pq.ParquetFile(parquet_file) as parquet:
            for batch in parquet.iter_batches(batch_size=_VALIDATION_BATCH_SIZE):
                actual_count += batch.num_rows
    if actual_count != expected_count:
        raise ValueError(
            f"Contagem invalida em {directory}: "
            f"esperados {expected_count} registros, encontrados {actual_count}"
        )


def _extract_and_type(lf: LazyFrame) -> LazyFrame:
    return (
        lf.select("raw", pl.col("raw").str.extract_groups(LOG_PATTERN).alias("parsed"))
        .unnest("parsed")
        .with_columns(
            pl.col("status").cast(pl.Int32, strict=False),
            pl.col("size").cast(pl.Int64, strict=False),
            pl.col("date")
            .str.strptime(pl.Datetime, "%d/%b/%Y:%H:%M:%S %z", strict=False)
            .dt.date()
            .alias("dt_partition"),
        )
        .with_columns((pl.col("status") >= 400).alias("is_error"))
    )


def _apply_quality_rules(lf: LazyFrame) -> tuple[LazyFrame, LazyFrame]:
    unmatched = lf.filter(
        pl.col("ip").is_null() | pl.col("status").is_null() | pl.col("size").is_null()
    ).with_columns(pl.lit("regex_mismatch").alias("rejection_reason"))

    matched = lf.filter(
        pl.col("ip").is_not_null()
        & pl.col("status").is_not_null()
        & pl.col("size").is_not_null()
    )

    invalid_status = matched.filter(
        ~pl.col("status").is_between(100, 599)
    ).with_columns(pl.lit("invalid_status").alias("rejection_reason"))

    valid_status = matched.filter(pl.col("status").is_between(100, 599))

    invalid_size = valid_status.filter(pl.col("size") < 0).with_columns(
        pl.lit("negative_size").alias("rejection_reason")
    )

    valid_size = valid_status.filter(pl.col("size") >= 0)

    invalid_date = valid_size.filter(pl.col("dt_partition").is_null()).with_columns(
        pl.lit("invalid_date").alias("rejection_reason")
    )

    valid = valid_size.filter(pl.col("dt_partition").is_not_null())
    quarantine = pl.concat(
        [unmatched, invalid_status, invalid_size, invalid_date], how="diagonal"
    )

    return valid, quarantine


def _refuse_replacement(directory: str | Path) -> FullRefreshRequiredError:
    return FullRefreshRequiredError(
        f"Ja existem dados publicados em {directory}. "
        "Nenhum arquivo foi substituido. Use --full-refresh para autorizar "
        "a reconstrucao completa; a entrada deve conter todo o conjunto "
        "que deseja publicar."
    )


def _process_remote_logs(
    file_path: str | Path,
    output_dir: str | Path,
    quarantine_dir: str | Path,
    full_refresh: bool,
) -> dict[str, Any]:
    """Run the local pipeline in a temporary directory around remote paths."""
    remote_output = is_remote(output_dir) or is_remote(quarantine_dir)
    if remote_output:
        validate_destinations(output_dir, quarantine_dir)
        if not full_refresh:
            for url in (output_dir, quarantine_dir):
                if has_files(url):
                    raise _refuse_replacement(url)

    with TemporaryDirectory(prefix="log-analytics-") as directory:
        workspace = Path(directory)
        if is_remote(file_path):
            fs, remote_path = resolve(file_path)
            if not fs.isfile(remote_path):
                raise FileNotFoundError(f"Arquivo nao encontrado: {file_path}")
            logger.info("Baixando %s", file_path)
            local_path = workspace / "input.log"
            fs.get_file(remote_path, str(local_path))
            file_path = local_path

        if not remote_output:
            return process_logs(file_path, output_dir, quarantine_dir, full_refresh)

        prepared = (workspace / "logs_lake", workspace / "quarantine")
        result = process_logs(file_path, *prepared)
        publish_remote(
            ((prepared[0], output_dir), (prepared[1], quarantine_dir)),
        )
        # The local result points to the temporary directory removed on exit.
        return {
            **result,
            "lake_path": str(output_dir),
            "quarantine_path": str(quarantine_dir),
        }


def process_logs(
    file_path: str | Path,
    output_dir: str | Path = "data/processed/logs_lake",
    quarantine_dir: str | Path = "data/processed/quarantine",
    full_refresh: bool = False,
) -> dict[str, Any]:
    if any(is_remote(path) for path in (file_path, output_dir, quarantine_dir)):
        return _process_remote_logs(file_path, output_dir, quarantine_dir, full_refresh)

    file_path = Path(file_path)
    output_dir = Path(output_dir)
    quarantine_dir = Path(quarantine_dir)

    if not file_path.exists():
        raise FileNotFoundError(f"Arquivo nao encontrado: {file_path}")

    lake_path = output_dir.resolve()
    quarantine_path = quarantine_dir.resolve()
    if lake_path.is_relative_to(quarantine_path) or quarantine_path.is_relative_to(
        lake_path
    ):
        raise ValueError(
            "Lake e quarentena precisam de diretorios separados, "
            f"sem sobreposicao: {output_dir}, {quarantine_dir}"
        )

    if not full_refresh:
        for directory in (output_dir, quarantine_dir):
            if directory.exists() and any(
                path.is_file() for path in directory.rglob("*")
            ):
                raise _refuse_replacement(directory)

    logger.info("Iniciando pipeline: %s", file_path)

    try:
        # CSV defaults would strip quotes or split log lines containing commas.
        lf_raw = pl.scan_csv(
            file_path,
            has_header=False,
            schema={"raw": pl.String},
            separator="\n",
            quote_char=None,
            raise_if_empty=False,
        ).with_columns(pl.col("raw").fill_null(""))
        total_input = lf_raw.select(pl.len()).collect().item()
        if total_input == 0:
            raise ValueError(
                f"Arquivo de entrada vazio: {file_path}. Nenhum dado foi publicado."
            )
        logger.info("Total de linhas de entrada: %s", f"{total_input:,}")

        lf_typed = _extract_and_type(lf_raw)
        lf_valid, lf_quarantine = _apply_quality_rules(lf_typed)

        valid_count = lf_valid.select(pl.len()).collect().item()
        quarantine_count = lf_quarantine.select(pl.len()).collect().item()
        if total_input != valid_count + quarantine_count:
            raise ValueError(
                f"Contagem inconsistente para {file_path}: entrada={total_input}, "
                f"validos={valid_count}, rejeitados={quarantine_count}"
            )
        rejection_breakdown = (
            lf_quarantine.group_by("rejection_reason")
            .agg(pl.len().alias("count"))
            .collect()
        )

        logger.info(
            "Qualidade - Validos: %s | Rejeitados: %s | Taxa: %.2f%%",
            f"{valid_count:,}",
            f"{quarantine_count:,}",
            (quarantine_count / total_input * 100) if total_input else 0,
        )
        for row in rejection_breakdown.iter_rows(named=True):
            logger.info(
                "  -> %s: %s registros", row["rejection_reason"], f'{row["count"]:,}'
            )

        output_dir.parent.mkdir(parents=True, exist_ok=True)
        quarantine_dir.parent.mkdir(parents=True, exist_ok=True)
        with ExitStack() as staging:
            lake_stage = Path(
                staging.enter_context(
                    TemporaryDirectory(
                        prefix=f".{output_dir.name}.staging-", dir=output_dir.parent
                    )
                )
            )
            quarantine_stage = Path(
                staging.enter_context(
                    TemporaryDirectory(
                        prefix=f".{quarantine_dir.name}.staging-",
                        dir=quarantine_dir.parent,
                    )
                )
            )

            logger.info("Preparando Parquets em %s", lake_stage)
            if valid_count:
                lf_valid.sink_parquet(
                    pl.PartitionBy(lake_stage, key="dt_partition"), mkdir=True
                )
            else:
                lf_valid.sink_parquet(lake_stage / "_empty.parquet")

            if quarantine_count:
                logger.info("Preparando quarentena em %s", quarantine_stage)
                lf_quarantine.sink_parquet(quarantine_stage / "quarantine.parquet")

            _validate_prepared_output(lake_stage, _LOG_SCHEMA, valid_count)
            _validate_prepared_output(
                quarantine_stage, _QUARANTINE_SCHEMA, quarantine_count
            )
            logger.info(
                "Preparacao validada: %s validos e %s rejeitados",
                valid_count,
                quarantine_count,
            )
            publish_outputs(
                ((lake_stage, output_dir), (quarantine_stage, quarantine_dir))
            )

        return {
            "lake_path": str(output_dir),
            "quarantine_path": str(quarantine_dir),
            "metrics": {
                "total_input": total_input,
                "valid_count": valid_count,
                "quarantine_count": quarantine_count,
                "rejection_rate": quarantine_count / total_input if total_input else 0,
                "rejection_breakdown": rejection_breakdown.to_dicts(),
            },
        }

    except ComputeError as e:
        logger.error("Polars nao conseguiu processar %s: %s", file_path, e)
        raise
    except Exception:
        logger.exception("Falha ao processar %s", file_path)
        raise
