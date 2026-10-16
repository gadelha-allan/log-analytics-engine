from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

from .generator import generate_mock_logs
from .object_storage import is_remote
from .processor import FullRefreshRequiredError, process_logs

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def run_pipeline(
    raw_path: str | Path = "data/raw/server.log",
    processed_dir: str | Path = "data/processed/logs_lake",
    quarantine_dir: str | Path = "data/processed/quarantine",
    generate_if_missing: bool = False,
    lines: int = 5_000_000,
    full_refresh: bool = False,
) -> dict:
    if is_remote(raw_path):
        if generate_if_missing:
            raise ValueError("--generate exige um caminho local em --raw.")
    elif not Path(raw_path).exists():
        if generate_if_missing:
            logger.warning("Arquivo %s nao existe; gerando %s linhas", raw_path, lines)
            generate_mock_logs(raw_path, lines=lines)
        else:
            logger.error("Arquivo nao encontrado: %s", raw_path)
            logger.error("Use --generate para criar dados sinteticos.")
            sys.exit(1)

    start_time = time.perf_counter()

    try:
        logger.info("Processando %s", raw_path)
        publication = process_logs(
            file_path=raw_path,
            output_dir=processed_dir,
            quarantine_dir=quarantine_dir,
            full_refresh=full_refresh,
        )

        elapsed = time.perf_counter() - start_time
        metrics = publication["metrics"]
        throughput = metrics["valid_count"] / elapsed if elapsed > 0 else 0

        logger.info("Pipeline concluido: %s", raw_path)
        logger.info("Lake publicado em %s", publication["lake_path"])
        logger.info("Quarentena publicada em %s", publication["quarantine_path"])
        logger.info("Tempo total: %.2f s", elapsed)
        logger.info("Linhas de entrada: %s", f'{metrics["total_input"]:,}')
        logger.info("Linhas validas: %s", f'{metrics["valid_count"]:,}')
        logger.info(
            "Rejeitadas: %s (%.2f%%)",
            f'{metrics["quarantine_count"]:,}',
            metrics["rejection_rate"] * 100,
        )
        logger.info("Linhas por segundo: %s", f"{throughput:,.0f}")

        return publication

    except FullRefreshRequiredError as exc:
        logger.error("%s", exc)
        raise
    except FileNotFoundError:
        logger.error("Arquivo nao encontrado: %s", raw_path)
        raise
    except Exception:
        logger.exception("Falha no pipeline para %s", raw_path)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pipeline ETL para processamento de logs de servidor"
    )
    parser.add_argument(
        "--raw",
        default="data/raw/server.log",
        help="Caminho local ou URL fsspec do arquivo .log",
    )
    parser.add_argument(
        "--output",
        default="data/processed/logs_lake",
        help="Diretorio de saida ou URL fsspec, como s3://bucket/logs_lake",
    )
    parser.add_argument(
        "--quarantine",
        default="data/processed/quarantine",
        help="Diretorio de quarentena ou URL fsspec",
    )
    parser.add_argument(
        "--generate", action="store_true", help="Gera logs se arquivo nao existir"
    )
    parser.add_argument(
        "--lines", type=int, default=5_000_000, help="Numero de linhas a gerar"
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help=(
            "Autoriza substituir os dados publicados por uma reconstrucao completa; "
            "a entrada deve conter todo o conjunto desejado"
        ),
    )
    args = parser.parse_args()

    try:
        run_pipeline(
            raw_path=args.raw,
            processed_dir=args.output,
            quarantine_dir=args.quarantine,
            generate_if_missing=args.generate,
            lines=args.lines,
            full_refresh=args.full_refresh,
        )
    except FullRefreshRequiredError:
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
