"""Measure pipeline throughput, memory, and storage on a synthetic log."""

from __future__ import annotations

import argparse
import logging
import multiprocessing
import platform
import random
import statistics
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from faker import Faker

from .generator import generate_mock_logs
from .processor import process_logs

SEED = 42


@dataclass(frozen=True)
class BenchmarkResult:
    raw_mb: float
    parquet_mb: float
    seconds: float
    rows_per_second: float
    peak_memory_mb: float | None

    @property
    def reduction_pct(self) -> float:
        return (1 - self.parquet_mb / self.raw_mb) * 100


def _peak_memory_mb() -> float | None:
    try:
        import resource
    except ImportError:  # Windows
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # ru_maxrss is in bytes on macOS and in KiB on Linux.
    return peak / 1e6 if sys.platform == "darwin" else peak * 1024 / 1e6


def _measure(raw: str, lake: str, quarantine: str) -> tuple[float, float | None]:
    logging.disable(logging.CRITICAL)
    start = time.perf_counter()
    process_logs(raw, lake, quarantine, full_refresh=True)
    return time.perf_counter() - start, _peak_memory_mb()


def run_benchmark(lines: int, runs: int, work_dir: Path) -> BenchmarkResult:
    raw = work_dir / "server.log"
    lake = work_dir / "logs_lake"
    random.seed(SEED)
    Faker.seed(SEED)
    generate_mock_logs(raw, lines=lines)

    # A fresh process per run keeps peak memory independent from generation
    # and from earlier runs.
    context = multiprocessing.get_context("spawn")
    samples = []
    for _ in range(runs):
        with context.Pool(1) as pool:
            samples.append(
                pool.apply(_measure, (str(raw), str(lake), str(work_dir / "rejected")))
            )

    seconds = statistics.median(elapsed for elapsed, _ in samples)
    peaks = [peak for _, peak in samples if peak is not None]
    return BenchmarkResult(
        raw_mb=raw.stat().st_size / 1e6,
        parquet_mb=sum(p.stat().st_size for p in lake.rglob("*.parquet")) / 1e6,
        seconds=seconds,
        rows_per_second=lines / seconds,
        peak_memory_mb=max(peaks) if peaks else None,
    )


def format_report(lines: int, runs: int, result: BenchmarkResult) -> str:
    peak = result.peak_memory_mb
    rows = [
        ("Rows", f"{lines:,}"),
        ("Raw log", f"{result.raw_mb:,.1f} MB"),
        ("Parquet lake", f"{result.parquet_mb:,.1f} MB"),
        ("Size reduction", f"{result.reduction_pct:.1f}%"),
        (f"Processing time (median of {runs})", f"{result.seconds:.1f} s"),
        ("Throughput", f"{result.rows_per_second:,.0f} rows/s"),
        ("Peak memory", f"{peak:,.0f} MB" if peak is not None else "n/a"),
    ]
    table = "\n".join(f"| {name} | {value} |" for name, value in rows)
    return (
        f"| Metric | Value |\n|---|---|\n{table}\n\n"
        f"Python {platform.python_version()}, Polars {pl.__version__}, "
        f"{platform.system()} {platform.machine()}"
    )


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lines", type=_positive_int, default=5_000_000)
    parser.add_argument("--runs", type=_positive_int, default=3)
    parser.add_argument(
        "--work-dir",
        default=".",
        help="Parent of the temporary benchmark directory (default: %(default)s)",
    )
    args = parser.parse_args()

    # /tmp is often a RAM disk, which would distort both timing and free memory.
    with TemporaryDirectory(prefix=".benchmark-", dir=args.work_dir) as directory:
        result = run_benchmark(args.lines, args.runs, Path(directory))
    print(format_report(args.lines, args.runs, result))


if __name__ == "__main__":
    main()
