"""Fail-fast local batch runner for the retail portfolio (v2 upgrade).

Run from repository root with activated venv and Snowflake env loaded:
    python -m src.run_pipeline --count 1000
    python -m src.run_pipeline --count 1000000 --customer-version 2

New SCD2 history is visible after changing customer-version from 1 to 2
on a separate run. This script does not schedule itself.
"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def run_step(label: str, command: list[str]) -> None:
    print(f"\n{'=' * 64}\nSTART: {label}", flush=True)
    started = time.monotonic()
    subprocess.run(command, cwd=ROOT, env=os.environ.copy(), check=True)
    print(f"SUCCESS: {label} ({time.monotonic() - started:.1f}s)", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Retail batch pipeline")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--customer-count", type=int, default=5000)
    parser.add_argument("--customer-version", type=int, choices=(1, 2), default=1)
    parser.add_argument("--full-refresh", action="store_true",
                        help="Rebuild entire dbt daily_sales model when input history changes")
    args = parser.parse_args()
    if not 1 <= args.count <= 2_000_000:
        parser.error("--count must be between 1 and 2,000,000")
    if not 1 <= args.customer_count <= 100_000:
        parser.error("--customer-count must be between 1 and 100,000")
    missing = [k for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_WAREHOUSE",
                           "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA") if not os.getenv(k)]
    if missing:
        print("Missing Snowflake settings: " + ", ".join(missing), file=sys.stderr)
        return 2
    if not shutil.which("java") or not shutil.which("dbt"):
        print("Activate .venv and ensure Java 17 and dbt are available", file=sys.stderr)
        return 2
    stages = [
        ("Generate orders and customer profiles",
         [sys.executable, "-m", "src.generate_data", "--count", str(args.count),
          "--customer-count", str(args.customer_count),
          "--customer-version", str(args.customer_version)]),
        ("Run unit tests", [sys.executable, "-m", "pytest", "-q", "tests/"]),
        ("PySpark clean and write Silver Parquet",
         [sys.executable, "-m", "src.transform_orders"]),
        ("Snowflake staged bulk ingestion",
         [sys.executable, "-m", "src.load_bulk_snowflake"]),
        ("dbt transformations, incremental models and SCD2 snapshot",
         ["dbt", "build", "--project-dir", "dbt"] +\n         (["--full-refresh"] if args.full_refresh else [])),
    ]
    start = time.monotonic()
    for name, cmd in stages:
        try:
            run_step(name, cmd)
        except subprocess.CalledProcessError as exc:
            print(f"PIPELINE FAILED: {name} (exit {exc.returncode})", file=sys.stderr)
            return exc.returncode or 1
        except KeyboardInterrupt:
            print("Pipeline interrupted", file=sys.stderr)
            return 130
    print(f"PIPELINE SUCCESS: {len(stages)} stages in {time.monotonic()-start:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
