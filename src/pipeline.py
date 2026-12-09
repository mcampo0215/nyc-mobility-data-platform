"""Run the local NYC taxi pipeline in dependency order.

Examples:
    .venv/bin/python -m src.pipeline
    .venv/bin/python -m src.pipeline --year 2024 --month 1 --skip-ingestion
"""

import argparse
import logging
import subprocess
import sys


LOGGER = logging.getLogger(__name__)

MODULES = (
    "src.transformation.clean_taxi_data",
    "src.transformation.enrich_taxi_data",
    "src.transformation.build_gold_data",
    "src.transformation.build_daily_gold_data",
)


def run_module(module: str, python: str, extra_args: tuple[str, ...] = ()) -> None:
    LOGGER.info("Running %s", module)
    completed = subprocess.run([python, "-m", module, *extra_args], check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"{module} failed with exit code {completed.returncode}")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Run the NYC mobility local pipeline")
    parser.add_argument("--year", type=int, choices=(2024,), default=2024)
    parser.add_argument("--month", type=int, choices=(1,), default=1)
    parser.add_argument("--python", default=".venv/bin/python")
    parser.add_argument("--skip-ingestion", action="store_true")
    args = parser.parse_args()

    try:
        if not args.skip_ingestion:
            run_module(
                "src.ingestion.download_taxi_data",
                args.python,
                ("--year", str(args.year), "--month", str(args.month)),
            )
        for module in MODULES:
            run_module(module, args.python)
        LOGGER.info("Local pipeline completed successfully")
        return 0
    except (OSError, RuntimeError) as exc:
        LOGGER.error("Local pipeline stopped: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
