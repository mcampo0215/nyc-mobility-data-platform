import argparse
import hashlib
import logging
import sys
import tempfile
from pathlib import Path

import requests

from src.config import PIPELINE_CONFIG, PipelineConfig

LOGGER = logging.getLogger(__name__)

TAXI_DATA_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def download_file(url: str, destination: Path, timeout: int = 60) -> bool:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        LOGGER.info("Already present: %s (sha256=%s)", destination, sha256(destination))
        return False

    LOGGER.info("Downloading %s", url)
    temp_path = None
    try:
        with requests.get(url, stream=True, timeout=timeout) as response:
            response.raise_for_status()
            with tempfile.NamedTemporaryFile(
                dir=destination.parent,
                prefix=f".{destination.name}.",
                suffix=".part",
                delete=False,
            ) as temp_file:
                temp_path = Path(temp_file.name)
                for block in response.iter_content(chunk_size=1024 * 1024):
                    if block:
                        temp_file.write(block)
        temp_path.replace(destination)
        LOGGER.info("Downloaded %s (sha256=%s)", destination, sha256(destination))
        return True
    except requests.RequestException as exc:
        LOGGER.error("Download failed for %s: %s", url, exc)
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
        raise


def download_taxi_data(config: PipelineConfig = PIPELINE_CONFIG) -> None:
    taxi_url = f"{TAXI_DATA_URL}/yellow_tripdata_{config.month_tag}.parquet"
    download_file(taxi_url, config.raw_taxi_path)
    download_file(ZONE_LOOKUP_URL, config.zone_lookup_path)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Download one month of NYC TLC yellow taxi data")
    parser.add_argument("--year", type=int, default=PIPELINE_CONFIG.year)
    parser.add_argument("--month", type=int, choices=range(1, 13), default=PIPELINE_CONFIG.month)
    args = parser.parse_args()
    if not 1 <= args.month <= 12:
        parser.error("month must be between 1 and 12")

    config = PipelineConfig(project_root=PIPELINE_CONFIG.project_root, year=args.year, month=args.month)
    try:
        download_taxi_data(config)
        return 0
    except Exception:
        LOGGER.exception("Ingestion failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())