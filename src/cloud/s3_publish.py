"""Publish local Parquet datasets to the project S3 bucket with AWS CLI.

This module performs no AWS writes until credentials and a confirmed bucket
are available. Reruns upload current Parquet/_SUCCESS files but never delete
stale S3 objects; stale objects are reported for manual review.
"""

import argparse
import json
import logging
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from src.config import PIPELINE_CONFIG


LOGGER = logging.getLogger(__name__)

DATASETS = {
    "raw": ("data/raw/yellow_tripdata_2024-01.parquet", "raw/yellow_taxi/year=2024/month=01"),
    "reference": ("data/reference/taxi_zone_lookup.csv", "reference/taxi_zones"),
    "silver_cleaned": ("data/silver/yellow_taxi_2024_01", "silver/yellow_taxi_cleaned/year=2024/month=01"),
    "silver_enriched": ("data/silver/yellow_taxi_enriched_2024_01", "silver/yellow_taxi_enriched/year=2024/month=01"),
    "rejected": ("data/rejected/yellow_taxi_2024_01", "rejected/yellow_taxi/year=2024/month=01"),
    "gold_borough": ("data/gold/borough_trip_summary_2024_01", "gold/borough_trip_summary/year=2024/month=01"),
    "gold_daily": ("data/gold/daily_trip_summary_2024_01", "gold/daily_trip_summary/year=2024/month=01"),
}


def run_aws(arguments: list[str], region: str) -> subprocess.CompletedProcess:
    command = ["aws", "--region", region, "--no-cli-pager", *arguments]
    return subprocess.run(command, check=True, text=True, capture_output=True)


def verify_identity(region: str) -> dict:
    result = run_aws(["sts", "get-caller-identity", "--output", "json"], region)
    return json.loads(result.stdout)


def verify_bucket(bucket: str, region: str) -> dict:
    result = run_aws(["s3api", "head-bucket", "--bucket", bucket], region)
    return {"bucket": bucket, "exists": result.returncode == 0}


def existing_keys(bucket: str, region: str, prefix: str) -> set[str]:
    keys = set()
    continuation = None
    while True:
        arguments = [
            "s3api",
            "list-objects-v2",
            "--bucket",
            bucket,
            "--prefix",
            prefix.rstrip("/") + "/",
            "--output",
            "json",
        ]
        if continuation:
            arguments.extend(["--continuation-token", continuation])
        result = run_aws(arguments, region)
        payload = json.loads(result.stdout)
        keys.update(item["Key"] for item in payload.get("Contents", []))
        if not payload.get("IsTruncated"):
            return keys
        continuation = payload["NextContinuationToken"]


def expected_files(local_path: Path) -> list[Path]:
    if local_path.is_file():
        return [local_path]
    if not local_path.is_dir():
        raise FileNotFoundError(f"Local dataset does not exist: {local_path}")
    return sorted(
        path for path in local_path.rglob("*")
        if path.is_file() and (path.suffix == ".parquet" or path.name == "_SUCCESS")
    )


def upload_dataset(bucket: str, region: str, local_path: Path, prefix: str) -> dict:
    files = expected_files(local_path)
    if not files:
        raise RuntimeError(f"No publishable files found in {local_path}")

    if local_path.is_file():
        relative_files = [local_file.name for local_file in files]
    else:
        relative_files = [local_file.relative_to(local_path).as_posix() for local_file in files]
    expected_keys = {f"{prefix.rstrip('/')}/{relative}" for relative in relative_files}
    stale_keys = existing_keys(bucket, region, prefix) - expected_keys
    if stale_keys:
        raise RuntimeError(
            f"Refusing rerun: stale S3 objects exist under s3://{bucket}/{prefix}: "
            + ", ".join(sorted(stale_keys)[:10])
        )

    for local_file, relative in zip(files, relative_files):
        result = run_aws([
            "s3api",
            "put-object",
            "--bucket",
            bucket,
            "--key",
            f"{prefix.rstrip('/')}/{relative}",
            "--body",
            str(local_file),
            "--server-side-encryption",
            "AES256",
        ], region)
        LOGGER.info("Uploaded s3://%s/%s", bucket, f"{prefix.rstrip('/')}/{relative}")

    return {
        "local_path": str(local_path),
        "s3_uri": f"s3://{bucket}/{prefix}",
        "file_count": len(files),
    }


def build_manifest(bucket: str, region: str) -> dict:
    manifest = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "region": region,
        "bucket": bucket,
        "datasets": [],
    }
    for name, (relative_path, prefix) in DATASETS.items():
        local_path = PIPELINE_CONFIG.project_root / relative_path
        entry = upload_dataset(bucket, region, local_path, prefix)
        entry["name"] = name
        manifest["datasets"].append(entry)

    manifest_path = PIPELINE_CONFIG.project_root / "data/s3_publish_manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    LOGGER.info("Wrote manifest %s", manifest_path)
    return manifest


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Publish validated local datasets to Amazon S3")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", default=PIPELINE_CONFIG.aws_region)
    parser.add_argument("--manifest-only", action="store_true")
    args = parser.parse_args()

    try:
        if args.manifest_only:
            identity = verify_identity(args.region)
            print(json.dumps({
                "account": identity.get("Account"),
                "arn": identity.get("Arn"),
            }, indent=2))
            return 0
        verify_bucket(args.bucket, args.region)
        manifest = build_manifest(args.bucket, args.region)
        print(json.dumps(manifest, indent=2))
        return 0
    except subprocess.CalledProcessError as exc:
        LOGGER.error("AWS CLI failed (exit %s): %s", exc.returncode, exc.stderr.strip())
        return 1
    except (FileNotFoundError, RuntimeError) as exc:
        LOGGER.error("S3 publish stopped: %s", exc)
        return 1
    except KeyError as exc:
        LOGGER.error("AWS identity response missing %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
