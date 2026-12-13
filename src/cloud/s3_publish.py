"""Publish validated local datasets to the project S3 bucket with the AWS CLI.

Safety behavior:
- Refuses to run as the AWS root user.
- Verifies the bucket is owned by the caller's account, blocks public access
  and has default encryption before uploading.
- Refuses a rerun when a prefix contains objects that are not part of the
  current local dataset (for example, stale Spark part files). Removing stale
  objects is a deliberate manual step.
- Re-uploading identical keys overwrites them, so interrupted runs are safe to
  repeat.
- After upload, every expected key is listed and its size compared with the
  local file.
"""

import argparse
import json
import logging
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from src.config import PIPELINE_CONFIG, PipelineConfig


LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class AwsCli:
    region: str
    profile: str | None = None
    executable: str = "aws"

    def run(self, arguments: list[str]) -> subprocess.CompletedProcess:
        command = [self.executable, "--region", self.region, "--no-cli-pager", "--output", "json"]
        if self.profile:
            command += ["--profile", self.profile]
        return subprocess.run([*command, *arguments], check=True, text=True, capture_output=True)

    def run_json(self, arguments: list[str]) -> dict:
        stdout = self.run(arguments).stdout
        return json.loads(stdout) if stdout.strip() else {}


def datasets(config: PipelineConfig) -> dict[str, tuple[Path, str]]:
    partition = f"year={config.year:04d}/month={config.month:02d}"
    return {
        "raw": (config.raw_taxi_path, f"raw/yellow_taxi/{partition}"),
        "reference": (config.zone_lookup_path, "reference/taxi_zones"),
        "silver_cleaned": (config.silver_path, f"silver/yellow_taxi_cleaned/{partition}"),
        "silver_enriched": (config.enriched_path, f"silver/yellow_taxi_enriched/{partition}"),
        "rejected": (config.rejected_path, f"rejected/yellow_taxi/{partition}"),
        "gold_borough": (config.borough_gold_path, f"gold/borough_trip_summary/{partition}"),
        "gold_daily": (config.daily_gold_path, f"gold/daily_trip_summary/{partition}"),
    }


def verify_identity(cli: AwsCli) -> dict:
    identity = cli.run_json(["sts", "get-caller-identity"])
    if identity["Arn"].endswith(":root"):
        raise RuntimeError("Refusing to publish as the AWS root user; use the project IAM user profile")
    return identity


def verify_bucket(cli: AwsCli, bucket: str, account: str) -> None:
    cli.run(["s3api", "head-bucket", "--bucket", bucket, "--expected-bucket-owner", account])

    block = cli.run_json([
        "s3api", "get-public-access-block", "--bucket", bucket, "--expected-bucket-owner", account,
    ])["PublicAccessBlockConfiguration"]
    if not all(block.values()):
        raise RuntimeError(f"Bucket {bucket} does not block all public access: {block}")

    rules = cli.run_json([
        "s3api", "get-bucket-encryption", "--bucket", bucket, "--expected-bucket-owner", account,
    ])["ServerSideEncryptionConfiguration"]["Rules"]
    if not rules:
        raise RuntimeError(f"Bucket {bucket} has no default encryption")


def existing_objects(cli: AwsCli, bucket: str, prefix: str) -> dict[str, int]:
    objects: dict[str, int] = {}
    continuation = None
    while True:
        arguments = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix.rstrip("/") + "/"]
        if continuation:
            arguments += ["--continuation-token", continuation]
        payload = cli.run_json(arguments)
        objects.update({item["Key"]: item["Size"] for item in payload.get("Contents", [])})
        if not payload.get("IsTruncated"):
            return objects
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


def planned_objects(local_path: Path, prefix: str) -> dict[str, Path]:
    files = expected_files(local_path)
    if not files:
        raise RuntimeError(f"No publishable files found in {local_path}")
    base = local_path.parent if local_path.is_file() else local_path
    return {f"{prefix.rstrip('/')}/{path.relative_to(base).as_posix()}": path for path in files}


def upload_dataset(
    cli: AwsCli, bucket: str, account: str, local_path: Path, prefix: str, dry_run: bool = False
) -> dict:
    plan = planned_objects(local_path, prefix)
    stale_keys = set(existing_objects(cli, bucket, prefix)) - set(plan)
    if stale_keys:
        raise RuntimeError(
            f"Refusing rerun: stale S3 objects exist under s3://{bucket}/{prefix}/: "
            + ", ".join(sorted(stale_keys)[:10])
        )

    summary = {
        "local_path": str(local_path),
        "s3_uri": f"s3://{bucket}/{prefix.rstrip('/')}/",
        "file_count": len(plan),
        "total_bytes": sum(path.stat().st_size for path in plan.values()),
    }
    if dry_run:
        return summary

    for key, path in plan.items():
        cli.run([
            "s3api", "put-object", "--bucket", bucket, "--key", key, "--body", str(path),
            "--server-side-encryption", "AES256", "--expected-bucket-owner", account,
        ])
        LOGGER.info("Uploaded s3://%s/%s", bucket, key)

    uploaded = existing_objects(cli, bucket, prefix)
    mismatched = [
        key for key, path in plan.items() if uploaded.get(key) != path.stat().st_size
    ]
    if mismatched:
        raise RuntimeError(f"Uploaded object missing or size mismatch: {', '.join(mismatched[:10])}")
    return summary


def publish(
    cli: AwsCli, bucket: str, selected: list[str], config: PipelineConfig, dry_run: bool
) -> dict:
    identity = verify_identity(cli)
    LOGGER.info("Publishing as %s", identity["Arn"].split(":", 5)[-1])
    verify_bucket(cli, bucket, identity["Account"])

    manifest = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "region": cli.region,
        "bucket": bucket,
        "dry_run": dry_run,
        "datasets": [],
    }
    for name, (local_path, prefix) in datasets(config).items():
        if name not in selected:
            continue
        entry = upload_dataset(cli, bucket, identity["Account"], local_path, prefix, dry_run)
        manifest["datasets"].append({"name": name, **entry})

    if not dry_run:
        manifest = write_manifest(config.project_root / "data/s3_publish_manifest.json", manifest)
    return manifest


def write_manifest(path: Path, manifest: dict) -> dict:
    """Merge this run's datasets into the existing manifest for the same bucket."""
    merged = dict(manifest)
    if path.exists():
        previous = json.loads(path.read_text(encoding="utf-8"))
        if previous.get("bucket") == manifest["bucket"]:
            current = {entry["name"] for entry in manifest["datasets"]}
            merged["datasets"] = [
                entry for entry in previous.get("datasets", []) if entry["name"] not in current
            ] + manifest["datasets"]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    LOGGER.info("Wrote manifest %s", path)
    return merged


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    names = list(datasets(PIPELINE_CONFIG))
    parser = argparse.ArgumentParser(description="Publish validated local datasets to Amazon S3")
    parser.add_argument("--bucket", default=os.environ.get("NYC_MOBILITY_S3_BUCKET"),
                        help="Target bucket (or NYC_MOBILITY_S3_BUCKET)")
    parser.add_argument("--profile", default=os.environ.get("NYC_MOBILITY_AWS_PROFILE"),
                        help="AWS CLI profile (or NYC_MOBILITY_AWS_PROFILE)")
    parser.add_argument("--region", default=PIPELINE_CONFIG.aws_region)
    parser.add_argument("--aws-cli", default=os.environ.get("AWS_CLI", "aws"),
                        help="AWS CLI executable (or AWS_CLI)")
    parser.add_argument("--dataset", action="append", choices=names,
                        help="Dataset to publish; repeatable. Defaults to all.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Verify identity and bucket and show the plan without uploading")
    args = parser.parse_args()
    if not args.bucket:
        parser.error("--bucket or NYC_MOBILITY_S3_BUCKET is required")

    cli = AwsCli(region=args.region, profile=args.profile, executable=args.aws_cli)
    try:
        manifest = publish(cli, args.bucket, args.dataset or names, PIPELINE_CONFIG, args.dry_run)
        print(json.dumps(manifest, indent=2))
        return 0
    except subprocess.CalledProcessError as exc:
        LOGGER.error("AWS CLI failed (exit %s): %s", exc.returncode, exc.stderr.strip())
        return 1
    except (FileNotFoundError, RuntimeError, KeyError) as exc:
        LOGGER.error("S3 publish stopped: %r", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
