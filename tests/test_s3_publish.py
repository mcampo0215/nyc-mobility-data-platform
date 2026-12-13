import subprocess

import pytest

from src.cloud import s3_publish
from src.cloud.s3_publish import AwsCli


class FakeCli(AwsCli):
    """Answers AWS CLI calls from an in-memory bucket and records them."""

    def __init__(self, objects=None, pages=None):
        super().__init__(region="us-east-2")
        object.__setattr__(self, "objects", dict(objects or {}))
        object.__setattr__(self, "pages", pages)
        object.__setattr__(self, "calls", [])

    def run_json(self, arguments):
        self.calls.append(arguments)
        if arguments[:2] == ["s3api", "list-objects-v2"]:
            if self.pages:
                return self.pages.pop(0)
            prefix = arguments[arguments.index("--prefix") + 1]
            return {"Contents": [
                {"Key": key, "Size": size} for key, size in self.objects.items() if key.startswith(prefix)
            ]}
        raise AssertionError(f"unexpected call {arguments}")

    def run(self, arguments):
        self.calls.append(arguments)
        if arguments[:2] == ["s3api", "put-object"]:
            key = arguments[arguments.index("--key") + 1]
            body = arguments[arguments.index("--body") + 1]
            self.objects[key] = len(open(body, "rb").read())
        return subprocess.CompletedProcess([], 0, stdout="", stderr="")


@pytest.fixture
def dataset(tmp_path):
    path = tmp_path / "dataset"
    path.mkdir()
    (path / "part-0.parquet").write_bytes(b"parquet")
    (path / "_SUCCESS").write_text("", encoding="utf-8")
    (path / ".part-0.parquet.crc").write_text("crc", encoding="utf-8")
    return path


def test_expected_files_skips_checksums(dataset):
    assert s3_publish.expected_files(dataset) == [dataset / "_SUCCESS", dataset / "part-0.parquet"]


def test_aws_cli_passes_profile_and_region(monkeypatch):
    captured = {}
    monkeypatch.setattr(subprocess, "run", lambda command, **kwargs: captured.setdefault("command", command))
    AwsCli(region="us-east-2", profile="dev", executable="/opt/aws").run(["sts", "get-caller-identity"])
    command = captured["command"]
    assert command[0] == "/opt/aws"
    assert command[command.index("--profile") + 1] == "dev"
    assert command[command.index("--region") + 1] == "us-east-2"


def test_verify_identity_rejects_root(monkeypatch):
    cli = AwsCli(region="us-east-2")
    monkeypatch.setattr(AwsCli, "run_json", lambda self, args: {"Account": "1", "Arn": "arn:aws:iam::1:root"})
    with pytest.raises(RuntimeError, match="root"):
        s3_publish.verify_identity(cli)


def test_verify_bucket_rejects_partial_public_access_block(monkeypatch):
    monkeypatch.setattr(AwsCli, "run", lambda self, args: None)
    monkeypatch.setattr(AwsCli, "run_json", lambda self, args: {"PublicAccessBlockConfiguration": {
        "BlockPublicAcls": True, "IgnorePublicAcls": True,
        "BlockPublicPolicy": False, "RestrictPublicBuckets": True,
    }})
    with pytest.raises(RuntimeError, match="public access"):
        s3_publish.verify_bucket(AwsCli(region="us-east-2"), "bucket", "1")


def test_upload_stops_on_stale_object(dataset):
    cli = FakeCli(objects={"gold/test/part-old.parquet": 5})
    with pytest.raises(RuntimeError, match="stale S3 objects"):
        s3_publish.upload_dataset(cli, "bucket", "1", dataset, "gold/test")
    assert not any(call[1] == "put-object" for call in cli.calls)


def test_upload_is_encrypted_owner_checked_and_verified(dataset):
    cli = FakeCli()
    result = s3_publish.upload_dataset(cli, "bucket", "123", dataset, "gold/test")

    puts = [call for call in cli.calls if call[1] == "put-object"]
    assert len(puts) == 2
    assert all("AES256" in call and call[call.index("--expected-bucket-owner") + 1] == "123" for call in puts)
    assert set(cli.objects) == {"gold/test/_SUCCESS", "gold/test/part-0.parquet"}
    assert result["file_count"] == 2
    assert result["total_bytes"] == len(b"parquet")


def test_upload_rerun_over_same_keys_is_allowed(dataset):
    cli = FakeCli(objects={"gold/test/part-0.parquet": 7, "gold/test/_SUCCESS": 0})
    assert s3_publish.upload_dataset(cli, "bucket", "1", dataset, "gold/test")["file_count"] == 2


def test_upload_detects_size_mismatch(dataset, monkeypatch):
    cli = FakeCli()
    original = FakeCli.run

    def truncated_put(self, arguments):
        result = original(self, arguments)
        if arguments[1] == "put-object":
            self.objects[arguments[arguments.index("--key") + 1]] = 0
        return result

    monkeypatch.setattr(FakeCli, "run", truncated_put)
    with pytest.raises(RuntimeError, match="size mismatch"):
        s3_publish.upload_dataset(cli, "bucket", "1", dataset, "gold/test")


def test_dry_run_uploads_nothing(dataset):
    cli = FakeCli()
    result = s3_publish.upload_dataset(cli, "bucket", "1", dataset, "gold/test", dry_run=True)
    assert result["file_count"] == 2
    assert cli.objects == {}


def test_single_file_dataset_uses_file_name(tmp_path):
    csv = tmp_path / "taxi_zone_lookup.csv"
    csv.write_text("LocationID\n1\n", encoding="utf-8")
    assert list(s3_publish.planned_objects(csv, "reference/taxi_zones")) == [
        "reference/taxi_zones/taxi_zone_lookup.csv"
    ]


def test_existing_objects_paginates():
    cli = FakeCli(pages=[
        {"IsTruncated": True, "NextContinuationToken": "next", "Contents": [{"Key": "a", "Size": 1}]},
        {"IsTruncated": False, "Contents": [{"Key": "b", "Size": 2}]},
    ])
    assert s3_publish.existing_objects(cli, "bucket", "gold/test") == {"a": 1, "b": 2}
    assert "--continuation-token" in cli.calls[1]


def test_partial_publish_merges_manifest(tmp_path):
    path = tmp_path / "manifest.json"
    s3_publish.write_manifest(path, {"bucket": "b", "datasets": [{"name": "raw"}, {"name": "gold_daily", "v": 1}]})
    merged = s3_publish.write_manifest(path, {"bucket": "b", "datasets": [{"name": "gold_daily", "v": 2}]})
    assert merged["datasets"] == [{"name": "raw"}, {"name": "gold_daily", "v": 2}]
