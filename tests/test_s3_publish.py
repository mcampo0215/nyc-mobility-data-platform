import json
import subprocess
from pathlib import Path

import pytest

from src.cloud import s3_publish


def completed(stdout=""):
    return subprocess.CompletedProcess([], 0, stdout=stdout, stderr="")


def test_expected_files(tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    (dataset / "part.parquet").write_bytes(b"parquet")
    (dataset / "_SUCCESS").write_text("", encoding="utf-8")
    (dataset / ".hidden.crc").write_text("", encoding="utf-8")

    assert s3_publish.expected_files(dataset) == [
        dataset / "_SUCCESS",
        dataset / "part.parquet",
    ]


def test_upload_dataset_stops_on_stale_object(monkeypatch, tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    (dataset / "part.parquet").write_bytes(b"parquet")

    monkeypatch.setattr(
        s3_publish,
        "existing_keys",
        lambda bucket, region, prefix: {"gold/test/old.parquet"},
    )

    with pytest.raises(RuntimeError, match="stale S3 objects"):
        s3_publish.upload_dataset("test-bucket", "us-east-1", dataset, "gold/test")


def test_upload_dataset_uses_encrypted_put(monkeypatch, tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    local_file = dataset / "part.parquet"
    local_file.write_bytes(b"parquet")
    calls = []

    monkeypatch.setattr(
        s3_publish,
        "existing_keys",
        lambda bucket, region, prefix: set(),
    )

    def fake_run(arguments, region):
        calls.append((arguments, region))
        return completed()

    monkeypatch.setattr(s3_publish, "run_aws", fake_run)
    result = s3_publish.upload_dataset("test-bucket", "us-east-1", dataset, "gold/test")

    assert result["file_count"] == 1
    assert "put-object" in calls[0][0]
    assert "AES256" in calls[0][0]


def test_existing_keys_paginates(monkeypatch):
    responses = [
        completed(json.dumps({
            "IsTruncated": True,
            "NextContinuationToken": "next",
            "Contents": [{"Key": "gold/test/a.parquet"}],
        })),
        completed(json.dumps({
            "IsTruncated": False,
            "Contents": [{"Key": "gold/test/b.parquet"}],
        })),
    ]
    monkeypatch.setattr(s3_publish, "run_aws", lambda arguments, region: responses.pop(0))

    assert s3_publish.existing_keys("test-bucket", "us-east-1", "gold/test") == {
        "gold/test/a.parquet",
        "gold/test/b.parquet",
    }
