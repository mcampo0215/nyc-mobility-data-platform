# NYC Mobility Data Platform

## Local setup

Requires Python 3.14 and Java 17. The tested combination is Python 3.14.4,
OpenJDK 17, PySpark 4.2.1, pandas 2.3.3, and PyArrow 26.0.0.

```bash
python3.14 -m venv .venv
.venv/bin/pip install -r requirements.txt
java -version
```

## Run locally

The baseline pipeline processes January 2024. It runs ingestion, cleaning,
zone enrichment, and both Gold summaries in dependency order. `--skip-ingestion`
uses already downloaded local data.

```bash
.venv/bin/python -m src.pipeline
.venv/bin/python -m src.pipeline --skip-ingestion
```

To rerun only the download step:

```bash
.venv/bin/python -m src.ingestion.download_taxi_data --year 2024 --month 1
```

The pipeline writes local Parquet data under `data/raw/`, `data/silver/`,
`data/rejected/`, and `data/gold/`. Generated data and virtual environments
are ignored and should not be committed.

## AWS account setup

Create an AWS account only if you have completed the AWS account email,
payment, and identity verification steps. Once signed in:

1. Enable MFA for the root account and do not use the root account for daily work.
2. Create an IAM Identity Center permission set or an IAM user for local CLI use.
3. Prefer IAM Identity Center SSO. It uses temporary credentials and is safer than an
   access key stored on disk.
4. Configure the AWS CLI:

```bash
aws configure sso
aws sts get-caller-identity
```

Use region `us-east-1` and bucket `nyc-mob` if available. Bucket names are globally
unique, so AWS will tell you if this name is already owned by someone else.

The S3 publisher creates no resources. It verifies a credential and bucket, then
uploads project-owned Parquet and `_SUCCESS` files under layer-specific prefixes.
Reruns stop rather than silently overwrite or delete stale objects.

```bash
.venv/bin/python -m src.cloud.s3_publish --manifest-only --region us-east-1
.venv/bin/python -m src.cloud.s3_publish --bucket nyc-mob --region us-east-1
```

S3 charges can include storage and requests; data transfer also may be billable.
Use block public access, AES-256 or KMS encryption, least-privilege access, and
account for object versions before cleanup.