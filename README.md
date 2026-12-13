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

## AWS setup

The cloud layer runs in one AWS account and region (`us-east-2`). Never use
the root user for project work.

1. Secure the root user with MFA and create a monthly cost budget alert.
2. As root, create an IAM user for the project with **no** managed or admin
   policies. Attach the inline policy rendered from
   [`infra/iam/project-user-policy.template.json`](infra/iam/project-user-policy.template.json),
   which grants access only to the project bucket, the `nyc_mobility` Glue
   database and the `nyc-mobility` Athena workgroup:

   ```bash
   BUCKET=<your-bucket> REGION=us-east-2 ACCOUNT_ID=<account-id> \
     envsubst < infra/iam/project-user-policy.template.json > /tmp/policy.json
   aws iam put-user-policy --user-name <project-user> \
     --policy-name nyc-mobility-project-access --policy-document file:///tmp/policy.json
   ```

3. Configure a CLI profile for that user and confirm the identity is the IAM
   user, not `:root`:

   ```bash
   aws configure --profile <project-profile>
   aws sts get-caller-identity --profile <project-profile>
   ```

   The access key is a long-lived secret stored in `~/.aws/credentials`;
   deactivate it in IAM when the project is finished.

### Create the bucket

Bucket names are globally unique. Create it private, encrypted and without
versioning:

```bash
P="--profile <project-profile> --region us-east-2"
aws s3api create-bucket --bucket <your-bucket> \
  --create-bucket-configuration LocationConstraint=us-east-2 \
  --object-ownership BucketOwnerEnforced $P
aws s3api put-public-access-block --bucket <your-bucket> $P \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket <your-bucket> $P \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
```

### Publish datasets to S3

```bash
export NYC_MOBILITY_S3_BUCKET=<your-bucket>
export NYC_MOBILITY_AWS_PROFILE=<project-profile>
.venv/bin/python -m src.cloud.s3_publish --dry-run   # checks only, no uploads
.venv/bin/python -m src.cloud.s3_publish             # all datasets
.venv/bin/python -m src.cloud.s3_publish --dataset gold_daily   # one dataset
```

Set `AWS_CLI` to choose a specific `aws` executable. The publisher creates no
AWS resources. Before uploading it:

- refuses to run as the root user;
- verifies the bucket is owned by the caller's account, blocks all public
  access and has default encryption;
- refuses to run if a dataset prefix contains objects that are not in the
  current local output (for example, part files from an earlier Spark run).
  Removing stale objects is a deliberate manual step.

Re-uploading the same keys overwrites them, so interrupted runs can be
repeated. After each dataset it lists the prefix and checks every object's
size against the local file. Results are merged into the git-ignored
`data/s3_publish_manifest.json`.

S3 layout (Hive-style `year=`/`month=` partitions for Glue and Athena):

| Dataset | S3 prefix |
|---|---|
| Raw TLC source | `raw/yellow_taxi/year=2024/month=01/` |
| Taxi zone lookup | `reference/taxi_zones/` |
| Cleaned Silver | `silver/yellow_taxi_cleaned/year=2024/month=01/` |
| Enriched Silver | `silver/yellow_taxi_enriched/year=2024/month=01/` |
| Rejected records | `rejected/yellow_taxi/year=2024/month=01/` |
| Borough Gold | `gold/borough_trip_summary/year=2024/month=01/` |
| Daily Gold | `gold/daily_trip_summary/year=2024/month=01/` |

January 2024 publishes 21 objects (233.9 MB). Storage costs roughly $0.005 per
month in `us-east-2`; request charges are negligible at this scale. To remove
all cost, delete the bucket's objects and then the bucket.