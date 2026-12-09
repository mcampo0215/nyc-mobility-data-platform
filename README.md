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