from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    project_root: Path
    year: int = 2024
    month: int = 1
    spark_master: str = "local[*]"
    speed_outlier_mph: float = 100.0
    duration_outlier_min: float = 180.0
    aws_region: str = "us-east-1"
    s3_bucket: str = "nyc-mob"

    @property
    def month_tag(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def month_name(self) -> str:
        return f"{self.year:04d}_{self.month:02d}"

    @property
    def raw_taxi_path(self) -> Path:
        return self.project_root / "data/raw" / f"yellow_tripdata_{self.month_tag}.parquet"

    @property
    def zone_lookup_path(self) -> Path:
        return self.project_root / "data/reference/taxi_zone_lookup.csv"

    @property
    def silver_path(self) -> Path:
        return self.project_root / "data/silver" / f"yellow_taxi_{self.month_name}"

    @property
    def rejected_path(self) -> Path:
        return self.project_root / "data/rejected" / f"yellow_taxi_{self.month_name}"

    @property
    def enriched_path(self) -> Path:
        return self.project_root / "data/silver" / f"yellow_taxi_enriched_{self.month_name}"

    @property
    def borough_gold_path(self) -> Path:
        return self.project_root / "data/gold" / f"borough_trip_summary_{self.month_name}"

    @property
    def daily_gold_path(self) -> Path:
        return self.project_root / "data/gold" / f"daily_trip_summary_{self.month_name}"


PROJECT_ROOT = Path(__file__).resolve().parents[1]
PIPELINE_CONFIG = PipelineConfig(project_root=PROJECT_ROOT)
