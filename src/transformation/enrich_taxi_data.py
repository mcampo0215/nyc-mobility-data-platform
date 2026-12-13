from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.config import PIPELINE_CONFIG

SILVER_PATH = PIPELINE_CONFIG.silver_path
ZONE_PATH = PIPELINE_CONFIG.zone_lookup_path


def enrich_taxi_zones(taxi_df, zones_df):
    """Left-join pickup and dropoff zones without carrying lookup key duplicates."""
    duplicate_ids = (
        zones_df.groupBy('LocationID')
        .count()
        .filter((F.col('LocationID').isNotNull()) & (F.col('count') > 1))
        .count()
    )
    if duplicate_ids:
        raise ValueError('taxi zone lookup contains duplicate LocationID values')

    pickup_zones = zones_df.select(
        F.col('LocationID').alias('pickup_location_id'),
        F.col('Borough').alias('pickup_borough'),
        F.col('Zone').alias('pickup_zone'),
    )
    enriched = taxi_df.join(
        pickup_zones,
        taxi_df.PULocationID == pickup_zones.pickup_location_id,
        'left',
    )

    dropoff_zones = zones_df.select(
        F.col('LocationID').alias('dropoff_location_id'),
        F.col('Borough').alias('dropoff_borough'),
        F.col('Zone').alias('dropoff_zone'),
    )
    enriched = enriched.join(
        dropoff_zones,
        enriched.DOLocationID == dropoff_zones.dropoff_location_id,
        'left',
    )
    return enriched.drop('pickup_location_id', 'dropoff_location_id')

def main() -> None:
    spark = (
        SparkSession.builder
        .appName('NYC Taxi Zone Enrichment')
        .master('local[*]')
        .getOrCreate()
    )

    taxi_df = spark.read.parquet(str(SILVER_PATH))

    zones_df = spark.read.csv(
        str(ZONE_PATH),
        header = True,
        inferSchema = True
    )

    print('TAXI ZONE LOOKUP:')
    zones_df.show(10, truncate=False)

    print('TAXI ZONE SCHEMA:')
    zones_df.printSchema()

    enriched_df = enrich_taxi_zones(taxi_df, zones_df)

    print('ENRICHED PICKUP RECORDS:')
    enriched_df.select(
        'PULocationID',
        'pickup_borough',
        'pickup_zone',
        'trip_distance'
    ).show(10, truncate=False)

    print('ENRICHED PICKUP AND DROPOFF RECORDS:')
    enriched_df.select(
        'PULocationID',
        'pickup_borough',
        'pickup_zone',
        'DOLocationID',
        'dropoff_borough',
        'dropoff_zone'
    ).show(10, truncate=False)

    print('ORIGINAL SILVER RECORD COUNT:')
    print(taxi_df.count())

    print('ENRICHED RECORD COUNT:')
    print(enriched_df.count())

    print('UNMATCHED PICKUP LOCATIONS:')
    print(
        enriched_df.filter(
            F.col('pickup_zone').isNull()
        ).count()
    )

    print('UNMATCHED DROPOFF LOCATIONS:')
    print(
        enriched_df.filter(
            F.col('dropoff_zone').isNull()
        ).count()
    )


    print('FINAL ENRICHED SCHEMA:')
    enriched_df.printSchema()

    ENRICHED_PATH = PIPELINE_CONFIG.enriched_path

    enriched_df.write.mode('overwrite').parquet(str(ENRICHED_PATH))

    print('ENRICHED DATASET SAVED SUCCESSFULLY!')

    saved_df = spark.read.parquet(str(ENRICHED_PATH))

    print('SAVED ENRICHED RECORD COUNT:')
    print(saved_df.count())

    print('SAVED ENRICHED SCHEMA:')
    print(saved_df.printSchema())
    spark.stop()


if __name__ == '__main__':
    main()
