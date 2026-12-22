import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
TRIPS_DIR = DATA_DIR / "trips_2026201159"
ZONES_CSV = DATA_DIR / "zones_2026201159.csv"
OUTPUT_DIR = PROJECT_ROOT / "output"


def create_spark(app_name: str = "w5_2026201159", shuffle_partitions: int | None = None) -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.port", "4040")
    )
    if shuffle_partitions is not None:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def load_clean_trips(spark: SparkSession) -> DataFrame:
    return (
        spark.read.parquet(TRIPS_DIR.resolve().as_posix())
        .filter(
            F.col("fare").isNotNull() & (F.col("fare") > 0)
            & F.col("distance_km").isNotNull() & (F.col("distance_km") > 0)
            & F.col("pickup_ts").isNotNull()
            & F.col("pickup_zone").isNotNull()
            & F.col("payment").isNotNull()
        )
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
        .withColumn("trip_date", F.to_date(F.col("pickup_ts")))
    )


def load_zones(spark: SparkSession) -> DataFrame:
    return (
        spark.read.csv(ZONES_CSV.resolve().as_posix(), header=True, inferSchema=True)
        .withColumn("zone_id", F.col("zone_id").cast("long"))
    )