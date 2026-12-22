import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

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