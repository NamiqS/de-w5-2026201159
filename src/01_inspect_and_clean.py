from pyspark.sql import functions as F
from spark_utils import TRIPS_DIR, ZONES_CSV, create_spark


def main() -> None:
    spark = create_spark("w5_2026201159")
    sc = spark.sparkContext
    print(f"Spark versiyası: {spark.version} | App: {sc.appName} | Master: {sc.master}")

    sc.setJobDescription("addim 1 inspect raw data")
    trips_raw = spark.read.parquet(TRIPS_DIR.resolve().as_posix())
    zones_df = spark.read.csv(
        ZONES_CSV.resolve().as_posix(),
        header=True,
        inferSchema=True,
    )

    print("\n=== 1. XAM TRIPS SXEMİ ===")
    trips_raw.printSchema()

    print("=== 2. ZONES SXEMİ ===")
    zones_df.printSchema()

    total_rows = trips_raw.count()
    num_parts = trips_raw.rdd.getNumPartitions()
    zones_count = zones_df.count()
    print(f"Xam trips sətir sayı: {total_rows:,}")
    print(f"İlkin partition sayı (rdd.getNumPartitions()): {num_parts}")
    print(f"Zones sətir sayı: {zones_count:,}")

    print("\n=== 3. İLKİN PARTITION PAYLANMASI (spark_partition_id) ===")
    (
        trips_raw
        .withColumn("part_id", F.spark_partition_id())
        .groupBy("part_id")
        .count()
        .orderBy("part_id")
        .show(50, truncate=False)
    )

    print("=== 4. DATA KEYFİYYƏTİ YOXLANIŞI ===")
    sc.setJobDescription("addim 2 data quality audit")
    qa = trips_raw.agg(
        F.sum(F.when(F.col("fare").isNull(), 1).otherwise(0)).alias("fare_null"),
        F.sum(F.when(F.col("fare") < 0, 1).otherwise(0)).alias("fare_negative"),
        F.sum(F.when(F.col("fare") == 0, 1).otherwise(0)).alias("fare_zero"),
        F.sum(F.when(F.col("distance_km").isNull(), 1).otherwise(0)).alias("dist_null"),
        F.sum(F.when(F.col("distance_km") <= 0, 1).otherwise(0)).alias("dist_nonpos"),
        F.sum(F.when(F.col("pickup_ts").isNull(), 1).otherwise(0)).alias("ts_null"),
        F.sum(F.when(F.col("pickup_zone").isNull(), 1).otherwise(0)).alias("zone_null"),
        F.sum(
            F.when((F.col("pickup_zone") < 1) | (F.col("pickup_zone") > zones_count), 1).otherwise(0)
        ).alias("zone_out_of_range"),
        F.sum(F.when(F.col("payment").isNull(), 1).otherwise(0)).alias("payment_null"),
        F.countDistinct("trip_id").alias("distinct_trip_ids"),
    ).collect()[0]

    print(f"fare IS NULL          : {qa['fare_null']:,}")
    print(f"fare < 0              : {qa['fare_negative']:,}")
    print(f"fare == 0             : {qa['fare_zero']:,}")
    print(f"distance_km IS NULL   : {qa['dist_null']:,}")
    print(f"distance_km <= 0      : {qa['dist_nonpos']:,}")
    print(f"pickup_ts IS NULL     : {qa['ts_null']:,}")
    print(f"pickup_zone IS NULL   : {qa['zone_null']:,}")
    print(f"pickup_zone kənar     : {qa['zone_out_of_range']:,}")
    print(f"payment IS NULL       : {qa['payment_null']:,}")
    print(f"Dublikat trip_id sayı : {total_rows - qa['distinct_trip_ids']:,}")

    print("\n=== 5. XAM PAYMENT YAZILIŞLARI ===")
    (
        trips_raw
        .groupBy(F.concat(F.lit("["), F.col("payment"), F.lit("]")).alias("raw_payment"))
        .count()
        .orderBy(F.desc("count"))
        .show(20, truncate=False)
    )

    print("=== 6. TƏMİZLƏMƏ (UDF-SİZ: filter + lower(trim(payment))) ===")
    sc.setJobDescription("addim 2 clean without UDF")
    trips_clean = (
        trips_raw
        .filter(
            F.col("fare").isNotNull() & (F.col("fare") > 0)
            & F.col("distance_km").isNotNull() & (F.col("distance_km") > 0)
            & F.col("pickup_ts").isNotNull()
            & F.col("pickup_zone").isNotNull()
            & F.col("payment").isNotNull()
        )
        .withColumn("payment_clean", F.lower(F.trim(F.col("payment"))))
        .withColumn("trip_date", F.to_date(F.col("pickup_ts")))
        .drop("payment")
        .withColumnRenamed("payment_clean", "payment")
    )

    clean_rows = trips_clean.count()
    print(f"Təmizlənmiş sətir sayı: {clean_rows:,} | Silinən sətir sayı: {total_rows - clean_rows:,}")
    print("\nTəmizlənmiş payment paylanması:")
    trips_clean.groupBy("payment").count().orderBy(F.desc("count")).show(20, truncate=False)

    print("Tarix aralığı:")
    trips_clean.agg(F.min("trip_date").alias("min_date"), F.max("trip_date").alias("max_date")).show()

    spark.stop()


if __name__ == "__main__":
    main()