import shutil
import time
import duckdb
from pyspark.sql import functions as F
from spark_utils import OUTPUT_DIR, TRIPS_DIR, ZONES_CSV, create_spark, load_clean_trips, load_zones


def run_shuffle_benchmark(spark, shuffle_parts: int, aqe_enabled: bool) -> dict:
    spark.catalog.clearCache()
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_parts))
    spark.conf.set("spark.sql.adaptive.enabled", "true" if aqe_enabled else "false")

    trips = load_clean_trips(spark)
    zones = load_zones(spark)

    desc = f"addim 5 shuffle={shuffle_parts} aqe={aqe_enabled}"
    spark.sparkContext.setJobDescription(desc)

    t0 = time.perf_counter()
    agg_df = (
        trips.join(F.broadcast(zones), trips["pickup_zone"] == zones["zone_id"], "inner")
        .groupBy("district", "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 4).alias("avg_distance_km"),
        )
    )
    out_parts = agg_df.rdd.getNumPartitions()
    row_count = len(agg_df.collect())
    elapsed = time.perf_counter() - t0
    return {
        "shuffle_partitions": shuffle_parts,
        "aqe": aqe_enabled,
        "out_partitions": out_parts,
        "rows": row_count,
        "seconds": elapsed,
    }


def run_cache_benchmark(spark, use_cache: bool) -> dict:
    spark.catalog.clearCache()
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    trips = load_clean_trips(spark)
    if use_cache:
        trips = trips.cache()

    sc = spark.sparkContext
    mode = "cache=ON" if use_cache else "cache=OFF"

    sc.setJobDescription(f"addim 5 {mode} agg1 by district")
    t0 = time.perf_counter()
    r1 = (
        trips.groupBy("pickup_zone", "trip_date")
        .agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev"))
        .collect()
    )
    t1 = time.perf_counter()

    sc.setJobDescription(f"addim 5 {mode} agg2 by payment")
    r2 = (
        trips.groupBy("payment", "trip_date")
        .agg(F.count("*").alias("cnt"), F.avg("distance_km").alias("avg_dist"))
        .collect()
    )
    t2 = time.perf_counter()

    if use_cache:
        trips.unpersist()

    return {
        "mode": mode,
        "agg1_s": t1 - t0,
        "agg2_s": t2 - t1,
        "total_s": t2 - t0,
        "rows_1": len(r1),
        "rows_2": len(r2),
    }


def run_duckdb_benchmark() -> dict:
    trips_glob = f"{TRIPS_DIR.resolve().as_posix()}/month=*.parquet"
    zones_path = ZONES_CSV.resolve().as_posix()

    con = duckdb.connect()
    t0 = time.perf_counter()
    df_district = con.execute(
        f"""
        WITH trips_clean AS (
            SELECT
                pickup_zone,
                distance_km,
                fare,
                CAST(pickup_ts AS DATE) AS trip_date
            FROM read_parquet('{trips_glob}', hive_partitioning=false)
            WHERE fare IS NOT NULL AND fare > 0
              AND distance_km IS NOT NULL AND distance_km > 0
              AND pickup_ts IS NOT NULL
              AND pickup_zone IS NOT NULL
              AND payment IS NOT NULL
        ),
        zones AS (
            SELECT CAST(zone_id AS BIGINT) AS zone_id, district
            FROM read_csv_auto('{zones_path}')
        )
        SELECT
            z.district,
            t.trip_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.fare), 2) AS total_revenue,
            ROUND(AVG(t.distance_km), 4) AS avg_distance_km
        FROM trips_clean t
        INNER JOIN zones z ON t.pickup_zone = z.zone_id
        GROUP BY z.district, t.trip_date
        ORDER BY z.district, t.trip_date
        """
    ).fetchall()
    t1 = time.perf_counter()

    df_zone = con.execute(
        f"""
        SELECT
            pickup_zone,
            COUNT(*) AS trip_count,
            ROUND(SUM(fare), 2) AS total_revenue,
            ROUND(AVG(distance_km), 6) AS avg_distance_km
        FROM read_parquet('{trips_glob}', hive_partitioning=false)
        WHERE fare IS NOT NULL AND fare > 0
          AND distance_km IS NOT NULL AND distance_km > 0
          AND pickup_ts IS NOT NULL
          AND pickup_zone IS NOT NULL
          AND payment IS NOT NULL
        GROUP BY pickup_zone
        ORDER BY trip_count DESC
        """
    ).fetchall()
    t2 = time.perf_counter()
    con.close()

    return {
        "district_join_s": t1 - t0,
        "district_rows": len(df_district),
        "zone_skew_s": t2 - t1,
        "zone_rows": len(df_zone),
    }


def main() -> None:
    spark = create_spark("w5_2026201159", shuffle_partitions=8)
    sc = spark.sparkContext

    # 1. shuffle.partitions: 200 vs 8
    print("=== 1. SHUFFLE PARTITIONS MÜQAYİSƏSİ (cold, cache yoxdur) ===")
    shuffle_results = [
        run_shuffle_benchmark(spark, 200, False),
        run_shuffle_benchmark(spark, 8, False),
        run_shuffle_benchmark(spark, 200, True),
    ]
    for r in shuffle_results:
        print(
            f"  shuffle={r['shuffle_partitions']:>3} | AQE={str(r['aqe']):<5} | "
            f"rdd_parts={r['out_partitions']:>3} | rows={r['rows']} | müddət={r['seconds']:.3f} s"
        )

    # 2. cache() vs cache()-siz iki aqreqasiya
    print("\n=== 2. CACHE() MÜQAYİSƏSİ (eyni DataFrame, 2 aqreqasiya) ===")
    no_cache = run_cache_benchmark(spark, False)
    with_cache = run_cache_benchmark(spark, True)
    for r in (no_cache, with_cache):
        print(
            f"  {r['mode']:<9} | agg1={r['agg1_s']:.3f} s | agg2={r['agg2_s']:.3f} s | "
            f"cəmi={r['total_s']:.3f} s | rows=({r['rows_1']:,}, {r['rows_2']:,})"
        )
    if with_cache["agg2_s"] > 0:
        print(f"  2-ci aqreqasiyada sürətlənmə (cache OFF / ON): {no_cache['agg2_s'] / with_cache['agg2_s']:.2f}x")
    if with_cache["total_s"] > 0:
        print(f"  Ümumi (agg1+agg2) nisbət (cache OFF / ON)    : {no_cache['total_s'] / with_cache['total_s']:.2f}x")

    # 3. Data Lake: trip_date üzrə partitionlanmış Parquet
    print("\n=== 3. DATA LAKE (trip_date üzrə partitionlanmış Parquet) ===")
    lake_dir = OUTPUT_DIR / "trips_lake"
    if lake_dir.exists():
        shutil.rmtree(lake_dir)
    lake_dir.mkdir(parents=True, exist_ok=True)

    spark.catalog.clearCache()
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    enriched = (
        load_clean_trips(spark)
        .join(F.broadcast(load_zones(spark)), F.col("pickup_zone") == F.col("zone_id"), "inner")
        .select("trip_id", "pickup_ts", "pickup_zone", "district", "distance_km", "fare", "payment", "trip_date")
    )

    sc.setJobDescription("addim 6 write partitioned data lake")
    t0 = time.perf_counter()
    enriched.write.mode("overwrite").partitionBy("trip_date").parquet(lake_dir.resolve().as_posix())
    write_s = time.perf_counter() - t0

    part_dirs = sorted(p for p in lake_dir.iterdir() if p.is_dir() and p.name.startswith("trip_date="))
    parquet_files = list(lake_dir.rglob("*.parquet"))
    files_per_dir = [len(list(d.glob("*.parquet"))) for d in part_dirs]
    total_mb = sum(f.stat().st_size for f in parquet_files) / (1024 * 1024)

    print(f"  Yazılma müddəti    : {write_s:.3f} s")
    print(f"  Qovluq sayı        : {len(part_dirs)} ({part_dirs[0].name} .. {part_dirs[-1].name})")
    print(f"  Parquet fayl sayı  : {len(parquet_files)} (hər qovluqda min={min(files_per_dir)}, max={max(files_per_dir)})")
    print(f"  Ümumi ölçü         : {total_mb:.2f} MB")

    # 4. Partition pruning yoxlanışı
    print("\n=== 4. PARTITION PRUNING YOXLANIŞI (trip_date = '2026-02-14') ===")
    lake_df = spark.read.parquet(lake_dir.resolve().as_posix())

    sc.setJobDescription("addim 6 partition pruning 1 day")
    one_day = lake_df.filter(F.col("trip_date") == F.lit("2026-02-14"))
    one_day.explain("formatted")

    t0 = time.perf_counter()
    one_day_stats = one_day.agg(F.count("*").alias("cnt"), F.round(F.sum("fare"), 2).alias("rev")).collect()[0]
    one_day_s = time.perf_counter() - t0

    sc.setJobDescription("addim 6 full lake scan")
    t0 = time.perf_counter()
    full_stats = lake_df.agg(F.count("*").alias("cnt"), F.round(F.sum("fare"), 2).alias("rev")).collect()[0]
    full_s = time.perf_counter() - t0

    print(f"  1 gün (2026-02-14) : {one_day_stats['cnt']:,} gediş | gəlir={one_day_stats['rev']:,.2f} | müddət={one_day_s:.3f} s")
    print(f"  Bütün lake (84 gün): {full_stats['cnt']:,} gediş | gəlir={full_stats['rev']:,.2f} | müddət={full_s:.3f} s")

    # 5. Spark (soyuq) vs DuckDB (soyuq) ədalətli müqayisə
    print("\n=== 5. SPARK vs DUCKDB ƏDALƏTLİ MÜQAYİSƏ (soyuq oxunuş) ===")
    sc.setJobDescription("addim 6 spark cold district join")
    spark.catalog.clearCache()
    t0 = time.perf_counter()
    sp_dist_rows = (
        load_clean_trips(spark)
        .join(F.broadcast(load_zones(spark)), F.col("pickup_zone") == F.col("zone_id"), "inner")
        .groupBy("district", "trip_date")
        .agg(F.count("*"), F.round(F.sum("fare"), 2), F.round(F.avg("distance_km"), 4))
        .collect()
    )
    sp_dist_s = time.perf_counter() - t0

    sc.setJobDescription("addim 6 spark cold zone skew")
    t0 = time.perf_counter()
    sp_zone_rows = (
        load_clean_trips(spark)
        .groupBy("pickup_zone")
        .agg(F.count("*"), F.round(F.sum("fare"), 2), F.round(F.avg("distance_km"), 6))
        .collect()
    )
    sp_zone_s = time.perf_counter() - t0

    spark.stop()

    ddb = run_duckdb_benchmark()
    print(f"  Spark  (rayon×gün broadcast join) : {sp_dist_s:.3f} s ({len(sp_dist_rows)} sətir)")
    print(f"  DuckDB (rayon×gün join)           : {ddb['district_join_s']:.3f} s ({ddb['district_rows']} sətir)")
    print(f"  Spark  (zona skew groupBy)        : {sp_zone_s:.3f} s ({len(sp_zone_rows)} zona)")
    print(f"  DuckDB (zona skew groupBy)        : {ddb['zone_skew_s']:.3f} s ({ddb['zone_rows']} zona)")


if __name__ == "__main__":
    main()