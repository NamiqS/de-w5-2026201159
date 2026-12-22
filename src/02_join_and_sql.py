import time
from pyspark.sql import functions as F
from spark_utils import create_spark, load_clean_trips, load_zones


def avg_runtime_s(fn, runs: int = 3) -> tuple[float, list[dict]]:
    times = []
    last_rows = []
    for _ in range(runs):
        t0 = time.perf_counter()
        last_rows = [r.asDict() for r in fn().collect()]
        times.append(time.perf_counter() - t0)
    return sum(times) / len(times), last_rows


def compare_results(name_a: str, rows_a: list[dict], name_b: str, rows_b: list[dict]) -> None:
    map_a = {(r["district"], r["trip_date"]): r for r in rows_a}
    map_b = {(r["district"], r["trip_date"]): r for r in rows_b}
    keys_match = set(map_a.keys()) == set(map_b.keys())
    max_cnt_diff = max(abs(map_a[k]["trip_count"] - map_b[k]["trip_count"]) for k in map_a)
    max_rev_diff = max(abs(float(map_a[k]["total_revenue"]) - float(map_b[k]["total_revenue"])) for k in map_a)
    max_dist_diff = max(abs(float(map_a[k]["avg_distance_km"]) - float(map_b[k]["avg_distance_km"])) for k in map_a)
    print(
        f"Eynilik ({name_a} vs {name_b}): açarlar={keys_match} | sətir={len(rows_a)}/{len(rows_b)} | "
        f"maks_cnt_fərq={max_cnt_diff} | maks_gəlir_fərq={max_rev_diff:.6f} | maks_məsafə_fərq={max_dist_diff:.6f}"
    )


def main() -> None:
    spark = create_spark("w5_2026201159", shuffle_partitions=16)
    sc = spark.sparkContext

    trips = load_clean_trips(spark).cache()
    zones = load_zones(spark).cache()

    sc.setJobDescription("addim 3 warmup cache")
    t_cnt = trips.count()
    z_cnt = zones.count()
    print(f"Cache hazır: trips_clean={t_cnt:,} | zones={z_cnt:,}")

    def build_broadcast_df():
        return (
            trips.join(F.broadcast(zones), trips["pickup_zone"] == zones["zone_id"], "inner")
            .groupBy("district", "trip_date")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.sum("fare"), 2).alias("total_revenue"),
                F.round(F.avg("distance_km"), 4).alias("avg_distance_km"),
            )
            .orderBy("district", "trip_date")
        )

    def build_no_broadcast_df():
        return (
            trips.join(zones, trips["pickup_zone"] == zones["zone_id"], "inner")
            .groupBy("district", "trip_date")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.sum("fare"), 2).alias("total_revenue"),
                F.round(F.avg("distance_km"), 4).alias("avg_distance_km"),
            )
            .orderBy("district", "trip_date")
        )

    trips.createOrReplaceTempView("trips_clean")
    zones.createOrReplaceTempView("zones")

    sql_query = """
        SELECT /*+ BROADCAST(z) */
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

    # 1. Broadcast Join (DataFrame API)
    print("\n=== 1. BROADCAST JOIN FİZİKİ PLANI (explain formatted) ===")
    bc_df = build_broadcast_df()
    bc_df.explain("formatted")
    sc.setJobDescription("addim 3a broadcast join DF")
    bc_avg, bc_rows = avg_runtime_s(build_broadcast_df, runs=3)

    # 2. Spark SQL ekvivalenti
    print("=== 2. SPARK SQL NÜMUNƏ NƏTİCƏ (ilk 12 sətir) ===")
    sql_df = spark.sql(sql_query)
    sql_df.show(12, truncate=False)
    sc.setJobDescription("addim 3b broadcast join SQL")
    sql_avg, sql_rows = avg_runtime_s(lambda: spark.sql(sql_query), runs=3)

    # 3. Broadcast-sız Join (həm statik, həm AQE broadcast limitini söndürürük)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")

    print("=== 3. BROADCAST-SIZ JOIN FİZİKİ PLANI (explain formatted) ===")
    nobc_df = build_no_broadcast_df()
    nobc_df.explain("formatted")
    sc.setJobDescription("addim 3c non-broadcast join DF")
    nobc_avg, nobc_rows = avg_runtime_s(build_no_broadcast_df, runs=3)

    # 4. Yekun müqayisə
    print("=== 4. MÜDDƏT VƏ EYNİLİK MÜQAYİSƏSİ (3 ölçmənin ortası, cache isti) ===")
    print(f"Broadcast Join (DF API)  : {bc_avg:.3f} s")
    print(f"Broadcast Join (SQL)     : {sql_avg:.3f} s")
    print(f"Non-Broadcast Join (DF)  : {nobc_avg:.3f} s")
    if bc_avg > 0:
        print(f"Sürətlənmə (Non-BC / BC) : {nobc_avg / bc_avg:.2f}x")
    compare_results("DF_Broadcast", bc_rows, "SparkSQL", sql_rows)
    compare_results("DF_Broadcast", bc_rows, "DF_NonBroadcast", nobc_rows)

    spark.stop()


if __name__ == "__main__":
    main()