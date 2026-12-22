import sys
import time
from pyspark.sql import functions as F
from spark_utils import create_spark, load_clean_trips

N_SALTS = 16


def print_part_stats(label: str, df) -> None:
    part_rows = (
        df.withColumn("part_id", F.spark_partition_id())
        .groupBy("part_id")
        .count()
        .orderBy(F.desc("count"))
        .collect()
    )
    counts = [r["count"] for r in part_rows]
    counts_sorted = sorted(counts)
    mid = len(counts_sorted) // 2
    median = counts_sorted[mid] if len(counts_sorted) % 2 else (counts_sorted[mid - 1] + counts_sorted[mid]) / 2
    ratio = counts[0] / median if median else 0.0
    print(f"\n[{label}] Aktiv partition sayı: {len(counts)} | max={counts[0]:,} | median={median:,.0f} | min={counts[-1]:,} | max/median={ratio:.2f}x")
    for r in part_rows[:6]:
        print(f"  part_id={r['part_id']:>2}: {r['count']:,} sətir")


def compare_zone_results(label: str, base_rows: list[dict], cand_rows: list[dict]) -> None:
    mb = {r["pickup_zone"]: r for r in base_rows}
    mc = {r["pickup_zone"]: r for r in cand_rows}
    keys_ok = set(mb.keys()) == set(mc.keys())
    max_cnt = max(abs(mb[k]["trip_count"] - mc[k]["trip_count"]) for k in mb)
    max_rev = max(abs(float(mb[k]["total_revenue"]) - float(mc[k]["total_revenue"])) for k in mb)
    max_dist = max(abs(float(mb[k]["avg_distance_km"]) - float(mc[k]["avg_distance_km"])) for k in mb)
    print(
        f"  Eynilik ({label}): açarlar={keys_ok} | sətir={len(mc)} | "
        f"maks_cnt={max_cnt} | maks_gəlir={max_rev:.6f} | maks_məsafə={max_dist:.6f}"
    )


def main() -> None:
    spark = create_spark("w5_2026201159", shuffle_partitions=16)
    sc = spark.sparkContext

    trips = load_clean_trips(spark).cache()
    sc.setJobDescription("addim 4 warmup cache")
    total_clean = trips.count()
    print(f"Spark UI: http://localhost:4040 | App: {sc.appName} | total_clean={total_clean:,}")

    # 1. Qaynar zonanı (skew) və faizini tapırıq
    sc.setJobDescription("addim 4a skew find hot zone")
    top_zones = (
        trips.groupBy("pickup_zone")
        .count()
        .orderBy(F.desc("count"))
        .limit(10)
        .collect()
    )
    print("\n=== 1. TOP-10 ZONA PAYLANMASI (SKEW AŞKARLAMASI) ===")
    for i, r in enumerate(top_zones, start=1):
        pct = r["count"] * 100.0 / total_clean
        print(f"  #{i:<2} pickup_zone={r['pickup_zone']:>3} | count={r['count']:>10,} | pay={pct:5.2f}%")

    hot = top_zones[0]
    hot_pct = hot["count"] * 100.0 / total_clean
    print(f"\n>>> Əsas skew zonası: pickup_zone={hot['pickup_zone']} ({hot['count']:,} sətir, {hot_pct:.2f}%)")

    # 2. AQE söndürülmüş vəziyyətdə partition paylanmaları
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    print(f"\nspark.sql.adaptive.enabled = {spark.conf.get('spark.sql.adaptive.enabled')}")

    sc.setJobDescription("addim 4b part dist skewed repartition")
    print_part_stats("repartition(16, pickup_zone)", trips.repartition(16, "pickup_zone"))

    salted_base = trips.withColumn("salt", F.pmod(F.col("trip_id"), F.lit(N_SALTS)))
    sc.setJobDescription("addim 4c part dist salted repartition")
    print_part_stats(f"repartition(16, pickup_zone, salt={N_SALTS})", salted_base.repartition(16, "pickup_zone", "salt"))

    # 3. Müqayisəli aqreqasiyalar (Spark UI-da hər job ayrıca adla görünəcək)
    def run_timed(desc: str, fn):
        sc.setJobDescription(desc)
        t0 = time.perf_counter()
        rows = [r.asDict() for r in fn().collect()]
        dt_s = time.perf_counter() - t0
        print(f"  {desc:<52}: {dt_s:.3f} s ({len(rows)} zona)")
        return dt_s, rows

    print("\n=== 2. AQREQASİYA MÜDDƏTLƏRİ ===")
    # (a) Birbaşa groupBy (AQE off)
    t_naive_off, rows_naive_off = run_timed(
        "addim 4d naive groupBy (AQE off)",
        lambda: trips.groupBy("pickup_zone").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 6).alias("avg_distance_km"),
        ),
    )

    # (b) Məcburi skew shuffle: repartition(16, pickup_zone) + groupBy (AQE off)
    t_skew_repart, rows_skew_repart = run_timed(
        "addim 4e skew repartition(zone) + groupBy (AQE off)",
        lambda: trips.repartition(16, "pickup_zone").groupBy("pickup_zone").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 6).alias("avg_distance_km"),
        ),
    )

    # (c) Salting + repartition(16, pickup_zone, salt) + 2 mərhələli groupBy (AQE off)
    t_salt_repart, rows_salt_repart = run_timed(
        "addim 4f salting repartition + 2-stage (AQE off)",
        lambda: (
            salted_base.repartition(16, "pickup_zone", "salt")
            .groupBy("pickup_zone", "salt")
            .agg(
                F.count("*").alias("p_cnt"),
                F.sum("fare").alias("p_rev"),
                F.sum("distance_km").alias("p_dist"),
            )
            .groupBy("pickup_zone")
            .agg(
                F.sum("p_cnt").alias("trip_count"),
                F.round(F.sum("p_rev"), 2).alias("total_revenue"),
                F.round(F.sum("p_dist") / F.sum("p_cnt"), 6).alias("avg_distance_km"),
            )
        ),
    )

    # (d) Birbaşa 2 mərhələli salting groupBy (AQE off)
    t_salt_direct, rows_salt_direct = run_timed(
        "addim 4g salting direct 2-stage (AQE off)",
        lambda: (
            salted_base.groupBy("pickup_zone", "salt")
            .agg(
                F.count("*").alias("p_cnt"),
                F.sum("fare").alias("p_rev"),
                F.sum("distance_km").alias("p_dist"),
            )
            .groupBy("pickup_zone")
            .agg(
                F.sum("p_cnt").alias("trip_count"),
                F.round(F.sum("p_rev"), 2).alias("total_revenue"),
                F.round(F.sum("p_dist") / F.sum("p_cnt"), 6).alias("avg_distance_km"),
            )
        ),
    )

    # (e) Birbaşa groupBy (AQE on)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    t_naive_on, rows_naive_on = run_timed(
        "addim 4h naive groupBy (AQE on)",
        lambda: trips.groupBy("pickup_zone").agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 6).alias("avg_distance_km"),
        ),
    )

    print("\n=== 3. NƏTİCƏ EYNİLİYİNİN YOXLANIŞI ===")
    compare_zone_results("skew_repart vs naive_off", rows_naive_off, rows_skew_repart)
    compare_zone_results("salting_repart vs naive_off", rows_naive_off, rows_salt_repart)
    compare_zone_results("salting_direct vs naive_off", rows_naive_off, rows_salt_direct)
    compare_zone_results("naive_on vs naive_off", rows_naive_off, rows_naive_on)

    if t_salt_repart > 0:
        print(f"\nRepartition skew / salting nisbəti: {t_skew_repart / t_salt_repart:.2f}x")

    if "--no-wait" not in sys.argv:
        print("\nSpark UI aktivdir: http://localhost:4040")
        print("Ekran görüntüləri üçün yoxlayın:")
        print("  1) Üst paneldə App Name: w5_2026201159")
        print("  2) Jobs tabında 'addim 4e skew repartition' stage-ni açın -> task müddəti/shuffle read skew")
        print("  3) 'addim 4f salting repartition' stage-ni açın -> daha bərabər paylanma")
        input("Ekran görüntülərini çəkib Enter basın...")

    spark.stop()


if __name__ == "__main__":
    main()