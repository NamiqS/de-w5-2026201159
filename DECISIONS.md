# Qərar Jurnalı (DECISIONS.md)

**Tələbə ID:** `2026201159` | **SparkSession:** `w5_2026201159` | **Zonalar:** `159` | **Təmiz gedişlər:** `5,296,133`

## Qərar 1: Shuffle partition sayı (`spark.sql.shuffle.partitions = 8` / `16` və AQE)
* **Seçilən variant:** Ölçmə və aqreqasiya skriptlərində default `200` əvəzinə **`8`–`16`** shuffle partition istifadəsi (sistemdə `16` məntiqi prosessor var); AQE (`spark.sql.adaptive.enabled=true`) isə istehsal/gündəlik icralarda aktiv saxlanılır.
* **Rədd edilən alternativ:** Default `spark.sql.shuffle.partitions = 200` (AQE söndürülmüş).
* **Əsaslandırma (öz ölçmələrimlə):** `5,296,133` sətir (~`75.51 MiB` xam Parquet) üçün AQE söndürüldükdə `200` partition lazımsız task/scheduler yükü yaradaraq **`2.970 s`** çəkdi. Eyni sorğu `8` partition ilə **`0.733 s`** (**4.05x** daha sürətli) bitdi. AQE aktiv olduqda isə Spark 200 kiçik shuffle partition-u avtomatik **`1`** partition-a birləşdirərək **`0.672 s`** nəticə verdi.

## Qərar 2: Join strategiyası (`BroadcastHashJoin`)
* **Seçilən variant:** `trips_clean` (`5,296,133` sətir) və kiçik `zones` (`159` sətir, `2,017` bayt CSV) cədvəllərini birləşdirərkən `F.broadcast(zones)` (SQL-də `/*+ BROADCAST(z) */`) ilə **`BroadcastHashJoin`**.
* **Rədd edilən alternativ:** `autoBroadcastJoinThreshold = -1` ilə məcburi **`SortMergeJoin`** (hər iki tərəfin `hashpartitioning(zone, 16)` shuffle və `Sort` əməliyyatları).
* **Əsaslandırma (öz ölçmələrimlə):** `explain("formatted")` planında `SortMergeJoin` iki əlavə `Exchange` və iki `Sort` addımı yaradır. İsti cache üzərində 3 icranın ortası göstərdi ki, `BroadcastHashJoin` (**`0.621 s`** DF API, **`0.356 s`** Spark SQL) `SortMergeJoin`-dən (**`1.594 s`**) **2.57x** (SQL ilə **4.48x**) sürətlidir; `1,008` nəticə sətri üzrə fərq `0`-dır.

## Qərar 3: Data Lake partition açarı (`trip_date`)
* **Seçilən variant:** Təmizlənmiş və rayonla zənginləşdirilmiş gedişləri `partitionBy("trip_date")` ilə gün üzrə Parquet kimi yazmaq (`output/trips_lake/`).
* **Rədd edilən alternativ:** `pickup_zone` üzrə partitionlama (yüksək skew: `pickup_zone=152` təkbaşına `54.28%` yer tutur) və ya yalnız `month` üzrə 3 böyük qovluq (tək günlük sorğular bütün ayı oxumalı olur).
* **Əsaslandırma (öz ölçmələrimlə):** `trip_date` ilə **84** balanslı gün qovluğu (`trip_date=2026-01-01` .. `2026-03-28`, cəmi **168** fayl, `79.14 MB`) yarandı. `trip_date = '2026-02-14'` filtri `explain("formatted")` planında **`PartitionFilters`** işlədərək yalnız 1 qovluğu oxudu (**`0.153 s`**, `58,911` gediş), bütün lake-in oxunuşu isə **`0.826 s`** (**5.40x** yavaş) çəkdi.