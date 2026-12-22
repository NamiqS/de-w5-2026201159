# Həftə 5 Hesabatı — PySpark, Skew və Data Lake

**Tələbə ID:** `2026201159` | **SparkSession:** `w5_2026201159` | **Master:** `local[*]` | **Tarix aralığı:** `2026-01-01` – `2026-03-28`

---

## 0. Avadanlıq və İcra Mühiti

Windows mühitində `winutils.exe` / `HADOOP_HOME` asılılığı (`UnsatisfiedLinkError`), venv yolundakı boşluq və `pandas 3.1.2` xəbərdarlığı səbəbindən PySpark icrası **WSL2 Ubuntu** mühitinə (`~/.spark_venv`, `pandas<3`) köçürüldü.

| Parametr | Windows Host (`asuslt\namiq`) | WSL2 Ubuntu (`namig`, icra mühiti) |
| :--- | :--- | :--- |
| **Prosessor** | Intel Core i5-13450HX (10 fiziki nüvə, 16 məntiqi prosessor) | `16` məntiqi prosessor (`nproc`) |
| **RAM / Swap** | `15.61 GB` | `7.6 GiB` RAM (`7.0 GiB` boş) + `2.0 GiB` Swap |
| **Java / Spark** | Java 21 LTS (`21+35-LTS-2513`) | OpenJDK `21.0.13.1` / PySpark `4.3.0` |

---

## 1. Hazırlıq və Xam Data (`src/01_inspect_and_clean.py`)

* **Fayllar:** `trips_2026201159/` (`month=01.parquet`: `28,268,884` bayt, `month=02.parquet`: `24,661,734` bayt, `month=03.parquet`: `26,247,092` bayt; cəmi `75.51 MiB`) və `zones_2026201159.csv` (`2,017` bayt, **`159`** zona).
* **Sətir və partition sayı:** Xam `trips` = **`5,306,832`** sətir; `rdd.getNumPartitions()` = **`15`**. `spark_partition_id()` yoxlanışında 15 split-dən yalnız **6 partition** dolu idi (`part_id` = `1`: `1,048,576`; `3`: `851,497`; `5`: `1,048,576`; `7`: `599,421`; `9`: `1,048,576`; `11`: `710,186` — hər ay faylı 2 Parquet row-group-dan ibarətdir).
* **Sxem:**
  * `trips`: `trip_id (long)`, `pickup_ts (timestamp_ntz)`, `pickup_zone (long)`, `distance_km (double)`, `fare (double)`, `payment (string)`
  * `zones`: `zone_id (integer -> join-də long-a cast)`, `district (string)`

---

## 2. Data Keyfiyyəti və UDF-siz Təmizləmə (`src/01_inspect_and_clean.py`)

Python UDF istifadə edilmədən yalnız Catalyst funksiyaları (`filter`, `lower`, `trim`, `to_date`) tətbiq olundu:

| Problem / Sütun | Tapılan say | Tətbiq olunan qayda |
| :--- | :---: | :--- |
| `fare < 0` | **`10,690`** | Silindi (`fare > 0`) |
| `distance_km <= 0` | **`9`** | Silindi (`distance_km > 0`) |
| `NULL` dəyərlər, `fare == 0`, kənar zona, dublikat `trip_id` | `0` | Yoxlanıldı |
| `[CARD ]` yazılışı (`[card]` = `1,327,521` ilə yanaşı) | **`1,326,660`** | `lower(trim(payment))` ilə `card` şəklinə normallaşdırıldı |

* **Nəticə:** Cəmi **`10,699`** etibarsız sətir silindi, **`5,296,133`** təmiz sətir qaldı.
* **Təmiz `payment` paylanması:** `card` = **`2,648,828`**, `cash` = **`1,323,792`**, `app` = **`1,323,513`**.

---

## 3. Broadcast Join vs Non-Broadcast Join və Spark SQL (`src/02_join_and_sql.py`)

`rayon × gün` aqreqasiyası (`12 rayon × 84 gün = 1,008 sətir`) isti cache üzərində 3 icranın ortalaması ilə ölçüldü:

| Variant | Fiziki planda join tipi | Orta müddət (3 icra) | Eynilik yoxlanışı |
| :--- | :--- | :---: | :---: |
| **Broadcast Join (DF API)** | `BroadcastHashJoin Inner BuildRight` | **`0.621 s`** | baza (`1,008` sətir) |
| **Broadcast Join (Spark SQL)** | `BroadcastHashJoin Inner BuildRight` | **`0.356 s`** | fərq = `0` |
| **Non-Broadcast Join (DF API)** | `SortMergeJoin Inner` (2 `Exchange` + 2 `Sort`) | **`1.594 s`** | fərq = `0` |

* **Sürətlənmə:** DF API-də `BroadcastHashJoin` `SortMergeJoin`-dən **2.57x** (SQL ilə **4.48x**) sürətlidir, çünki böyük `trips` cədvəli join-dən əvvəl yenidən shuffle və sort olunmur.

---

## 4. Skew Analizi və Salting (`src/03_skew_and_salting.py`)

* **Skew zonası:** **`pickup_zone = 152`** — **`2,874,848`** sətir (**`54.28%`** pay). 2-ci ən böyük zona (`pickup_zone = 128`) cəmi `15,730` sətirdir (`0.30%`, yəni ~**183x** fərq).
* **`spark_partition_id()` paylanması (`AQE = false`, `16` partition):**
  * `repartition(16, pickup_zone)`: `max = 3,043,474` (`part_id=8`), `median = 137,997`, `min = 76,396`, **`max/median = 22.05x`**
  * `repartition(16, pickup_zone, salt=16)`: `max = 681,263` (`part_id=8`), `median = 334,690`, `min = 135,213`, **`max/median = 2.04x`**

| Variant (`159` zona, bütün fərqlər = `0`) | AQE | Müddət |
| :--- | :---: | :---: |
| `addim 4d naive groupBy` | `false` | `0.403 s` |
| `addim 4e skew repartition(zone) + groupBy` | `false` | `0.753 s` |
| `addim 4f salting repartition + 2-stage` | `false` | `0.725 s` |
| `addim 4g salting direct 2-stage` | `false` | **`0.287 s`** |
| `addim 4h naive groupBy` | `true` | **`0.171 s`** |

* **Şərh:** Məcburi `repartition` əlavə shuffle xərci yaratdığı üçün `4e` vs `4f` divar saatı fərqi `1.04x` oldu, lakin `max/median` skew nisbəti **22.05x → 2.04x** düşdü. Birbaşa 2 mərhələli salting (`0.287 s`) AQE-siz adi `groupBy`-dan (`0.403 s`) **1.40x** sürətli işlədi; AQE aktiv olduqda isə **0.171 s** alındı.

---

## 5. Performans Parametrləri: `shuffle.partitions` və `cache()` (`src/04_perf_datalake_duckdb.py`)

### A. `spark.sql.shuffle.partitions` (`cold`, cache yoxdur, `1,008` sətir)

| `shuffle.partitions` | AQE | Çıxış `rdd` partition | Müddət |
| :---: | :---: | :---: | :---: |
| `200` | `false` | `200` | `2.970 s` |
| `8` | `false` | `8` | **`0.733 s`** (**4.05x** sürətli) |
| `200` | `true` | `1` (avtomatik birləşmə) | **`0.672 s`** (**4.42x** sürətli) |

### B. `cache()` Müqayisəsi (`shuffle = 8`, `AQE = true`, 2 aqreqasiya: `13,356` və `252` sətir)

| Rejim | `agg1` | `agg2` | Cəmi (`agg1 + agg2`) |
| :--- | :---: | :---: | :---: |
| `cache=OFF` | **`0.684 s`** | `1.491 s` | **`2.176 s`** |
| `cache=ON` | `2.044 s` | **`0.338 s`** | `2.382 s` |

* **Şərh:** `cache()` 2-ci aqreqasiyanı **4.41x** sürətləndirdi (`1.491 s → 0.338 s`), lakin cəmi 2 aqreqasiya olduğu üçün `agg1`-dəki serializasiya/cache yazma xərci (`+1.360 s`) cəmi müddəti `0.91x` (azca yavaş) etdi. Bu data üçün `cache()` **3 və daha çox** təkrar əməliyyatda sərfəli olur (3-cü aqreqasiya üçün təxmini: OFF `~3.666 s` vs ON `~2.720 s`).

---

## 6. Data Lake, Partition Pruning və DuckDB Müqayisəsi

* **Yazılan Data Lake (`output/trips_lake/`):** `partitionBy("trip_date")` ilə **`15.626 s`** ərzində **`84` qovluq** (`trip_date=2026-01-01` .. `trip_date=2026-03-28`), **`168` Parquet faylı** (hər qovluqda `2` fayl — 3 aylıq faylın hərəsindəki 2 row-group-a görə), cəmi **`79.14 MB`**.
* **Partition Pruning (`trip_date = '2026-02-14'`):** Fiziki planda `PartitionFilters: [isnotnull(trip_date#701), (trip_date#701 = 2026-02-14)]` təsdiqləndi.
  * 1 gün (`2026-02-14`): **`58,911`** gediş, gəlir = **`383,254.36`**, müddət = **`0.153 s`**
  * Bütün lake (`84` gün): **`5,296,133`** gediş, gəlir = **`34,413,623.28`**, müddət = **`0.826 s`** (**5.40x** sürətlənmə)

### Bu data üçün Spark lazım idimi? (Soyuq oxunuş: Spark vs DuckDB)

| Sorğu | PySpark (`cold`) | DuckDB (`cold`) | Nisbət (Spark / DuckDB) |
| :--- | :---: | :---: | :---: |
| **`rayon × gün` join (`1,008` sətir)** | `0.864 s` | **`0.232 s`** | **3.72x** |
| **`zona` skew `groupBy` (`159` zona)** | `0.726 s` | **`0.127 s`** | **5.72x** |

**Nəticə:** `5.3 milyon` sətir (`75.51 MiB` xam Parquet) tək maşınlıq (`16` thread, `7.6 GiB` WSL2 RAM) noutbuk üçün böyük data sayılmır — **DuckDB** JVM başlatma və shuffle overhead-i olmadan **3.7x–5.7x** daha sürətli işlədi. Spark yalnız data tək maşının RAM/disk limitini aşdıqda, paylanmış klasterə və ya böyük lakehouse arxitekturasına ehtiyac olduqda məqsədəuyğundur.

---

## 7. Peşəkar Alətlərdən Öyrənilənlər və Maraqlı Sual

1. **`df.explain("formatted")`:** Nömrələnmiş fiziki plan `BroadcastHashJoin`, `SortMergeJoin` və `PartitionFilters` hissələrini xam mətn yığınından qat-qat tez oxumağa imkan verdi.
2. **`F.spark_partition_id()`:** Skew problemini təxmin etmədən birbaşa rəqəmlə (`max/median = 22.05x → 2.04x`) və ilkin Parquet row-group paylanmasını (`15` split-də yalnız `6` dolu partition) sübut etməyə kömək etdi.
3. **`setJobDescription(...)`:** Spark UI-da (`w5_2026201159`) hər job-u (`addim 4e skew`, `addim 4f salting`) adı ilə dərhal ayırd etməyi asanlaşdırdı.
4. **`spark.sql.adaptive.enabled = false`:** AQE-nin `200` shuffle partition-u avtomatik `1`-ə yığmasını (`2.970 s → 0.672 s`) və skew təsirini ayrıca görmək mümkün oldu.
5. **16 nüvədə 1 task `30 s`, qalan 15 task `1 s` çəkərsə iş nə qədər çəkir?** **30 saniyə** — stage yalnız ən yavaş (*straggler*) task bitdikdə tamamlanır və digər 15 nüvə təxminən 29 saniyə boş gözləyir.