# Süni İntellekt İstifadəsi (AI_USAGE.md)

**Tələbə ID:** `2026201159`

Bu tapşırıqda süni intellekt (Gemini) aşağıdakı hissələrdə köməkçi alət kimi istifadə edilmişdir:
1. **Mühit diaqnostikası:** Windows-da PySpark `winutils.exe` (`UnsatisfiedLinkError`) xətasının səbəbinin izahı, WSL2 Ubuntu (`~/.spark_venv`, OpenJDK 21, `pandas<3`) mühitinə keçid və Spark UI (`127.0.0.1:4040`) bağlantı diaqnostikası.
2. **Skript strukturu:** `src/spark_utils.py`, `src/01_inspect_and_clean.py`, `src/02_join_and_sql.py`, `src/03_skew_and_salting.py` və `src/04_perf_datalake_duckdb.py` modullarının (UDF-siz təmizləmə, `BroadcastHashJoin` vs `SortMergeJoin`, 2 mərhələli salting, `shuffle.partitions`/`cache()` ölçmələri, partition pruning və DuckDB müqayisəsi) qurulması.
3. **Hesabatlaşdırma:** Öz fərdi `2026201159` datamdan və WSL2 terminal çıxışlarımdan əldə edilən dəqiq rəqəmlərin (`5,306,832` xam / `5,296,133` təmiz sətir, `pickup_zone=152` `54.28%` skew, `84` qovluq / `168` Parquet faylı, DuckDB müqayisəsi) `REPORT.md` və `DECISIONS.md` fayllarında sistemləşdirilməsi.

Bütün skriptlər lokal WSL2 mühitində icra olunmuş, fiziki planlar və ölçmələr öz kompüterimdə təsdiqlənmişdir.