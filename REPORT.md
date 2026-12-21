# REPORT.md — Həftə 5: PySpark, Skew və Data Lake

- **Tələbə / Qrup:** Ayten Hüseynli (`M2026201228`), M656a
- **Host / Tarix:** `desktop-fm5u9bn\huawei`, `2026-12-21`
- **Aparat təminatı:** Windows 11 Pro, 12 logical CPU cores, 16,106 MB RAM
- **SparkSession:** `w5_2026201228` (`local[*]`)

## 1. Hazırlıq və Təmizləmə
- Xam sətir sayı: `5,576,215` (ilkin `12` partition)
- Təmiz sətir sayı: `5,565,021`
- Karantinə düşən sətir sayı: `11,194` (`data/quarantine/invalid_trips`)
- Python UDF istifadə olunmayıb.

## 2. Join və Spark SQL
- `BroadcastHashJoin`: `4.1937s`
- `SortMergeJoin` (broadcast-sız): `4.7074s`
- Spark SQL count: `2.53s`

## 3. Skew Analizi və Salting
- Skew zona: `81` (`3,519,020` sətir, `63.23%`)
- AQE ON: `2.5147s` | AQE OFF: `2.2002s` | Salted (2-mərhələli, `S=16`): `2.5541s` (`exceptAll_diff = 0`)

## 4. Shuffle Partitions və Cache
| shuffle_partitions | cached | q1_s (day sum) | q2_s (hour count) |
|---:|---|---:|---:|
| 200 | False | 3.8295 | 2.8787 |
| 200 | True | 4.5941 | 2.7175 |
| 8 | False | 2.1218 | 1.7099 |
| 8 | True | 0.1476 | 0.1719 |

## 5. Data Lake və Partition Pruning
- Yazma müddəti: `23.2734s`
- Qovluq / fayl sayı: `84` `day=` qovluğu, `84` Parquet faylı
- `day=2026-01-01` üçün `PartitionFilters: [isnotnull(day#1875), (day#1875 = 2026-01-01)]`

## 6. Spark vs DuckDB
- DuckDB nəticəsi: `rows=1008`, `elapsed=1.0239s`
- Qısa nəticə: `5.57M` sətir və `16 GB` RAM-lı tək kompüterdə DuckDB (`1.0239s`) Spark-ın `BroadcastHashJoin` aqreqasiyasına (`4.1937s`) nisbətən JVM overhead-siz daha sürətlidir; Spark isə paylanmış klaster və böyük həcmli ETL üçün əsas yanaşmadır.

## 7. Müdafiə Qeydi
- Şifahi müdafiə üçün `explain('formatted')` və `spark.sql.shuffle.partitions` dəyişikliyi hazırdır.

## 2.1. Ödəniş üsullarının normallaşdırılması
- `card`: `1394688`, `app`: `1394580`, `CARD `: `1393733`, `cash`: `1393214` (cəmi `5576215` sətir).
- Qayda: `lower(trim(payment))` ilə normallaşdırma (`card` yekunda `2788421` sətir).
