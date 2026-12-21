# DECISIONS.md — Həftə 5 (de-w5-M2026201228)

## 1. Shuffle Partition Sayı (`16` əsas, `8` və `200` test)
- **Qərar:** Əsas pipeline üçün `spark.sql.shuffle.partitions = 16` seçildi.
- **Rədd edilən alternativlər:** Default `200` (5.56M təmiz sətirlik lokal emalda əlavə scheduling overhead yaradır: `sp=200`, `cached=False` -> `q1=3.8295s`, `q2=2.8787s`; `sp=8`, `cached=False` -> `q1=2.1218s`, `q2=1.7099s`).
- **Əsaslandırma:** 12 nüvəli lokal mühitdə daha az shuffle task daha stabil vaxt verir; `cache()` ilə `sp=8` sorğuları `0.1476s` və `0.1719s`-ə düşür.

## 2. Join Strategiyası (`BroadcastHashJoin`)
- **Qərar:** `zones_2026201228.csv` ölçüsü kiçik olduğu üçün `BroadcastHashJoin` seçildi.
- **Rədd edilən alternativlər:** `SortMergeJoin` / broadcast-sız shuffle join (`autoBroadcastJoinThreshold = -1`).
- **Əsaslandırma:** Dimension cədvəlinin broadcast edilməsi `trips` tərəfinin shuffle yükünü azaldır (`4.1937s` vs `4.7074s`).

## 3. Data Lake Partition Açarı (`day`)
- **Qərar:** Gold Parquet çıxışı `day` üzrə partitionlandı (`84` qovluq, `84` Parquet faylı, yazma `23.2734s`).
- **Rədd edilən alternativlər:** `trip_id` üzrə partitionlama.
- **Əsaslandırma:** `trip_id` yüksək kardinaliteli sütundur və çox sayda kiçik fayl yaradır; `day` isə `PartitionFilters` ilə partition pruning-i təmin edir.

## 4. Skew Emalı və Karantin
- **Qərar:** `pickup_zone = 81` (`3,519,020` sətir, `63.23%`) aşkarlandıqdan sonra deterministik `crc32` əsaslı 2-mərhələli salting (`S=16`, `exceptAll_diff = 0`) və etibarsız sətirlər üçün `data/quarantine/invalid_trips` (`11,194` sətir) tətbiq edildi.
- **Rədd edilən alternativlər:** Sətirləri səssizcə silmək və ya yalnız AQE-yə arxalanmaq.
