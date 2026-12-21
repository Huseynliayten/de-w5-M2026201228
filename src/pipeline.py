import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, Window


def build_spark(app_name: str, shuffle_partitions: int, aqe_enabled: bool) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true" if aqe_enabled else "false")
        .config("spark.sql.adaptive.skewJoin.enabled", "true" if aqe_enabled else "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def timed(fn):
    t0 = time.perf_counter()
    res = fn()
    return res, round(time.perf_counter() - t0, 4)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sid", type=int, required=True)
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--out-dir", type=str, default="data/gold/daily_district_trips")
    args = parser.parse_args()

    app_name = f"w5_{args.sid}"
    spark = build_spark(app_name=app_name, shuffle_partitions=16, aqe_enabled=True)
    sc = spark.sparkContext

    print(f"Cores: {sc.defaultParallelism} | App: {app_name} | UI: {sc.uiWebUrl}")

    # 1. Hazırlıq
    sc.setJobDescription("step1_read_trips")
    trips_raw = spark.read.parquet(f"trips_{args.sid}/")
    zones = spark.read.option("header", True).option("inferSchema", True).csv(f"zones_{args.sid}.csv")

    raw_count, t_raw_cnt = timed(trips_raw.count)
    print(f"[STEP 1] raw_count={raw_count} ({t_raw_cnt}s), partitions={trips_raw.rdd.getNumPartitions()}")
    trips_raw.printSchema()

    # 2. Təmizləmə + Karantin (UDF yoxdur)
    sc.setJobDescription("step2_clean_and_quarantine")
    payment_norm = F.lower(F.trim(F.col("payment")))
    trips_tagged = (
        trips_raw.withColumn("payment_clean", payment_norm)
        .withColumn(
            "reject_reason",
            F.when(F.col("pickup_ts").isNull(), F.lit("null_ts"))
            .when(F.col("fare") <= 0, F.lit("non_positive_fare"))
            .when(F.col("distance_km") <= 0, F.lit("non_positive_dist"))
            .otherwise(F.lit(None)),
        )
    )

    quarantine = trips_tagged.filter(F.col("reject_reason").isNotNull())
    quarantine.write.mode("overwrite").parquet("data/quarantine/invalid_trips")

    w_dedup = Window.partitionBy("trip_id").orderBy(F.col("pickup_ts").desc_nulls_last())
    clean = (
        trips_tagged.filter(F.col("reject_reason").isNull())
        .withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "reject_reason", "payment")
        .withColumnRenamed("payment_clean", "payment")
        .withColumn("day", F.to_date("pickup_ts"))
        .withColumn("hour", F.hour("pickup_ts"))
        .withColumn("fare_per_km", F.round(F.col("fare") / F.col("distance_km"), 4))
    )

    part_dist = (
        clean.withColumn("pid", F.spark_partition_id())
        .groupBy("pid")
        .count()
        .orderBy(F.desc("count"))
        .collect()
    )
    print("[STEP 2] top 5 partition sizes:", [(r["pid"], r["count"]) for r in part_dist[:5]])

    # 3. Broadcast Join vs No-Broadcast Join
    sc.setJobDescription("step3_broadcast_join_agg")
    enriched_bcast = clean.join(F.broadcast(zones), clean.pickup_zone == zones.zone_id, "inner")
    agg_bcast = (
        enriched_bcast.groupBy("district", "day")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("fare"), 2).alias("revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_km"),
        )
    )
    print("[STEP 3] Broadcast plan (formatted):")
    agg_bcast.explain("formatted")
    _, t_bcast = timed(lambda: agg_bcast.write.mode("overwrite").parquet("data/tmp/agg_bcast_check"))

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sc.setJobDescription("step3_no_broadcast_join_agg")
    enriched_no_bcast = clean.join(zones, clean.pickup_zone == zones.zone_id, "inner")
    agg_no_bcast = (
        enriched_no_bcast.groupBy("district", "day")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("fare"), 2).alias("revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_km"),
        )
    )
    print("[STEP 3] No-broadcast plan:")
    agg_no_bcast.explain()
    _, t_no_bcast = timed(lambda: agg_no_bcast.count())
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    print(f"[STEP 3] broadcast={t_bcast}s vs no_broadcast={t_no_bcast}s")

    clean.createOrReplaceTempView("trips_clean")
    zones.createOrReplaceTempView("zones_dim")
    sql_df = spark.sql(
        """
        SELECT /*+ BROADCAST(z) */
            z.district,
            CAST(t.pickup_ts AS DATE) AS day,
            COUNT(*) AS trips,
            ROUND(SUM(t.fare), 2) AS revenue,
            ROUND(AVG(t.distance_km), 2) AS avg_km
        FROM trips_clean t
        JOIN zones_dim z ON t.pickup_zone = z.zone_id
        GROUP BY z.district, CAST(t.pickup_ts AS DATE)
        """
    )
    _, t_sql = timed(sql_df.count)
    print(f"[STEP 3] Spark SQL count={t_sql}s")

    # 4. Skew analizi və deterministik 2-mərhələli Salting
    sc.setJobDescription("step4_skew_groupby")
    zone_counts = (
        clean.groupBy("pickup_zone")
        .agg(F.count("*").alias("cnt"), F.round(F.sum("fare"), 2).alias("revenue"))
        .orderBy(F.desc("cnt"))
    )
    rows_z, t_skew_base = timed(zone_counts.collect)
    total_clean = sum(r["cnt"] for r in rows_z)
    top_zone = rows_z[0]
    top_share = round(100.0 * top_zone["cnt"] / total_clean, 2)
    print(f"[STEP 4] Skew zone={top_zone['pickup_zone']} cnt={top_zone['cnt']} ({top_share}%) in {t_skew_base}s")

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    sc.setJobDescription("step4_skew_aqe_off")
    _, t_skew_aqe_off = timed(lambda: clean.groupBy("pickup_zone").agg(F.sum("fare")).collect())
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    print(f"[STEP 4] AQE OFF={t_skew_aqe_off}s vs AQE ON={t_skew_base}s")

    sc.setJobDescription("step4_salted_2stage_agg")
    S = args.salt_buckets
    salted_stage1 = (
        clean.withColumn(
            "salt",
            (F.abs(F.crc32(F.concat_ws(":", F.col("trip_id").cast("string"), F.col("pickup_zone").cast("string")))) % F.lit(S)),
        )
        .groupBy("pickup_zone", "salt")
        .agg(F.count("*").alias("p_cnt"), F.sum("fare").alias("p_fare"))
    )
    salted_final = salted_stage1.groupBy("pickup_zone").agg(
        F.sum("p_cnt").alias("cnt"),
        F.round(F.sum("p_fare"), 2).alias("revenue"),
    )
    _, t_salted = timed(salted_final.collect)
    diff_cnt = zone_counts.select("pickup_zone", "cnt").exceptAll(salted_final.select("pickup_zone", "cnt")).count()
    print(f"[STEP 4] Salted={t_salted}s | exceptAll_diff={diff_cnt}")

    # 5. Shuffle partitions (200 vs 8) + cache()
    perf_rows = []
    for sp in (200, 8):
        spark.conf.set("spark.sql.shuffle.partitions", str(sp))
        for cached in (False, True):
            df_target = clean
            if cached:
                df_target = clean.cache()
                df_target.count()

            sc.setJobDescription(f"step5_sp{sp}_cache_{cached}")
            _, t_q1 = timed(lambda: df_target.groupBy("day").agg(F.sum("fare")).collect())
            _, t_q2 = timed(lambda: df_target.groupBy("hour").agg(F.count("*")).collect())
            perf_rows.append({"shuffle_partitions": sp, "cached": cached, "q1_s": t_q1, "q2_s": t_q2})

            if cached:
                df_target.unpersist()

    print("[STEP 5] perf:", perf_rows)

    # 6. Data Lake (partitionBy day) + Partition Pruning
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    sc.setJobDescription("step6_write_partitioned_lake")
    gold_df = agg_bcast.repartition("day")
    _, t_write = timed(
        lambda: gold_df.write.mode("overwrite").partitionBy("day").parquet(args.out_dir)
    )

    out_path = Path(args.out_dir)
    day_dirs = [p for p in out_path.iterdir() if p.is_dir() and p.name.startswith("day=")]
    parquet_files = list(out_path.rglob("*.parquet"))
    print(f"[STEP 6] write={t_write}s | day_dirs={len(day_dirs)} | parquet_files={len(parquet_files)}")

    sample_day = sorted(d.name.split("=")[1] for d in day_dirs)[0]
    pruned = spark.read.parquet(args.out_dir).filter(F.col("day") == sample_day)
    print(f"[STEP 6] Partition pruning plan for day={sample_day}:")
    pruned.explain("formatted")

    Path("data").mkdir(parents=True, exist_ok=True)
    manifest = {
        "sid": args.sid,
        "app_name": app_name,
        "raw_count": raw_count,
        "clean_count": total_clean,
        "skew_zone": int(top_zone["pickup_zone"]),
        "skew_share_pct": top_share,
        "broadcast_s": t_bcast,
        "no_broadcast_s": t_no_bcast,
        "spark_sql_s": t_sql,
        "skew_aqe_on_s": t_skew_base,
        "skew_aqe_off_s": t_skew_aqe_off,
        "salted_s": t_salted,
        "perf_matrix": perf_rows,
        "write_s": t_write,
        "day_partitions": len(day_dirs),
        "parquet_files": len(parquet_files),
        "sample_day": sample_day,
    }
    Path("data/manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print("[DONE] data/manifest.json yazıldı.")
    spark.stop()


if __name__ == "__main__":
    main()
