import argparse
import time
import duckdb


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sid", type=int, required=True)
    args = parser.parse_args()

    con = duckdb.connect()
    t0 = time.perf_counter()
    res = con.execute(
        f"""
        WITH cleaned AS (
            SELECT
                trip_id,
                CAST(pickup_ts AS DATE) AS day,
                pickup_zone,
                distance_km,
                fare,
                LOWER(TRIM(payment)) AS payment,
                ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY pickup_ts DESC) AS rn
            FROM read_parquet('trips_{args.sid}/*.parquet')
            WHERE pickup_ts IS NOT NULL AND fare > 0 AND distance_km > 0
        )
        SELECT
            z.district,
            c.day,
            COUNT(*) AS trips,
            ROUND(SUM(c.fare), 2) AS revenue,
            ROUND(AVG(c.distance_km), 2) AS avg_km
        FROM cleaned c
        JOIN read_csv_auto('zones_{args.sid}.csv', HEADER=TRUE) z
            ON c.pickup_zone = z.zone_id
        WHERE c.rn = 1
        GROUP BY z.district, c.day
        """
    ).fetchall()
    dt = round(time.perf_counter() - t0, 4)
    print(f"DuckDB rows={len(res)} elapsed={dt}s")


if __name__ == "__main__":
    main()
