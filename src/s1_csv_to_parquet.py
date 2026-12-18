"""Section 2: CSV -> Parquet, query comparison, compression comparison."""
import shutil
import time

from pyspark.sql import functions as F

from common import (PARQUET, RAW_CSV, dir_size, get_spark, header, mb, read_raw_csv,
                    time_it)

spark = get_spark("s1_csv_to_parquet")

header("1. Load CSV with an explicit schema")
csv_df = read_raw_csv(spark)
csv_df.printSchema()
n = csv_df.count()
print(f"rows in CSV: {n:,}")
print("download date (UTC):", open(RAW_CSV.parent / "DOWNLOAD_DATE.txt").read().strip())
rng = csv_df.select(F.to_date("inspection_date_raw", "MM/dd/yyyy").alias("d")) \
            .agg(F.min("d").alias("min_date"), F.max("d").alias("max_date"))
rng.show()

# year column used as the partition key (parsed from the raw MM/dd/yyyy string)
with_year = csv_df.withColumn(
    "inspection_year", F.year(F.to_date("inspection_date_raw", "MM/dd/yyyy")))

header("2. Convert to Parquet, partitioned by inspection_year")
codecs = ["snappy", "gzip", "zstd", "none"]
results = []
for codec in codecs:
    path = str(PARQUET / f"inspections_{codec}")
    shutil.rmtree(path, ignore_errors=True)
    t0 = time.perf_counter()
    (with_year.write.mode("overwrite").option("compression", codec)
        .partitionBy("inspection_year").parquet(path))
    write_s = time.perf_counter() - t0
    results.append((codec, path, write_s, dir_size(path)))
    print(f"wrote {codec:7s} in {write_s:6.1f}s  size={mb(dir_size(path))}")

# unpartitioned copy, used later to show partition pruning
flat = str(PARQUET / "inspections_snappy_flat")
with_year.write.mode("overwrite").parquet(flat)

csv_size = RAW_CSV.stat().st_size
partitions = sorted(p.name for p in (PARQUET / "inspections_snappy").iterdir() if p.is_dir())
print("\npartitions:", partitions)

header("3/4. Equivalent analytical queries: CSV vs Parquet (snappy)")
pq_df = spark.read.parquet(str(PARQUET / "inspections_snappy"))
csv_df_y = with_year
csv_df_y.createOrReplaceTempView("csv_insp")
pq_df.createOrReplaceTempView("pq_insp")

QUERIES = {
    "Q1 results distribution (full scan, 1 column)": """
        SELECT results, COUNT(*) AS n FROM {t} GROUP BY results ORDER BY n DESC""",
    "Q2 fail rate by risk in 2024 (year filter)": """
        SELECT risk, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1.0 ELSE 0.0 END), 4) AS fail_rate
        FROM {t} WHERE inspection_year = 2024 GROUP BY risk ORDER BY risk""",
    "Q3 top 10 facility types 2020-2026 with avg #violations": """
        SELECT facility_type, COUNT(*) AS inspections,
               ROUND(AVG(CASE WHEN violations IS NULL THEN 0
                         ELSE size(split(violations, ' \\\\| ')) END), 2) AS avg_violations
        FROM {t} WHERE inspection_year BETWEEN 2020 AND 2026
        GROUP BY facility_type ORDER BY inspections DESC LIMIT 10""",
}

timings = []
for name, q in QUERIES.items():
    print(f"\n--- {name}")
    spark.sql(q.format(t="pq_insp")).show(truncate=False)
    t_csv, runs_csv = time_it(lambda: spark.sql(q.format(t="csv_insp")).collect())
    t_pq, runs_pq = time_it(lambda: spark.sql(q.format(t="pq_insp")).collect())
    timings.append((name, t_csv, t_pq))
    print(f"CSV median {t_csv:.2f}s {['%.2f' % x for x in runs_csv]} | "
          f"Parquet median {t_pq:.2f}s {['%.2f' % x for x in runs_pq]} | speed-up x{t_csv / t_pq:.1f}")

header("Summary: query time (median of 3 runs after 1 warm-up)")
print(f"{'query':58s} {'CSV (s)':>8s} {'Parquet (s)':>12s} {'speed-up':>9s}")
for name, a, b in timings:
    print(f"{name:58s} {a:8.2f} {b:12.2f} {a / b:8.1f}x")

header("Query plans for Q2 (explain formatted)")
print("### CSV\n")
spark.sql(QUERIES["Q2 fail rate by risk in 2024 (year filter)"].format(t="csv_insp")).explain("formatted")
print("### Parquet\n")
spark.sql(QUERIES["Q2 fail rate by risk in 2024 (year filter)"].format(t="pq_insp")).explain("formatted")

header("5. Storage size and Parquet compression options")
q2 = QUERIES["Q2 fail rate by risk in 2024 (year filter)"]
q1 = QUERIES["Q1 results distribution (full scan, 1 column)"]
print(f"{'format':22s} {'size':>10s} {'vs CSV':>8s} {'write (s)':>10s} {'Q1 full scan (s)':>17s} {'Q2 (s)':>8s}")
print(f"{'CSV (raw)':22s} {mb(csv_size):>10s} {'100%':>8s} {'-':>10s} "
      f"{[t for t in timings if t[0].startswith('Q1')][0][1]:17.2f} "
      f"{[t for t in timings if t[0].startswith('Q2')][0][1]:8.2f}")
for codec, path, write_s, size in results:
    spark.read.parquet(path).createOrReplaceTempView("c")
    t1, _ = time_it(lambda: spark.sql(q1.format(t="c")).collect())
    t2, _ = time_it(lambda: spark.sql(q2.format(t="c")).collect())
    print(f"{'Parquet ' + codec:22s} {mb(size):>10s} {size / csv_size:8.1%} {write_s:10.1f} {t1:17.2f} {t2:8.2f}")
print(f"{'Parquet snappy (flat)':22s} {mb(dir_size(flat)):>10s} {dir_size(flat) / csv_size:8.1%}")

spark.stop()
