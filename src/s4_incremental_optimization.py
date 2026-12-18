"""Section 5: incremental, idempotent batch loading + optimization experiments."""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import transforms as T
from common import (LAKE, PARQUET, SILVER, SILVER_VIOL, dir_size, get_spark, header, mb,
                    time_it)

spark = get_spark("s4_incremental_optimization")

INC = str(LAKE / "inc_silver_inspections")
INC_Q = str(LAKE / "inc_quarantine")
INC_LOG = str(LAKE / "inc_batch_log")
for p in (INC, INC_Q, INC_LOG):
    shutil.rmtree(p, ignore_errors=True)

# Selected range for incremental processing: 2024-01-01 .. latest (2026-12-16),
# split into three date-based batches.
BATCHES = [
    ("b1_2024", "2024-01-01", "2024-12-31"),
    ("b2_2025", "2025-01-01", "2025-12-31"),
    ("b3_2026", "2026-01-01", "2026-12-31"),
]
HASH_COLS = ["dba_name", "license_no", "facility_type", "risk", "address", "zip",
             "inspection_date", "inspection_type", "results", "violations"]


def load_batch(batch_id, start, end):
    raw = (spark.read.parquet(str(PARQUET / "inspections_snappy"))
           .filter(F.col("inspection_year").between(int(start[:4]), int(end[:4])))
           .filter(F.to_date("inspection_date_raw", "MM/dd/yyyy").between(start, end))
           .withColumn("_ingest_ts", F.current_timestamp())
           .withColumn("_batch_id", F.lit(batch_id)))
    flagged, _ = T.dq_flags(T.clean(raw))
    valid, invalid = T.split_valid_invalid(flagged)
    deduped, dups = T.dedupe(valid)
    batch = (deduped.select(*T.SILVER_COLS)
             .withColumn("_row_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in HASH_COLS]), 256)))
    bad = (invalid.withColumn("quarantine_reason", F.lit("dq_rule_failed"))
           .unionByName(dups.withColumn("quarantine_reason", F.lit("duplicate_record")))
           .select("inspection_id", "dq_errors", "quarantine_reason", "_batch_id"))
    rows_in = raw.count()

    if not DeltaTable.isDeltaTable(spark, INC):
        # initial load
        batch.write.format("delta").partitionBy("inspection_year").save(INC)
        bad.write.format("delta").save(INC_Q)
        op = "INITIAL LOAD (write)"
    else:
        # incremental: keep only rows that are new or changed (anti-join on id + row hash),
        # then MERGE on the natural key -> rerunning a batch inserts/updates nothing
        # and rewrites no files.
        existing = spark.read.format("delta").load(INC).select("inspection_id", "_row_hash")
        batch = batch.join(existing, ["inspection_id", "_row_hash"], "left_anti").cache()
        pending = batch.count()
        if pending:
            (DeltaTable.forPath(spark, INC).alias("t")
             .merge(batch.alias("s"), "t.inspection_id = s.inspection_id AND t.inspection_year = s.inspection_year")
             .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
             .whenNotMatchedInsertAll().execute())
            op = "INCREMENTAL (MERGE)"
        else:
            op = "RERUN: nothing new"
        (DeltaTable.forPath(spark, INC_Q).alias("t")
         .merge(bad.alias("s"), "t.inspection_id = s.inspection_id")
         .whenNotMatchedInsertAll().execute())

    last = DeltaTable.forPath(spark, INC).history(1).first()
    m = last["operationMetrics"]
    if op.startswith("RERUN"):
        inserted = updated = 0
    else:
        inserted = int(m.get("numTargetRowsInserted", m.get("numOutputRows", 0)))
        updated = int(m.get("numTargetRowsUpdated", 0))
    total = spark.read.format("delta").load(INC).count()
    log = spark.createDataFrame(
        [(batch_id, start, end, op, rows_in, inserted, updated, total, int(last["version"]))],
        "batch_id string, start string, end string, operation string, rows_read long, "
        "inserted long, updated long, table_rows_after long, delta_version long"
    ).withColumn("run_ts", F.current_timestamp())
    log.write.format("delta").mode("append").save(INC_LOG)
    print(f"{batch_id}: {op:22s} read={rows_in:,} inserted={inserted:,} updated={updated:,} "
          f"table_rows={total:,} version={last['version']}")


header("INCREMENTAL LOAD: 3 date-based batches (initial + 2 incremental)")
for b in BATCHES:
    load_batch(*b)

header("IDEMPOTENCY: rerun batch b2_2025 and b3_2026")
before = spark.read.format("delta").load(INC).count()
load_batch(*BATCHES[1])
load_batch(*BATCHES[2])
after = spark.read.format("delta").load(INC).count()
dup_ids = (spark.read.format("delta").load(INC).groupBy("inspection_id").count()
           .filter("count > 1").count())
print(f"rows before rerun={before:,} after rerun={after:,} duplicate inspection_ids={dup_ids}")

print("\nbatch log (inc_batch_log):")
spark.read.format("delta").load(INC_LOG).orderBy("run_ts").drop("run_ts").show(truncate=False)
print("rows per batch in the target table:")
spark.read.format("delta").load(INC).groupBy("_batch_id").count().orderBy("_batch_id").show()
print("history of the incremental table:")
DeltaTable.forPath(spark, INC).history().select(
    "version", "operation", "operationMetrics.numTargetRowsInserted",
    "operationMetrics.numTargetRowsUpdated", "operationMetrics.numOutputRows").orderBy("version").show()

# =========================================================================== optimizations
results = []


def report(name, before_s, after_s):
    results.append((name, before_s, after_s))
    print(f"\n>>> {name}: before {before_s:.3f}s  after {after_s:.3f}s  speed-up x{before_s / after_s:.1f}")


# ---------------------------------------------------------------- 1. partition pruning
header("OPT 1: PARTITION PRUNING (flat Parquet vs Parquet partitioned by inspection_year)")
flat = spark.read.parquet(str(PARQUET / "inspections_snappy_flat"))
part = spark.read.parquet(str(PARQUET / "inspections_snappy"))


def q_year(df):
    return (df.filter("inspection_year = 2025")
              .groupBy("facility_type").agg(F.count("*").alias("n"),
                                            F.avg(F.length("violations")).alias("avg_len"))
              .orderBy(F.desc("n")))


def q_no_prune(df):
    # same question, but the filter is an expression on the raw date string, so Spark
    # cannot map it to the partition column -> every partition is listed and read
    return (df.filter(F.year(F.to_date("inspection_date_raw", "MM/dd/yyyy")) == 2025)
              .groupBy("facility_type").agg(F.count("*").alias("n"),
                                            F.avg(F.length("violations")).alias("avg_len"))
              .orderBy(F.desc("n")))


t_np, _ = time_it(lambda: q_no_prune(part).collect(), runs=5)
t_b, _ = time_it(lambda: q_year(flat).collect(), runs=5)
t_a, _ = time_it(lambda: q_year(part).collect(), runs=5)
print("--- BEFORE A (partitioned table, filter NOT on partition column):"); q_no_prune(part).explain("formatted")
print("--- BEFORE B (flat table, filter on inspection_year column):"); q_year(flat).explain("formatted")
print("--- AFTER (partitioned table, filter on partition column):"); q_year(part).explain("formatted")
import glob  # noqa: E402
all_files = glob.glob(str(PARQUET / "inspections_snappy" / "*" / "*.parquet"))
y_files = glob.glob(str(PARQUET / "inspections_snappy" / "inspection_year=2025" / "*.parquet"))
print(f"files scanned without pruning: {len(all_files)} ({mb(sum(map(__import__('os').path.getsize, all_files)))})")
print(f"files scanned with pruning   : {len(y_files)} ({mb(sum(map(__import__('os').path.getsize, y_files)))})")
print(f"\nflat table, year column filter      : {t_b:.3f}s")
report("partition pruning (vs. no-pruning filter)", t_np, t_a)

# ---------------------------------------------------------------- 2. caching
header("OPT 2: CACHING a reused, expensive intermediate DataFrame")
bronze_like = spark.read.parquet(str(PARQUET / "inspections_snappy"))
cleaned = T.parse_violations(T.clean(bronze_like))       # regex-heavy transformation


def three_queries(df):
    df.groupBy("violation_number").count().collect()
    df.groupBy("inspection_year").agg(F.countDistinct("inspection_id")).collect()
    df.filter("results = 'Fail'").groupBy("facility_type").count().collect()


t_b, _ = time_it(lambda: three_queries(cleaned), runs=3)
cached = cleaned.cache()
cached.count()                                           # materialise the cache
t_a, _ = time_it(lambda: three_queries(cached), runs=3)
print("--- plan with cache (note InMemoryTableScan / InMemoryRelation):")
cached.groupBy("violation_number").count().explain("formatted")
report("caching (3 queries on parsed violations)", t_b, t_a)
cached.unpersist()

# ---------------------------------------------------------------- 3. broadcast join
header("OPT 3: BROADCAST JOIN vs SORT-MERGE JOIN (1M violation facts x small violation dimension)")
viol = spark.read.format("delta").load(SILVER_VIOL).select(
    "inspection_id", "violation_number", "code_version", "results", "facility_type")
dim = (spark.read.format("delta").load(str(LAKE / "gold" / "gold_violation_stats"))
       .select("code_version", "violation_number", "violation_title"))
print(f"fact rows: {viol.count():,}   dimension rows: {dim.count()}")


def join_smj():
    return (viol.join(dim, ["code_version", "violation_number"])
                .groupBy("violation_title", "facility_type").agg(F.count("*").alias("n")))


def join_bhj():
    return (viol.join(F.broadcast(dim), ["code_version", "violation_number"])
                .groupBy("violation_title", "facility_type").agg(F.count("*").alias("n")))


spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")          # force sort-merge
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
t_b, _ = time_it(lambda: join_smj().write.format("noop").mode("overwrite").save(), runs=5)
print("--- BEFORE (sort-merge join):"); join_smj().explain("formatted")
t_a, _ = time_it(lambda: join_bhj().write.format("noop").mode("overwrite").save(), runs=5)
print("--- AFTER (broadcast hash join):"); join_bhj().explain("formatted")
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
report("broadcast join", t_b, t_a)

# ---------------------------------------------------------------- 4. repartitioning (small files)
header("OPT 4: REPARTITIONING before a partitioned write (small-files problem)")
src = spark.read.parquet(str(PARQUET / "inspections_snappy")).repartition(64)   # many input partitions
p_many = str(PARQUET / "opt_many_files")
p_few = str(PARQUET / "opt_repartitioned")
src.write.mode("overwrite").partitionBy("inspection_year").parquet(p_many)
src.repartition("inspection_year").write.mode("overwrite").partitionBy("inspection_year").parquet(p_few)


def n_files(path):
    import os
    return sum(1 for r, _, fs in os.walk(path) for f in fs if f.endswith(".parquet"))


print(f"without repartition: {n_files(p_many):5d} files, {mb(dir_size(p_many))}")
print(f"with repartition   : {n_files(p_few):5d} files, {mb(dir_size(p_few))}")


def full_q(path):
    return spark.read.parquet(path).groupBy("inspection_year", "results").count().collect()


t_b, _ = time_it(lambda: full_q(p_many), runs=5)
t_a, _ = time_it(lambda: full_q(p_few), runs=5)
report("repartition by year before write (read query)", t_b, t_a)

header("OPTIMIZATION SUMMARY (median seconds)")
print(f"{'technique':48s} {'before':>8s} {'after':>8s} {'speed-up':>9s}")
for n, b, a in results:
    print(f"{n:48s} {b:8.3f} {a:8.3f} {b / a:8.1f}x")

spark.stop()
