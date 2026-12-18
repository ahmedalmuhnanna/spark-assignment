"""Section 3: Parquet -> Bronze Delta -> Silver Delta -> Gold Delta, data quality,
and a demonstration of Delta operations (APPEND, MERGE, time travel, schema
evolution, history, constraints)."""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

import transforms as T
from common import (BRONZE, DQ_RESULTS, GOLD, LAKE, PARQUET, QUARANTINE, SILVER,
                    SILVER_VIOL, get_spark, header)

spark = get_spark("s2_lakehouse")
shutil.rmtree(LAKE, ignore_errors=True)

# --------------------------------------------------------------------------- Bronze
header("BRONZE: raw records as-is + ingestion metadata")
pq = spark.read.parquet(str(PARQUET / "inspections_snappy"))
bronze = (pq.withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source", F.lit("food_inspections.csv"))
            .withColumn("_batch_id", F.lit("full_load")))
bronze.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(BRONZE)
b = spark.read.format("delta").load(BRONZE)
b.printSchema()
print(f"bronze rows: {b.count():,}")

# --------------------------------------------------------------------------- Silver
header("SILVER profiling: problems found in Bronze before cleaning")
b.select(
    F.count("*").alias("rows"),
    F.sum(F.col("Risk").isNull().cast("int")).alias("null_risk"),
    F.sum(F.col("facility_type").isNull().cast("int")).alias("null_facility_type"),
    F.sum(F.col("zip").isNull().cast("int")).alias("null_zip"),
    F.sum(F.col("latitude").isNull().cast("int")).alias("null_lat"),
    F.sum(F.col("violations").isNull().cast("int")).alias("null_violations"),
    F.sum(F.col("license_no").isNull().cast("int")).alias("null_license"),
    F.sum(F.col("dba_name").isNull().cast("int")).alias("null_dba_name"),
).show()
print("distinct raw facility_type values:", b.select("facility_type").distinct().count())
print("distinct facility_type after case-normalisation:",
      b.select(F.initcap(F.lower(F.trim("facility_type")))).distinct().count())
print("raw city spellings (top 15):")
b.groupBy("city").count().orderBy(F.desc("count")).show(15, truncate=False)

header("SILVER: clean, validate, deduplicate")
cleaned = T.clean(b)
flagged, rule_names = T.dq_flags(cleaned)
flagged = flagged.cache()
valid, invalid = T.split_valid_invalid(flagged)
deduped, dups = T.dedupe(valid)

silver = deduped.select(*T.SILVER_COLS)
silver.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(SILVER)

quarantine = (invalid.withColumn("quarantine_reason", F.lit("dq_rule_failed"))
              .unionByName(dups.withColumn("quarantine_reason", F.lit("duplicate_record")))
              .select(*T.SILVER_COLS, "quarantine_reason", "inspection_date_raw"))
quarantine.write.format("delta").mode("overwrite").save(QUARANTINE)

# DQ results table: one row per rule per run (appended -> keeps a history of runs)
total = flagged.count()
dq_rows = [(r, flagged.filter(F.array_contains("dq_errors", r)).count(), r in T.HARD_RULES)
           for r in rule_names]
dq_rows.append(("duplicate_record", dups.count(), True))
dq = (spark.createDataFrame(dq_rows, "rule string, failed_rows long, quarantines boolean")
      .withColumn("total_rows", F.lit(total))
      .withColumn("failed_pct", F.round(F.col("failed_rows") / F.col("total_rows") * 100, 3))
      .withColumn("run_ts", F.current_timestamp()))
dq.write.format("delta").mode("append").save(DQ_RESULTS)

s = spark.read.format("delta").load(SILVER)
qn = spark.read.format("delta").load(QUARANTINE)
print(f"bronze rows {total:,} -> silver rows {s.count():,} + quarantined {qn.count():,}")
print("\nData-quality results:")
spark.read.format("delta").load(DQ_RESULTS).select(
    "rule", "quarantines", "failed_rows", "total_rows", "failed_pct").show(truncate=False)
print("Quarantine by reason / first failed rule:")
qn.groupBy("quarantine_reason", F.get("dq_errors", 0).alias("first_rule")).count() \
  .orderBy(F.desc("count")).show(truncate=False)
print("Sample quarantined rows:")
qn.select("inspection_id", "dba_name", "inspection_date", "results", "latitude", "longitude",
          "dq_errors", "quarantine_reason").show(8, truncate=False)

print("Silver after cleaning:")
s.printSchema()
print("distinct facility_type:", s.select("facility_type").distinct().count())
s.groupBy("risk", "risk_level").count().orderBy("risk_level").show()
s.groupBy("city").count().orderBy(F.desc("count")).show(5)

header("SILVER: violations parsed into one row per violation")
viol = T.parse_violations(s)
viol.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(SILVER_VIOL)
v = spark.read.format("delta").load(SILVER_VIOL)
print(f"violation rows: {v.count():,}")
print("unparsed (no violation number):", v.filter(F.col("violation_number").isNull()).count())
v.select("inspection_id", "violation_number", "violation_title",
         F.substring("comments", 1, 60).alias("comments")).show(5, truncate=False)

# --------------------------------------------------------------------------- Gold
header("GOLD tables")
s.createOrReplaceTempView("silver")
v.createOrReplaceTempView("silver_violations")

golds = {
    "gold_outcomes_by_month": """
        SELECT inspection_year, inspection_month, results, COUNT(*) AS inspections
        FROM silver GROUP BY 1,2,3""",
    "gold_outcomes_by_risk": """
        SELECT risk, risk_level, COUNT(*) AS inspections,
               SUM(CAST(is_pass AS INT)) AS passes, SUM(CAST(is_fail AS INT)) AS fails,
               ROUND(SUM(CAST(is_fail AS INT)) / COUNT(*), 4) AS fail_rate
        FROM silver WHERE results IN ('Pass','Pass w/ Conditions','Fail')
        GROUP BY 1,2""",
    "gold_outcomes_by_facility": """
        SELECT facility_type, COUNT(*) AS inspections,
               SUM(CAST(is_fail AS INT)) AS fails,
               ROUND(SUM(CAST(is_fail AS INT)) / COUNT(*), 4) AS fail_rate,
               ROUND(AVG(violation_count), 2) AS avg_violations
        FROM silver WHERE results IN ('Pass','Pass w/ Conditions','Fail')
        GROUP BY 1""",
    "gold_outcomes_by_zip": """
        SELECT zip, COUNT(*) AS inspections, SUM(CAST(is_fail AS INT)) AS fails,
               ROUND(SUM(CAST(is_fail AS INT)) / COUNT(*), 4) AS fail_rate,
               ROUND(AVG(latitude), 5) AS lat, ROUND(AVG(longitude), 5) AS lon
        FROM silver WHERE results IN ('Pass','Pass w/ Conditions','Fail') AND zip IS NOT NULL
        GROUP BY 1""",
    "gold_violation_stats": """
        SELECT code_version, violation_number, first(violation_title) AS violation_title,
               COUNT(*) AS occurrences,
               COUNT(DISTINCT inspection_id) AS inspections_with_violation,
               SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS in_failed_inspections
        FROM silver_violations WHERE violation_number IS NOT NULL
        GROUP BY 1,2""",
    "gold_kpis_by_year": """
        SELECT inspection_year,
               COUNT(*) AS inspections,
               ROUND(AVG(CAST(is_pass AS INT)), 4) AS pass_rate,
               ROUND(AVG(CAST(is_fail AS INT)), 4) AS fail_rate,
               ROUND(AVG(violation_count), 2) AS avg_violations,
               ROUND(AVG(CASE WHEN is_reinspection THEN CAST(is_pass AS INT) END), 4) AS reinspection_pass_rate
        FROM silver WHERE results IN ('Pass','Pass w/ Conditions','Fail')
        GROUP BY 1""",
}
for name, sql in golds.items():
    path = str(GOLD / name)
    spark.sql(sql).write.format("delta").mode("overwrite").save(path)
    print(f"{name:28s} rows={spark.read.format('delta').load(path).count():,}")

print("\ngold_kpis_by_year:")
spark.read.format("delta").load(str(GOLD / "gold_kpis_by_year")).orderBy("inspection_year").show(20)

# --------------------------------------------------------------------------- Delta ops
header("DELTA OPERATIONS DEMO (table: delta_ops_demo, built from Silver 2025 data)")
DEMO = str(LAKE / "delta_ops_demo")
cols = ["inspection_id", "dba_name", "facility_type", "risk", "risk_level", "inspection_date",
        "results", "violation_count"]
src = s.filter(F.col("inspection_year") == 2025).select(*cols)
h1 = src.filter(F.month("inspection_date") <= 6)
h2 = src.filter(F.month("inspection_date") > 6)

print("v0  CREATE: Jan-Jun 2025")
h1.write.format("delta").mode("overwrite").save(DEMO)
print("    rows:", spark.read.format("delta").load(DEMO).count())

print("v1  APPEND: Jul-Dec 2025")
h2.write.format("delta").mode("append").save(DEMO)
print("    rows:", spark.read.format("delta").load(DEMO).count())

print("v2  MERGE (upsert): 5 corrected results for existing ids + 3 new ids from 2026")
dt = DeltaTable.forPath(spark, DEMO)
# materialise the 5 rows now; otherwise the lazy plan would be re-evaluated
# against the table *after* the MERGE and pick different ids
_c = (spark.read.format("delta").load(DEMO).filter("results = 'Fail'")
      .orderBy("inspection_id").limit(5).withColumn("results", F.lit("Pass w/ Conditions")))
corrections = spark.createDataFrame(_c.collect(), _c.schema)
new_rows = s.filter(F.col("inspection_year") == 2026).select(*cols).orderBy("inspection_id").limit(3)
updates = corrections.unionByName(new_rows)
(dt.alias("t").merge(updates.alias("u"), "t.inspection_id = u.inspection_id")
   .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
print("    rows:", spark.read.format("delta").load(DEMO).count())
print("    corrected ids:", [r.inspection_id for r in corrections.collect()])

print("v3  SCHEMA EVOLUTION: append rows with a new column `inspector_note` (mergeSchema)")
extra = (s.filter(F.col("inspection_year") == 2026).select(*cols).orderBy(F.desc("inspection_id"))
         .limit(4).withColumn("inspector_note", F.lit("added via schema evolution")))
try:
    extra.write.format("delta").mode("append").save(DEMO)
except Exception as e:  # expected: schema mismatch without mergeSchema
    print("    without mergeSchema ->", type(e).__name__, str(e).splitlines()[0][:150])
extra.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
spark.read.format("delta").load(DEMO).printSchema()

print("v4  CONSTRAINT: CHECK (risk_level IS NULL OR risk_level BETWEEN 0 AND 3)")
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_risk_level CHECK (risk_level IS NULL OR risk_level BETWEEN 0 AND 3)")
print("v5  CONSTRAINT: CHECK results domain")
spark.sql(f"""ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_results CHECK
              (results IN ('Pass','Pass w/ Conditions','Fail','No Entry','Not Ready',
                           'Out of Business','Business Not Located'))""")
bad = spark.createDataFrame([(999999999, "BAD ROW", "Restaurant", "High", 7, None, "Fail", 0)],
                            "inspection_id int, dba_name string, facility_type string, risk string, "
                            "risk_level int, inspection_date date, results string, violation_count int")
try:
    bad.write.format("delta").mode("append").save(DEMO)
    print("    !! bad row was accepted")
except Exception as e:
    print("    bad row (risk_level=7) rejected ->", type(e).__name__)
    print("   ", [l for l in str(e).splitlines() if "CHECK constraint" in l or "violate" in l.lower()][:2])
spark.sql(f"SHOW TBLPROPERTIES delta.`{DEMO}`").filter("key LIKE 'delta.constraints%'").show(truncate=False)

header("TABLE HISTORY (DESCRIBE HISTORY)")
dt.history().select("version", "timestamp", "operation", "operationParameters",
                    "operationMetrics.numOutputRows", "operationMetrics.numTargetRowsUpdated",
                    "operationMetrics.numTargetRowsInserted") \
  .orderBy("version").show(truncate=60)

header("TIME TRAVEL")
for ver in range(0, 4):
    df_v = spark.read.format("delta").option("versionAsOf", ver).load(DEMO)
    print(f"versionAsOf {ver}: rows={df_v.count():,} columns={len(df_v.columns)}")
cid = [r.inspection_id for r in corrections.collect()][0]
print(f"\ninspection {cid} before MERGE (v1) vs after (latest):")
spark.read.format("delta").option("versionAsOf", 1).load(DEMO).filter(f"inspection_id={cid}") \
     .select("inspection_id", "results").show()
spark.read.format("delta").load(DEMO).filter(f"inspection_id={cid}").select("inspection_id", "results").show()
# format inside Spark (session tz = UTC) so no Python local-time conversion happens
ts = dt.history().filter("version = 1").select(
    F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS")).first()[0]
print("timestampAsOf", ts, "(commit time of v1) -> rows:",
      spark.read.format("delta").option("timestampAsOf", ts).load(DEMO).count())
spark.sql(f"SELECT COUNT(*) AS rows_v0 FROM delta.`{DEMO}` VERSION AS OF 0").show()

print("Silver table history:")
DeltaTable.forPath(spark, SILVER).history().select("version", "operation", "operationMetrics.numOutputRows").show()

spark.stop()
