"""Section 4: KPIs, outcome analysis, violation patterns, findings + charts."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import FIGURES, GOLD, SILVER, SILVER_VIOL, get_spark, header  # noqa: E402

spark = get_spark("s3_analysis")
FIGURES.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 130, "axes.spines.top": False, "axes.spines.right": False})

s = spark.read.format("delta").load(SILVER)
v = spark.read.format("delta").load(SILVER_VIOL)
s.createOrReplaceTempView("silver")
v.createOrReplaceTempView("silver_violations")
for t in ["gold_outcomes_by_risk", "gold_outcomes_by_facility", "gold_outcomes_by_zip",
          "gold_violation_stats", "gold_kpis_by_year", "gold_outcomes_by_month"]:
    spark.read.format("delta").load(str(GOLD / t)).createOrReplaceTempView(t)

INSPECTED = "results IN ('Pass','Pass w/ Conditions','Fail')"

# ----------------------------------------------------------------------------- KPIs
header("KPIs (only records where an inspection actually took place: Pass / Pass w/ Conditions / Fail)")
kpi = spark.sql(f"""
  SELECT COUNT(*)                                                    AS inspections,
         ROUND(AVG(CAST(is_pass AS INT)) * 100, 2)                   AS kpi1_pass_rate_pct,
         ROUND(AVG(CAST(is_fail AS INT)) * 100, 2)                   AS kpi2_fail_rate_pct,
         ROUND(AVG(violation_count), 2)                              AS kpi3_avg_violations,
         ROUND(AVG(CASE WHEN is_reinspection THEN CAST(is_pass AS INT) END) * 100, 2)
                                                                     AS kpi4_reinspection_pass_rate_pct,
         ROUND(AVG(CASE WHEN risk = 'High' THEN CAST(is_fail AS INT) END) * 100, 2)
                                                                     AS kpi5_high_risk_fail_rate_pct
  FROM silver WHERE {INSPECTED}""")
kpi.show(truncate=False)

# KPI 6: days from a failed inspection to the next inspection of the same license
w = Window.partitionBy("license_no").orderBy("inspection_date", "inspection_id")
nxt = (s.filter(F.col("license_no").isNotNull() & F.expr(INSPECTED))
        .withColumn("next_date", F.lead("inspection_date").over(w))
        .withColumn("next_result", F.lead("results").over(w)))
follow = nxt.filter("results = 'Fail' AND next_date IS NOT NULL") \
            .withColumn("days_to_next", F.datediff("next_date", "inspection_date"))
follow.agg(
    F.count("*").alias("fails_with_follow_up"),
    F.percentile_approx("days_to_next", 0.5).alias("kpi6_median_days_fail_to_next_inspection"),
    F.round(F.avg(F.col("next_result").isin("Pass", "Pass w/ Conditions").cast("int")) * 100, 2)
     .alias("next_inspection_pass_pct"),
).show(truncate=False)

# KPI 7: repeat failure rate per establishment
spark.sql(f"""
  SELECT COUNT(*) AS establishments_with_a_fail,
         ROUND(AVG(CASE WHEN fails >= 2 THEN 1 ELSE 0 END) * 100, 2) AS kpi7_repeat_fail_pct
  FROM (SELECT license_no, SUM(CAST(is_fail AS INT)) AS fails FROM silver
        WHERE {INSPECTED} AND license_no IS NOT NULL GROUP BY license_no) WHERE fails >= 1
""").show()

print("KPIs per year (gold_kpis_by_year):")
kpy = spark.sql("SELECT * FROM gold_kpis_by_year ORDER BY inspection_year")
kpy.show(20)

# ----------------------------------------------------------------------------- outcomes
header("Outcomes by time: result mix per year (%)")
by_year = spark.sql("""
  SELECT inspection_year,
         ROUND(SUM(CASE WHEN results='Pass' THEN inspections END) / SUM(inspections) * 100, 1) AS pass_pct,
         ROUND(SUM(CASE WHEN results='Pass w/ Conditions' THEN inspections END) / SUM(inspections) * 100, 1) AS pass_cond_pct,
         ROUND(SUM(CASE WHEN results='Fail' THEN inspections END) / SUM(inspections) * 100, 1) AS fail_pct,
         SUM(inspections) AS inspections
  FROM gold_outcomes_by_month WHERE results IN ('Pass','Pass w/ Conditions','Fail')
  GROUP BY 1 ORDER BY 1""")
by_year.show(20)
pdy = by_year.toPandas()

header("Outcomes by month of year (seasonality, all years)")
spark.sql("""
  SELECT inspection_month,
         SUM(inspections) AS inspections,
         ROUND(SUM(CASE WHEN results='Fail' THEN inspections END) / SUM(inspections) * 100, 2) AS fail_pct
  FROM gold_outcomes_by_month WHERE results IN ('Pass','Pass w/ Conditions','Fail')
  GROUP BY 1 ORDER BY 1""").show(12)

header("Outcomes by risk")
risk = spark.sql("""SELECT risk, inspections, passes, fails, ROUND(fail_rate*100,2) AS fail_pct
                    FROM gold_outcomes_by_risk ORDER BY risk_level""")
risk.show()
pdr = risk.toPandas()

header("Outcomes by facility type (top 10 by volume)")
fac = spark.sql("""SELECT facility_type, inspections, fails, ROUND(fail_rate*100,2) AS fail_pct, avg_violations
                   FROM gold_outcomes_by_facility ORDER BY inspections DESC LIMIT 10""")
fac.show(truncate=False)
pdf = fac.toPandas()

header("Outcomes by inspection type (top 8 by volume)")
spark.sql(f"""SELECT inspection_type, COUNT(*) AS inspections,
                     ROUND(AVG(CAST(is_fail AS INT))*100,2) AS fail_pct
              FROM silver WHERE {INSPECTED} GROUP BY 1 ORDER BY 2 DESC LIMIT 8""").show(truncate=False)

header("Outcomes by location: ZIP codes with highest / lowest fail rate (>= 1,000 inspections)")
zips = spark.sql("""SELECT zip, inspections, ROUND(fail_rate*100,2) AS fail_pct, lat, lon
                    FROM gold_outcomes_by_zip WHERE inspections >= 1000""")
zips.orderBy(F.desc("fail_pct")).show(5)
zips.orderBy("fail_pct").show(5)
pdz = spark.sql("SELECT * FROM gold_outcomes_by_zip WHERE inspections >= 200").toPandas()

# ----------------------------------------------------------------------------- violations
header("Common violations (current code list, inspections since 2018-07-01)")
top_v = spark.sql("""
  SELECT violation_number, substr(violation_title, 1, 60) AS violation_title,
         occurrences, in_failed_inspections,
         ROUND(in_failed_inspections / occurrences * 100, 1) AS pct_in_fails
  FROM gold_violation_stats WHERE code_version = '2018+'
  ORDER BY occurrences DESC LIMIT 10""")
top_v.show(truncate=False)
pdv = top_v.toPandas()

header("Violations most associated with failure (lift vs. base fail rate, >= 2,000 inspections, 2018+)")
base = spark.sql(f"""SELECT AVG(CAST(is_fail AS INT)) FROM silver
                     WHERE {INSPECTED} AND inspection_date >= '2018-07-01'""").first()[0]
print(f"base fail rate since 2018-07-01: {base * 100:.2f}%")
lift = spark.sql(f"""
  SELECT violation_number, substr(first(violation_title), 1, 55) AS violation_title,
         COUNT(DISTINCT inspection_id) AS inspections,
         ROUND(AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0.0 END) * 100, 1) AS fail_pct_when_present,
         ROUND(AVG(CASE WHEN results='Fail' THEN 1.0 ELSE 0.0 END) / {base}, 2) AS lift
  FROM silver_violations
  WHERE code_version = '2018+' AND results IN ('Pass','Pass w/ Conditions','Fail')
  GROUP BY 1 HAVING COUNT(DISTINCT inspection_id) >= 2000
  ORDER BY lift DESC""")
lift.show(10, truncate=False)

header("Number of violations: failed vs. passed inspections")
spark.sql(f"""SELECT results, COUNT(*) AS n, ROUND(AVG(violation_count),2) AS avg_violations,
                     percentile_approx(violation_count, 0.5) AS median_violations
              FROM silver WHERE {INSPECTED} GROUP BY 1 ORDER BY 3 DESC""").show()

# ----------------------------------------------------------------------------- findings
header("FINDINGS (numbers computed above)")
f_high = pdr.set_index("risk").loc["High", "fail_pct"]
f_low = pdr.set_index("risk").loc["Low", "fail_pct"]
print(f"F1  Risk category is a weak predictor of failure: High-risk fail rate {f_high}% "
      f"vs Low-risk {f_low}%.")
worst = pdf.sort_values("fail_pct", ascending=False).iloc[0]
best = pdf.sort_values("fail_pct").iloc[0]
print(f"F2  Among the 10 most-inspected facility types, '{worst.facility_type}' fails most "
      f"({worst.fail_pct}%) and '{best.facility_type}' least ({best.fail_pct}%).")
print(f"F3  Fail rate by year ranged from {pdy.fail_pct.min()}% to {pdy.fail_pct.max()}%; "
      f"see fig_outcomes_by_year.png.")
print(f"F4  Top violation since 2018: #{int(pdv.iloc[0].violation_number)} {pdv.iloc[0].violation_title} "
      f"({int(pdv.iloc[0].occurrences):,} occurrences).")

# ----------------------------------------------------------------------------- charts
fig, ax = plt.subplots(figsize=(9, 4))
ax.stackplot(pdy.inspection_year, pdy.pass_pct, pdy.pass_cond_pct, pdy.fail_pct,
             labels=["Pass", "Pass w/ Conditions", "Fail"], colors=["#4c9f70", "#f2c14e", "#d1495b"])
ax.set_ylim(0, 100); ax.set_ylabel("% of inspections"); ax.set_title("Inspection outcomes by year")
ax.legend(loc="lower left", frameon=False); fig.tight_layout()
fig.savefig(FIGURES / "fig_outcomes_by_year.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(6, 3.5))
pr = pdr[pdr.risk.isin(["High", "Medium", "Low"])]
ax.bar(pr.risk, pr.fail_pct, color="#d1495b")
for i, val in enumerate(pr.fail_pct):
    ax.text(i, val + 0.3, f"{val}%", ha="center")
ax.set_ylabel("fail rate %"); ax.set_title("Fail rate by risk category"); fig.tight_layout()
fig.savefig(FIGURES / "fig_fail_rate_by_risk.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(8, 4))
p = pdf.sort_values("fail_pct")
ax.barh(p.facility_type, p.fail_pct, color="#2e86ab")
ax.set_xlabel("fail rate %"); ax.set_title("Fail rate - 10 most inspected facility types")
fig.tight_layout(); fig.savefig(FIGURES / "fig_fail_rate_by_facility.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(9, 4.5))
p = pdv.sort_values("occurrences")
ax.barh([f"#{int(n)} {t[:45]}" for n, t in zip(p.violation_number, p.violation_title)],
        p.occurrences, color="#6c5b7b")
ax.set_xlabel("occurrences (since 2018-07-01)"); ax.set_title("Top 10 violations")
fig.tight_layout(); fig.savefig(FIGURES / "fig_top_violations.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(5.5, 6.5))
sc = ax.scatter(pdz.lon, pdz.lat, c=pdz.fail_rate * 100, s=pdz.inspections / 60, cmap="RdYlGn_r",
                alpha=.85, edgecolors="grey", linewidths=.3)
plt.colorbar(sc, label="fail rate %"); ax.set_title("Fail rate by ZIP (bubble = #inspections)")
ax.set_xlabel("longitude"); ax.set_ylabel("latitude"); fig.tight_layout()
fig.savefig(FIGURES / "fig_fail_rate_by_zip_map.png"); plt.close(fig)
print("\ncharts written to report/figures/")

spark.stop()
