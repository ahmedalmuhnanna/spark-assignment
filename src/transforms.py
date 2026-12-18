"""Silver-layer cleaning, data-quality rules and violation parsing.
Shared by the full lakehouse build and by the incremental loader."""
from pyspark.sql import Window
from pyspark.sql import functions as F

VALID_RESULTS = ["Pass", "Pass w/ Conditions", "Fail", "No Entry", "Not Ready",
                 "Out of Business", "Business Not Located"]
# Outcomes where an actual inspection took place (used by KPIs).
INSPECTED_RESULTS = ["Pass", "Pass w/ Conditions", "Fail"]

VIOLATION_RE = r"^\s*(\d+)\.\s*(.*?)(?:\s+-\s+Comments:\s*(.*))?$"


def _clean_str(c):
    """trim + collapse inner whitespace; empty string -> NULL"""
    s = F.regexp_replace(F.trim(F.col(c)), r"\s+", " ")
    return F.when(s == "", None).otherwise(s)


def clean(df):
    """Bronze -> cleaned columns (before DQ split and dedup)."""
    str_cols = ["dba_name", "aka_name", "license_no", "facility_type", "risk", "address",
                "city", "state", "zip", "inspection_type", "results", "violations"]
    for c in str_cols:
        df = df.withColumn(c, _clean_str(c))

    city = F.upper(F.col("city"))
    df = (
        df
        .withColumn("inspection_date", F.to_date("inspection_date_raw", "MM/dd/yyyy"))
        .withColumn("inspection_year", F.year("inspection_date"))
        .withColumn("inspection_month", F.month("inspection_date"))
        .withColumn("dba_name", F.upper("dba_name"))
        .withColumn("aka_name", F.upper("aka_name"))
        .withColumn("address", F.upper("address"))
        # license: numeric id; "0" means unknown in this dataset
        .withColumn("license_no", F.col("license_no").cast("long"))
        .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))
        # facility type: normalise case so 'RESTAURANT' == 'Restaurant'
        .withColumn("facility_type", F.coalesce(F.initcap(F.lower("facility_type")), F.lit("Unknown")))
        # city: typos such as CHCAGO / CHICAGOCHICAGO / CHICAGOI -> CHICAGO
        .withColumn("city", F.when(city.startswith("CHICAGO") | (F.levenshtein(city, F.lit("CHICAGO")) <= 2),
                                   "CHICAGO").otherwise(city))
        .withColumn("state", F.coalesce(F.upper("state"), F.lit("IL")))
        .withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}"), F.substring("zip", 1, 5)))
        # risk: 'Risk 1 (High)' -> level 1 / 'High'; 'All' kept as level 0; missing -> Unknown
        .withColumn("risk_level",
                    F.when(F.col("risk").rlike(r"^Risk [123]"),
                           F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
                     .when(F.col("risk") == "All", F.lit(0)))
        .withColumn("risk", F.when(F.col("risk_level") == 1, "High")
                             .when(F.col("risk_level") == 2, "Medium")
                             .when(F.col("risk_level") == 3, "Low")
                             .when(F.col("risk_level") == 0, "All")
                             .otherwise("Unknown"))
        .withColumn("inspection_type", F.initcap(F.lower("inspection_type")))
        .withColumn("is_reinspection", F.coalesce(F.lower("inspection_type").contains("re-inspection"), F.lit(False)))
        .withColumn("violation_count",
                    F.when(F.col("violations").isNull(), 0)
                     .otherwise(F.size(F.split("violations", r"\s\|\s"))))
        .withColumn("is_fail", F.col("results") == "Fail")
        .withColumn("is_pass", F.col("results").isin("Pass", "Pass w/ Conditions"))
    )
    return df


def dq_flags(df):
    """Add an array column `dq_errors` with the name of every rule a row breaks."""
    rules = {
        "inspection_id_not_null": F.col("inspection_id").isNotNull(),
        "dba_name_not_null": F.col("dba_name").isNotNull(),
        "inspection_date_valid": F.col("inspection_date").isNotNull()
                                 & (F.col("inspection_date") >= F.lit("2010-01-01"))
                                 & (F.col("inspection_date") <= F.current_date()),
        "results_in_domain": F.col("results").isin(VALID_RESULTS),
        "lat_lon_in_chicago": F.col("latitude").isNull()
                              | (F.col("latitude").between(41.6, 42.1)
                                 & F.col("longitude").between(-88.0, -87.5)),
        # soft rules: reported in dq_results, record stays in Silver
        "zip_present": F.col("zip").isNotNull(),
        "facility_type_known": F.col("facility_type") != "Unknown",
        "risk_known": F.col("risk") != "Unknown",
        "license_present": F.col("license_no").isNotNull(),
        "lat_lon_present": F.col("latitude").isNotNull() & F.col("longitude").isNotNull(),
        # inconsistent record: a Fail must be backed by at least one violation
        "fail_has_violations": ~((F.col("results") == "Fail") & (F.col("violation_count") == 0)),
    }
    errs = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    return df.withColumn("dq_errors", F.filter(F.array(*errs), lambda x: x.isNotNull())), list(rules)


# Rules that send a record to quarantine. `zip_present` is a soft rule:
# it is reported, but the record stays usable in Silver.
HARD_RULES = ["inspection_id_not_null", "dba_name_not_null", "inspection_date_valid",
              "results_in_domain", "lat_lon_in_chicago"]


def split_valid_invalid(df):
    hard = F.array(*[F.lit(r) for r in HARD_RULES])
    is_bad = F.size(F.array_intersect("dq_errors", hard)) > 0
    return df.filter(~is_bad), df.filter(is_bad)


BUSINESS_KEY = ["license_no", "dba_name", "address", "inspection_date", "inspection_type",
                "results", "violations"]


def dedupe(df):
    """1) one row per inspection_id; 2) drop business duplicates: the same
    establishment, date, type, result and violations recorded under several ids
    (keep the smallest id). Returns (deduped_df, duplicates_df)."""
    w_id = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc())
    df = df.withColumn("_rn_id", F.row_number().over(w_id))
    w_bk = Window.partitionBy(*BUSINESS_KEY).orderBy("inspection_id")
    df = df.withColumn("_rn_bk", F.row_number().over(w_bk))
    keep = (F.col("_rn_id") == 1) & (F.col("_rn_bk") == 1)
    dups = df.filter(~keep).drop("_rn_id", "_rn_bk")
    return df.filter(keep).drop("_rn_id", "_rn_bk"), dups


SILVER_COLS = ["inspection_id", "dba_name", "aka_name", "license_no", "facility_type",
               "risk", "risk_level", "address", "city", "state", "zip", "inspection_date",
               "inspection_year", "inspection_month", "inspection_type", "is_reinspection",
               "results", "is_pass", "is_fail", "violations", "violation_count",
               "latitude", "longitude", "dq_errors", "_ingest_ts", "_batch_id"]


def parse_violations(silver_df):
    """One row per violation: number, title, inspector comment."""
    v = (silver_df.filter(F.col("violations").isNotNull())
         .select("inspection_id", "inspection_date", "inspection_year", "results", "facility_type",
                 "risk", F.posexplode(F.split("violations", r"\s\|\s")).alias("pos", "raw")))
    return (v.withColumn("violation_number", F.regexp_extract("raw", VIOLATION_RE, 1).cast("int"))
             .withColumn("violation_title", F.upper(F.trim(F.regexp_extract("raw", VIOLATION_RE, 2))))
             .withColumn("comments", F.regexp_extract("raw", VIOLATION_RE, 3))
             .withColumn("comments", F.when(F.col("comments") == "", None).otherwise(F.col("comments")))
             # The city switched to a new violation code list (1-63) on 2018-07-01.
             .withColumn("code_version", F.when(F.col("inspection_date") >= F.lit("2018-07-01"), "2018+")
                                         .otherwise("pre-2018"))
             .drop("raw"))
