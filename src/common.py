"""Shared configuration: paths, Spark session, explicit schema, timing helpers."""
import os
import statistics
import sys
import time
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
RAW_CSV = DATA / "raw" / "food_inspections.csv"
PARQUET = DATA / "parquet"
LAKE = DATA / "lakehouse"
OUTPUTS = ROOT / "report" / "outputs"
FIGURES = ROOT / "report" / "figures"

BRONZE = str(LAKE / "bronze_inspections")
SILVER = str(LAKE / "silver_inspections")
SILVER_VIOL = str(LAKE / "silver_violations")
QUARANTINE = str(LAKE / "silver_quarantine")
DQ_RESULTS = str(LAKE / "dq_results")
GOLD = LAKE / "gold"

# Explicit schema for the raw CSV (column order = file header order).
# Dates are kept as strings in the raw layer and parsed with an explicit
# format, so malformed dates become NULL instead of failing the load.
RAW_SCHEMA = StructType([
    StructField("Inspection ID", IntegerType(), True),
    StructField("DBA Name", StringType(), True),
    StructField("AKA Name", StringType(), True),
    StructField("License #", StringType(), True),
    StructField("Facility Type", StringType(), True),
    StructField("Risk", StringType(), True),
    StructField("Address", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Zip", StringType(), True),
    StructField("Inspection Date", StringType(), True),
    StructField("Inspection Type", StringType(), True),
    StructField("Results", StringType(), True),
    StructField("Violations", StringType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("Location", StringType(), True),
])

SNAKE = {
    "Inspection ID": "inspection_id", "DBA Name": "dba_name", "AKA Name": "aka_name",
    "License #": "license_no", "Facility Type": "facility_type", "Risk": "risk",
    "Address": "address", "City": "city", "State": "state", "Zip": "zip",
    "Inspection Date": "inspection_date_raw", "Inspection Type": "inspection_type",
    "Results": "results", "Violations": "violations", "Latitude": "latitude",
    "Longitude": "longitude", "Location": "location",
}


def get_spark(app: str) -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault(
        "JAVA_HOME", "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home")
    builder = (
        SparkSession.builder.appName(app).master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_raw_csv(spark):
    df = (spark.read.option("header", True).option("quote", '"').option("escape", '"')
          .option("mode", "PERMISSIVE").schema(RAW_SCHEMA).csv(str(RAW_CSV)))
    for old, new in SNAKE.items():
        df = df.withColumnRenamed(old, new)
    return df


def dir_size(path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            if not f.startswith(".") and not f.endswith(".crc"):
                total += os.path.getsize(os.path.join(root, f))
    return total


def mb(n_bytes: int) -> str:
    return f"{n_bytes / 1024 / 1024:,.1f} MB"


def time_it(fn, runs: int = 3, warmup: bool = True):
    """Return (median_seconds, all_runs). One untimed warm-up run first so the
    JVM/JIT and OS file cache are in the same state for every variant."""
    if warmup:
        fn()
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), times


def header(title: str):
    print("\n" + "=" * 90 + f"\n{title}\n" + "=" * 90, flush=True)
