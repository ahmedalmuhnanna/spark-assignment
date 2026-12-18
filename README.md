# Chicago Food Inspections – Spark Lakehouse Pipeline

Big Data Engineering with Apache Spark. The full write-up with all evidence is in
[`report/REPORT.pdf`](report/REPORT.pdf) (same content as [`report/REPORT.md`](report/REPORT.md)).

```
CSV (raw) ──► Parquet (partitioned by year) ──► Bronze Delta ──► Silver Delta ──► Gold Delta
                                                                  │
                                              quarantine + dq_results (invalid / duplicate rows)
```

## Repository layout

| Path | What it does |
|---|---|
| `src/common.py` | Paths, Spark + Delta session, **explicit CSV schema**, timing helpers |
| `src/transforms.py` | Silver cleaning, data-quality rules, de-duplication, violation parsing |
| `src/s1_csv_to_parquet.py` | Section 2 – CSV → Parquet, CSV vs Parquet queries, compression codecs |
| `src/s2_lakehouse.py` | Section 3 – Bronze / Silver / Gold, DQ, APPEND / MERGE / time travel / schema evolution / constraints / history |
| `src/s3_analysis.py` | Section 4 – KPIs, outcome analysis, violation patterns, charts |
| `src/s4_incremental_optimization.py` | Section 5 – 3 date batches, idempotent reruns, 4 optimization experiments with `explain("formatted")` |
| `run_all.sh` | Downloads the data (if missing) and runs all steps, saving console output |
| `report/outputs/*.txt` | Captured output of every step (evidence for the report) |
| `report/figures/*.png` | Charts produced by `s3_analysis.py` |

The dataset and all generated Parquet / Delta files live under `data/`, which is git-ignored.

## Requirements

* Java 17 (Spark 4.0 needs Java 17 or 21)
* Python 3.10+ (tested with 3.12)
* `pyspark==4.0.1` and `delta-spark==4.0.1` (these two versions must match; see `requirements.txt`)

Tested on macOS (Apple M2, 8 cores, 16 GB RAM), Spark `local[*]`, driver memory 6 GB.

## Run

```bash
# 1. Java 17 (Homebrew example)
brew install openjdk@17
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home

# 2. Python environment
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Everything (≈4 minutes on the machine above)
./run_all.sh
```

Each step can also be run on its own from `src/`, in order, e.g. `cd src && ../.venv/bin/python s2_lakehouse.py`.
The first Spark start downloads the Delta Lake jars from Maven Central (internet required once).

## Dataset

City of Chicago – Food Inspections (`4ijn-s7e5`), full dataset, downloaded
**2026-12-18 01:37 UTC** from
`https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD`.
320,014 rows, inspection dates **2010-01-04 → 2026-12-16**, 341.6 MB.
