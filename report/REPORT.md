# Chicago Food Inspections: Spark Lakehouse Pipeline — Report

Every number below comes from the captured console output in `report/outputs/` (file and section
are cited for each result). Re-running `./run_all.sh` regenerates all of it. Timings are wall-clock
medians on one laptop (Apple M2, 8 cores, 16 GB RAM, Spark 4.0.1 `local[*]`, Delta Lake 4.0.1), so
absolute values will differ on other machines; the ratios are what matter.

---

## 1. Dataset

| Item | Value |
|---|---|
| Source | City of Chicago – Food Inspections (`4ijn-s7e5`) |
| Download | `export.csv?accessType=DOWNLOAD`, **2026-12-18 01:37:52 UTC** (`data/raw/DOWNLOAD_DATE.txt`) |
| Scope | **Full dataset**, no sub-setting |
| Rows / size | **320,014 rows**, 341.6 MB CSV |
| Date range | **2010-01-04 → 2026-12-16** |

Quick profile of the raw file (`s2_lakehouse.txt`, *SILVER profiling*): 88 rows without risk, 5,368
without facility type, 43 without ZIP, 1,069 without coordinates, 90,510 with no violations text,
530 distinct facility-type spellings and city variants such as `Chicago`, `chicago`, `CCHICAGO`,
`CHICAGOCHICAGO`, `CHICAGO.`.

---

## 2. CSV to Parquet and query comparison  (`src/s1_csv_to_parquet.py`, `outputs/s1_csv_to_parquet.txt`)

### 2.1 Explicit schema
The CSV is read with a hand-written `StructType` (`src/common.py → RAW_SCHEMA`), never with `inferSchema`:

```python
StructField("Inspection ID", IntegerType()), StructField("License #", StringType()),
StructField("Inspection Date", StringType()),   # parsed later with to_date(..., "MM/dd/yyyy")
StructField("Latitude", DoubleType()), StructField("Longitude", DoubleType()), ...
```
The date stays a string in the raw layer and is parsed with an explicit format, so a malformed date
becomes `NULL` (caught by the DQ rules) instead of failing the job. Columns are renamed to snake_case.

### 2.2 Partitioning strategy
Parquet is partitioned by **`inspection_year`** → 17 folders (`inspection_year=2010` … `=2026`),
~15–23k rows each. Year is the most common filter in the analysis and in the incremental loads, and
its low cardinality avoids the small-files problem that partitioning by day or ZIP would cause.

### 2.3 Three equivalent queries on CSV and Parquet (median of 3 runs after 1 warm-up)

| Query | CSV (s) | Parquet snappy (s) | Speed-up |
|---|---:|---:|---:|
| Q1 results distribution (full scan, 1 column) | 0.24 | 0.08 | **3.2×** |
| Q2 fail rate by risk in 2024 (year filter) | 0.29 | 0.07 | **4.3×** |
| Q3 top 10 facility types 2020-2026 + avg #violations | 0.46 | 0.19 | **2.4×** |

### 2.4 Why — query plans (Q2, `explain("formatted")`)
```
CSV:     (1) Scan csv      Batched: false
         ReadSchema: struct<Risk:string,Inspection Date:string,Results:string>
         (2) Filter  year(cast(gettimestamp(Inspection Date, MM/dd/yyyy ...)) = 2024)
Parquet: (1) Scan parquet  Batched: true
         PartitionFilters: [isnotnull(inspection_year), (inspection_year = 2024)]
         ReadSchema: struct<risk:string,results:string>
```
* CSV must read and tokenise **every line** of the 342 MB file and parse each date to evaluate the
  filter; it is row-based and not vectorised (`Batched: false`).
* Parquet reads only the 2 needed columns (columnar projection), decodes them vectorised
  (`Batched: true`) and, through `PartitionFilters`, opens only the `inspection_year=2024` folder.
  Q2 benefits most (4.3×) because it gets both column pruning and partition pruning. Q3 gains less
  because it reads the long `violations` text column, which is the bulk of the data.

### 2.5 Storage size and compression codecs

| Format | Size | % of CSV | Write (s) | Q1 full scan (s) | Q2 (s) |
|---|---:|---:|---:|---:|---:|
| CSV (raw) | 341.6 MB | 100 % | – | 0.24 | 0.29 |
| Parquet **snappy** (default) | 110.2 MB | 32.2 % | 1.9 | 0.06 | 0.06 |
| Parquet **gzip** | 64.3 MB | 18.8 % | 2.1 | 0.06 | 0.05 |
| Parquet **zstd** | **57.9 MB** | **17.0 %** | 1.1 | 0.06 | 0.05 |
| Parquet uncompressed | 295.2 MB | 86.4 % | 1.0 | 0.06 | 0.05 |

* Even uncompressed Parquet is smaller than CSV thanks to dictionary / RLE encoding of repetitive
  columns (results, risk, city, facility type).
* **zstd** gives the smallest files (−47 % vs snappy, −83 % vs CSV) at no measurable query cost on
  this data size, so it is the best choice for cold/archival storage. snappy stays Spark's default
  because it decompresses with the least CPU, which matters on larger, CPU-bound clusters.
* At ~100 MB the query time is dominated by Spark job overhead, so the codecs read at the same speed.

---

## 3. Lakehouse pipeline and Delta Lake  (`src/s2_lakehouse.py`, `src/transforms.py`, `outputs/s2_lakehouse.txt`)

```
CSV ─► Parquet ─► bronze_inspections ─► silver_inspections ─► gold_* (6 tables)
                                    ├─► silver_violations (1 row per violation)
                                    ├─► silver_quarantine (invalid + duplicate rows, with reason)
                                    └─► dq_results (one row per rule per run, appended)
```

### 3.1 Bronze
The Parquet data as-is plus lineage columns `_ingest_ts`, `_source`, `_batch_id`; Delta, partitioned
by `inspection_year`. **320,014 rows.**

### 3.2 Silver: cleaning (`transforms.clean`)
| Problem | Fix |
|---|---|
| Extra / inner whitespace, empty strings | `trim`, collapse spaces, `''` → `NULL` |
| Date as `MM/dd/yyyy` text | `to_date`, plus `inspection_year`, `inspection_month` |
| 530 facility-type spellings (`RESTAURANT`/`Restaurant`) | case-normalised (`initcap`) → 474; missing → `Unknown` |
| City typos (`CCHICAGO`, `CHICAGOCHICAGO`, `chicago`…) | starts-with / Levenshtein ≤ 2 → `CHICAGO` |
| `Risk 1 (High)` text | `risk_level` (int 0-3) + `risk` (High/Medium/Low/All/Unknown) |
| `License #` text, `0` = unknown | cast to `long`, `0` → `NULL` |
| ZIP | first 5 digits only |
| Violations blob | `violation_count` + parsed table (below) |
| Derived flags | `is_pass`, `is_fail`, `is_reinspection` |

**Violations parsing** — each `|`-separated item is split with
`^\s*(\d+)\.\s*(.*?)(?:\s+-\s+Comments:\s*(.*))?$` into number, title and inspector comment, one row
per violation: **1,034,607 rows, 0 unparsed**. A `code_version` column marks the city's switch to a new
63-item violation list on 2018-07-01, so violation numbers are only compared within one code list.

### 3.3 Silver: data quality and de-duplication
Every row gets an array `dq_errors` with the names of the rules it breaks. *Hard* rules send the row to
`silver_quarantine`; *soft* rules are only reported. Results are appended to the `dq_results` Delta table
(so each run is kept):

| Rule | Type | Failed rows | % |
|---|---|---:|---:|
| inspection_id_not_null | hard | 0 | 0 |
| dba_name_not_null | hard | 0 | 0 |
| inspection_date_valid (2010-01-01 … today) | hard | 0 | 0 |
| results_in_domain | hard | 0 | 0 |
| lat_lon_in_chicago (41.6–42.1, −88.0–−87.5) | hard | 0 | 0 |
| **duplicate_record** | hard | **397** | 0.124 |
| facility_type_known | soft | 5,368 | 1.677 |
| fail_has_violations (inconsistent: Fail with no violation) | soft | 3,673 | 1.148 |
| lat_lon_present | soft | 1,069 | 0.334 |
| license_present | soft | 864 | 0.270 |
| risk_known | soft | 88 | 0.027 |
| zip_present | soft | 43 | 0.013 |

De-duplication (`transforms.dedupe`): one row per `inspection_id`, then business duplicates — the same
license, name, address, date, type, result and violations stored under several ids (e.g. 5 identical
`SPORTS SERVICE SOLDIER FIELD` inspections on 2011-05-23) — keep the smallest id.
**Bronze 320,014 → Silver 319,617 + 397 quarantined** (sample rows with their reason are in the output).
The raw file is clean on the hard rules; the rules still run every time and protect the incremental loads.

### 3.4 Gold
| Table | Grain / purpose |
|---|---|
| `gold_outcomes_by_month` | year × month × result → counts (time analysis) |
| `gold_outcomes_by_risk` | risk → inspections, passes, fails, fail rate |
| `gold_outcomes_by_facility` | facility type → fail rate, avg violations |
| `gold_outcomes_by_zip` | ZIP → fail rate, centroid lat/lon (location analysis) |
| `gold_violation_stats` | code version × violation number → occurrences, in failed inspections |
| `gold_kpis_by_year` | year → pass rate, fail rate, avg violations, re-inspection pass rate |

### 3.5 Delta Lake operations (table `delta_ops_demo`, 2025 Silver rows)

| Version | Operation | Evidence |
|---|---|---|
| 0 | CREATE (Jan–Jun 2025) | 9,923 rows |
| 1 | **APPEND** (Jul–Dec 2025) | 19,201 rows |
| 2 | **MERGE** upsert: 5 corrected results + 3 new 2026 ids | history: `numTargetRowsUpdated=5`, `numTargetRowsInserted=3`; 19,204 rows |
| 3 | **Schema evolution**: append with new column `inspector_note` | without `mergeSchema` → `AnalysisException … A schema mismatch detected`; with `mergeSchema=true` the column is added, 19,208 rows, 9 columns |
| 4 | **Constraint** `CHECK (risk_level IS NULL OR risk_level BETWEEN 0 AND 3)` | |
| 5 | **Constraint** `CHECK (results IN (...7 valid values...))` | a row with `risk_level = 7` is rejected: `DeltaInvariantViolationException [DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint valid_risk_level … violated` |

```python
dt.alias("t").merge(updates.alias("u"), "t.inspection_id = u.inspection_id") \
  .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
extra.write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO)
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_risk_level CHECK (...)")
```

**History** — `DESCRIBE HISTORY` lists all six versions with operation, parameters and metrics (full
table in the output). **Time travel**:
`versionAsOf 0 → 9,923 rows`, `1 → 19,201`, `2 → 19,204`, `3 → 19,208 rows / 9 columns`;
inspection 2609906 is `Fail` at version 1 and `Pass w/ Conditions` after the MERGE;
`timestampAsOf` the v1 commit time returns 19,201 rows; SQL `VERSION AS OF 0` returns 9,923.

Note found while building it: a first version of the constraint, `risk_level BETWEEN 0 AND 3`, was
refused by Delta because 6 existing rows have `risk_level = NULL` (risk unknown) and a CHECK that
evaluates to NULL counts as a violation. The rule was made explicit about NULL.

---

## 4. Analysis and KPIs  (`src/s3_analysis.py`, `outputs/s3_analysis.txt`, `figures/`)

KPIs count only records where an inspection happened (Pass, Pass w/ Conditions, Fail: **274,394**);
`Out of Business`, `No Entry`, `Not Ready` and `Business Not Located` are visits without an outcome.

### 4.1 KPIs
| # | KPI | Value |
|---|---|---:|
| 1 | Pass rate (Pass + Pass w/ Conditions) | **77.55 %** |
| 2 | Fail rate | **22.45 %** |
| 3 | Average violations per inspection | **3.75** |
| 4 | Re-inspection pass rate | **90.23 %** |
| 5 | High-risk establishment fail rate | **21.85 %** |
| 6 | Median days from a failed inspection to the next inspection (same license) | **7 days** (88.3 % of those pass) |
| 7 | Repeat-failure rate: establishments with ≥ 2 fails among those with ≥ 1 | **50.87 %** of 26,017 |

Per-year values are in `gold_kpis_by_year` (output section *KPIs per year*).

### 4.2 Outcomes by time, risk, facility type and location
* **Time** (`fig_outcomes_by_year.png`): fail rate is fairly stable, 19.6 % (2013) – 26.0 % (2010).
  The big change is inside "pass": *Pass w/ Conditions* jumps from 11.6 % (2017) to 34.7 % (2018) and
  49.3 % (2019), then falls back to ~14 % — this matches the new food code / violation list of July 2018.
  Seasonality is mild: fail rate peaks in August (23.98 %) and is lowest in December (20.0 %).
* **Risk** (`fig_fail_rate_by_risk.png`): High 21.85 %, Medium 22.57 %, **Low 29.05 %**.
* **Facility type** (top 10 by volume, `fig_fail_rate_by_facility.png`): Mobile Food Preparer 27.81 %,
  Grocery Store 26.10 %, Long Term Care 24.73 %, Bakery 24.60 % … Children's Services Facility 18.14 %.
* **Inspection type**: Complaint 35.23 % and License 33.90 % fail, routine Canvass 22.66 %, while all
  re-inspections fail ≤ 11.5 %.
* **Location** (`fig_fail_rate_by_zip_map.png`, ZIPs with ≥ 1,000 inspections): highest fail rates in
  60619 (29.71 %), 60628 (28.36 %), 60620 (28.24 %) on the South Side; lowest in 60666 – O'Hare airport
  (12.51 %), 60606 (14.18 %) and 60601 (15.09 %) in the Loop.

### 4.3 Violations and failure patterns (code list since 2018-07-01)
Most frequent (`fig_top_violations.png`): #55 Physical facilities installed, maintained & clean (87,135),
#47 Food & non-food contact surfaces cleanable (40,087), #49 Non-food/food contact surfaces clean (31,650),
#10 Handwashing sinks (29,112), #51 Plumbing (29,086).

Most associated with failure (fail rate when present ÷ base fail rate 22.75 %):

| # | Violation | Fail rate when present | Lift |
|---|---|---:|---:|
| 60 | Previous core violation corrected | 76.1 % | 3.34 |
| 48 | Warewashing facilities | 68.7 % | 3.02 |
| 38 | Insects, rodents & animals not present | 68.4 % | 3.01 |
| 54 | Garbage & refuse properly disposed | 62.3 % | 2.74 |
| 52 | Sewage & waste water | 57.3 % | 2.52 |

Failed inspections average **6.25** violations (median 6) vs **2.39** for passes (median 2).

### 4.4 Charts

![Inspection outcomes by year](figures/fig_outcomes_by_year.png)

![Fail rate by risk](figures/fig_fail_rate_by_risk.png)

![Fail rate by facility type](figures/fig_fail_rate_by_facility.png)

![Top 10 violations](figures/fig_top_violations.png)

![Fail rate by ZIP](figures/fig_fail_rate_by_zip_map.png)

### 4.5 Findings
1. **The most frequent violations are not the ones that fail you.** #55 (facility maintenance) is
   by far the most common, but only 32.5 % of inspections with it fail. Pests (#38), warewashing (#48) and
   an un-corrected previous violation (#60) triple the chance of failing (lift ≥ 3). Pests alone appear in
   16,460 failed inspections since 2018.
2. **Risk category does not predict failure — it is the reverse.** Low-risk places fail more (29.05 %)
   than High-risk ones (21.85 %). Risk drives *how often* a place is inspected, not how well it does;
   High-risk places are inspected more, so problems are found and corrected sooner.
3. **Why the inspector came matters more than what the place is.** Complaint (35.2 %) and License
   (33.9 %) inspections fail ~1.5× more than routine Canvass ones (22.7 %), and failures are quickly
   followed up: median 7 days to the next visit, 88 % of which pass. Still, half of the establishments
   that ever failed (50.9 %) fail again later.
4. **Location gap:** South-Side ZIPs fail at about twice the rate of the Loop and O'Hare
   (29.7 % vs 12.5–15 %).
5. **Policy change visible in data:** the July 2018 code change moved a third of all passes into
   *Pass w/ Conditions* for two years without changing the fail rate.

---

## 5. Incremental processing and optimization  (`src/s4_incremental_optimization.py`, `outputs/s4_incremental_optimization.txt`)

### 5.1 Batches and idempotency
Selected range **2024-01-01 → 2026-12-16**, three date batches: `b1_2024`, `b2_2025`, `b3_2026`.
Each batch reads only its partitions, runs the same Silver logic (clean → DQ → dedupe), and adds a
`_row_hash` (SHA-256 of the business columns).

* **Initial load** (b1): plain Delta write.
* **Incremental** (b2, b3): left-anti join on `(inspection_id, _row_hash)` keeps only new or changed
  rows, then `MERGE` on `inspection_id` (+ `inspection_year` for partition pruning):
  `whenMatchedUpdateAll(t._row_hash <> s._row_hash)`, `whenNotMatchedInsertAll()`.
* Every run is logged to the `inc_batch_log` Delta table.

| batch | operation | rows read | inserted | updated | table rows | Delta version |
|---|---|---:|---:|---:|---:|---:|
| b1_2024 | INITIAL LOAD | 19,228 | 19,226 | 0 | 19,226 | 0 |
| b2_2025 | MERGE | 19,205 | 19,201 | 0 | 38,427 | 1 |
| b3_2026 | MERGE | 15,666 | 15,663 | 0 | 54,090 | 2 |
| **b2_2025 rerun** | nothing new | 19,205 | **0** | **0** | **54,090** | 2 |
| **b3_2026 rerun** | nothing new | 15,666 | **0** | **0** | **54,090** | 2 |

After the reruns: 54,090 rows, **0 duplicate inspection_ids**, and no new table version. (A first
version that ran MERGE directly also inserted nothing on rerun, but `DESCRIBE HISTORY` showed it still
rewrote ~19k rows of files; the anti-join pre-filter removed that wasted I/O.) The differences between
rows read and inserted are the business duplicates sent to `inc_quarantine`.

### 5.2 Optimization experiments (median, `explain("formatted")` for every before/after in the output)

| Technique | Before (s) | After (s) | Speed-up |
|---|---:|---:|---:|
| 1. Partition pruning | 0.250 | 0.123 | **2.0×** |
| 2. Caching a reused intermediate result | 10.780 | 0.187 | **57.8×** |
| 3. Broadcast join | 0.445 | 0.277 | **1.6×** |
| 4. Repartition before a partitioned write | 0.321 | 0.067 | **4.8×** |

**1. Partition pruning** — same 2025 question on the year-partitioned Parquet. *Before*: the filter is
`year(to_date(inspection_date_raw)) = 2025`, which Spark cannot map to the partition column, so all
24 files (110.2 MB) are listed and read. *After*: `inspection_year = 2025` →
`PartitionFilters: [isnotnull(inspection_year), (inspection_year = 2025)]`, **1 file (6.2 MB)**. For
comparison, the unpartitioned (flat) copy with the same column filter only gets
`PushedFilters: [EqualTo(inspection_year,2025)]` (row-group skipping by min/max) and took 0.132 s.

**2. Caching** — the regex-heavy `clean()` + `parse_violations()` result (1M rows) is used by three
queries. Without cache each action recomputes it from Parquet (10.8 s for the three); after
`.cache()` + one materialising `count()` the plan reads `InMemoryTableScan` / `InMemoryRelation` and
the same three queries take 0.19 s. Caching only pays off when a result is reused and fits in memory;
it is released with `unpersist()`.

**3. Broadcast join** — 1,034,607 violation facts joined with the 110-row violation dimension.
With auto-broadcast disabled Spark plans `SortMergeJoin` with an `Exchange hashpartitioning` + `Sort`
on **both** sides (the 1M-row side is shuffled). With `F.broadcast(dim)` the plan is
`BroadcastHashJoin BuildRight`: the small table is sent once to every executor and the big side is
not shuffled. (By default Spark/AQE would broadcast this 110-row table automatically; the experiment
forces the "before" plan to show the cost.) An earlier attempt broadcasting a 320k-row table was slightly
*slower*, which shows broadcast is only a win when one side is really small.

**4. Repartitioning (small-files problem)** — writing a 64-partition DataFrame with
`partitionBy("inspection_year")` creates up to 64 files per year: **1,088 files / 132.6 MB**.
`repartition("inspection_year")` first gives exactly **17 files / 109.5 MB** (better compression of
larger files), and a full aggregation over the result is 4.8× faster because there are far fewer files
to open and tasks to schedule.

**Overall:** on a dataset of this size the biggest wins come from avoiding repeated work (caching) and
avoiding I/O (columnar format, partition pruning, fewer files); shuffle avoidance (broadcast) gives a
smaller, but consistent, improvement.

---

## 6. Reproducibility
* Code, configuration (`requirements.txt`, `run_all.sh`, Spark settings in `src/common.py`) and run
  instructions (`README.md`) are in the repository. The dataset and all Parquet / Delta output are in
  `data/`, which is git-ignored.
* `report/outputs/*.txt` hold the full console output of the final run, including all schemas, table
  outputs, DQ tables, `DESCRIBE HISTORY`, and `explain("formatted")` plans referred to above.
