#!/usr/bin/env bash
# Runs the whole pipeline end to end and saves every console output under report/outputs/.
set -euo pipefail
cd "$(dirname "$0")"
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home}"
PY=.venv/bin/python
mkdir -p data/raw report/outputs report/figures

if [ ! -f data/raw/food_inspections.csv ]; then
  echo "Downloading dataset..."
  date -u +%Y-%m-%dT%H:%M:%SZ > data/raw/DOWNLOAD_DATE.txt
  curl -sSL -o data/raw/food_inspections.csv \
    "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
fi

cd src
for step in s1_csv_to_parquet s2_lakehouse s3_analysis s4_incremental_optimization; do
  echo ">> $step"
  ../$PY $step.py > ../report/outputs/$step.txt 2> ../report/outputs/$step.stderr.log
done
echo "done - outputs in report/outputs, charts in report/figures"
