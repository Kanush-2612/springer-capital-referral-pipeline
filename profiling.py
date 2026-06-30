"""
profiling.py
------------
Data Profiling script for the Referral Program source tables.

For every table in /data, this script computes, per column:
  - data type (as inferred by Spark)
  - row count
  - null count / percentage populated
  - distinct value count
  - min / max value (for numeric & date-like columns)
  - max actual string length (for string columns)

Output: a single CSV (and printed summary) saved to /output/data_profiling_report.csv
This satisfies the "Data Profiling" requirement of the take-home test.
"""

import os
import glob
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = os.environ.get("DATA_DIR", "/data")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")


def build_spark():
    return (
        SparkSession.builder
        .appName("ReferralProgram-DataProfiling")
        .master("local[*]")
        .getOrCreate()
    )


def profile_table(spark, table_name, path):
    """Profile a single CSV file and return a list of row dicts (one per column)."""
    df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    total_rows = df.count()
    rows = []

    for field in df.schema.fields:
        col_name = field.name
        dtype = field.dataType.simpleString()

        null_count = df.filter(
            F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == "null") | (F.trim(F.col(col_name).cast("string")) == "")
        ).count()

        distinct_count = df.select(col_name).distinct().count()
        pct_populated = round(((total_rows - null_count) / total_rows) * 100, 2) if total_rows else 0.0

        # min/max - works for numeric, date, and string (lexicographic) columns.
        # Cast to string first so timestamp/date values display cleanly instead of
        # as raw Java Calendar objects when collected to the driver.
        try:
            agg = df.agg(
                F.min(F.col(col_name).cast("string")).alias("mn"),
                F.max(F.col(col_name).cast("string")).alias("mx"),
            ).collect()[0]
            min_val, max_val = agg["mn"], agg["mx"]
        except Exception:
            min_val, max_val = None, None

        # max actual string length (only meaningful for string-like columns)
        if dtype == "string":
            max_len_row = df.agg(F.max(F.length(F.col(col_name))).alias("ml")).collect()[0]
            max_len = max_len_row["ml"]
        else:
            max_len = "Not a string"

        rows.append({
            "table_name": table_name,
            "column_name": col_name,
            "data_type": dtype,
            "row_count": total_rows,
            "null_count": null_count,
            "percentage_populated": pct_populated,
            "distinct_value_count": distinct_count,
            "min_value": min_val,
            "max_value": max_val,
            "max_actual_length": max_len,
        })

    return rows


def main():
    spark = build_spark()
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    csv_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.csv")))
    all_rows = []

    for path in csv_files:
        table_name = os.path.splitext(os.path.basename(path))[0]
        print(f"Profiling table: {table_name}")
        all_rows.extend(profile_table(spark, table_name, path))

    col_order = [
        "table_name", "column_name", "data_type", "row_count", "null_count",
        "percentage_populated", "distinct_value_count", "min_value", "max_value",
        "max_actual_length",
    ]
    profile_df = spark.createDataFrame(all_rows).select(*col_order)
    out_path = os.path.join(OUTPUT_DIR, "data_profiling_report.csv")

    # Collect to driver and write with pandas to guarantee a single, clean CSV
    # with a stable column order (small summary table, safe to collect).
    import pandas as pd
    pdf = profile_df.toPandas()
    pdf.to_csv(out_path, index=False)

    print(f"\nData profiling report written to: {out_path}")
    profile_df.show(50, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
