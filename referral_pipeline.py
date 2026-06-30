"""
referral_pipeline.py
---------------------
Springer Capital - Data Engineer Take-Home Test

Builds a referral program report and flags potentially fraudulent referral
rewards using the business rules defined in the test specification.

High-level flow:
  1. Load all source CSVs.
  2. Clean data (typing, "null" string handling, deduplication).
  3. Convert all timestamps from UTC to local time.
  4. Join the seven source tables into a single referral_details report.
  5. Derive referral_source_category.
  6. Apply fraud-detection business logic -> is_business_logic_valid.
  7. Write the final report to /output/referral_report.csv

Run:
    python3 referral_pipeline.py
Environment variables:
    DATA_DIR    - folder containing the source CSVs (default: /data)
    OUTPUT_DIR  - folder to write the report to     (default: /output)
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

DATA_DIR = os.environ.get("DATA_DIR", "/data")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/output")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def build_spark():
    return (
        SparkSession.builder
        .appName("ReferralProgram-Pipeline")
        .master("local[*]")
        .getOrCreate()
    )


def read_csv(spark, filename):
    """Read a source CSV, treating the literal string 'null' as a real NULL."""
    path = os.path.join(DATA_DIR, filename)
    return (
        spark.read
        .option("header", True)
        .option("nullValue", "null")
        .option("inferSchema", True)
        .csv(path)
    )


def to_local_time(ts_col, tz_col):
    """Convert a UTC timestamp column to local time using a timezone column."""
    return F.from_utc_timestamp(F.col(ts_col), F.col(tz_col))


def initcap_safe(col):
    """Apply INITCAP, but leave NULLs as NULL (Spark's initcap already does this,
    this wrapper just documents the intent at call sites)."""
    return F.initcap(col)


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def main():
    spark = build_spark()
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # -----------------------------------------------------------------
    # 1. DATA LOADING
    # -----------------------------------------------------------------
    user_referrals = read_csv(spark, "user_referrals.csv")
    user_referral_logs = read_csv(spark, "user_referral_logs.csv")
    user_logs = read_csv(spark, "user_logs.csv")
    user_referral_statuses = read_csv(spark, "user_referral_statuses.csv")
    referral_rewards = read_csv(spark, "referral_rewards.csv")
    paid_transactions = read_csv(spark, "paid_transactions.csv")
    lead_logs = read_csv(spark, "lead_log.csv")

    # -----------------------------------------------------------------
    # 2. DATA CLEANING
    # -----------------------------------------------------------------
    # user_logs has exact duplicate rows for the same user_id (one row per
    # historical referral they appeared in) - dedupe down to one row/user.
    user_logs = user_logs.dropDuplicates(["user_id"])

    # referral_reward_id is read as a string because the column mixes
    # numeric ids with the literal "null" - cast cleanly to int.
    user_referrals = user_referrals.withColumn(
        "referral_reward_id", F.col("referral_reward_id").cast("int")
    )

    # reward_value looks like "10 days" - extract the numeric day count.
    referral_rewards = referral_rewards.withColumn(
        "num_reward_days", F.regexp_extract(F.col("reward_value"), r"(\d+)", 1).cast("int")
    )

    # Trim whitespace on all string columns across every source table.
    def trim_strings(df):
        for f in df.schema.fields:
            if f.dataType.simpleString() == "string":
                df = df.withColumn(f.name, F.trim(F.col(f.name)))
        return df

    user_referrals = trim_strings(user_referrals)
    user_referral_logs = trim_strings(user_referral_logs)
    user_logs = trim_strings(user_logs)
    user_referral_statuses = trim_strings(user_referral_statuses)
    referral_rewards = trim_strings(referral_rewards)
    paid_transactions = trim_strings(paid_transactions)
    lead_logs = trim_strings(lead_logs)

    # lead_logs can contain multiple rows for the same lead_id (the lead's
    # status changes over time, e.g. Fresh -> Warm -> Deal). For the referral
    # report we only need one row per lead, so keep the most recently created
    # entry to avoid fanning out the join later.
    lead_logs = (
        lead_logs
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("lead_id").orderBy(F.col("created_at").desc())
            ),
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # -----------------------------------------------------------------
    # 3. TIME ADJUSTMENT (UTC -> local time)
    # -----------------------------------------------------------------
    # Tables that carry their own timezone column convert directly.
    paid_transactions = paid_transactions.withColumn(
        "transaction_at_local", to_local_time("transaction_at", "timezone_transaction")
    )
    lead_logs = lead_logs.withColumn(
        "created_at_local", to_local_time("created_at", "timezone_location")
    )

    # user_referrals (referral_at, updated_at) and user_referral_logs
    # (created_at -> used as reward_granted_at) have NO timezone column of
    # their own. Per the instructions, we join to another table to obtain
    # one. We use the REFERRER's homeclub timezone (user_logs.timezone_homeclub),
    # since the referral action and the reward grant are both driven by the
    # referrer's account/club context. (Documented assumption - see README.)
    referrer_tz = user_logs.select(
        F.col("user_id").alias("referrer_id"),
        F.col("timezone_homeclub").alias("referrer_tz"),
    )

    user_referrals = (
        user_referrals
        .join(referrer_tz, on="referrer_id", how="left")
        # Fall back to Asia/Jakarta if a referrer (or their timezone) can't be
        # resolved, so no timestamp is left unconverted.
        .withColumn("referrer_tz", F.coalesce(F.col("referrer_tz"), F.lit("Asia/Jakarta")))
        .withColumn("referral_at_local", to_local_time("referral_at", "referrer_tz"))
        .withColumn("updated_at_local", to_local_time("updated_at", "referrer_tz"))
    )

    # -----------------------------------------------------------------
    # 4. JOIN TABLES
    # -----------------------------------------------------------------
    referrer_info = user_logs.select(
        F.col("user_id").alias("referrer_id"),
        F.col("name").alias("referrer_name"),
        F.col("phone_number").alias("referrer_phone_number"),
        F.col("homeclub").alias("referrer_homeclub"),
        F.col("membership_expired_date").alias("referrer_membership_expired_date"),
        F.col("is_deleted").alias("referrer_is_deleted"),
        F.col("timezone_homeclub").alias("referrer_tz_dedupe"),
    )

    status_info = user_referral_statuses.select(
        F.col("id").alias("user_referral_status_id"),
        F.col("description").alias("referral_status"),
    )

    reward_info = referral_rewards.select(
        F.col("id").alias("referral_reward_id"),
        F.col("reward_value"),
        F.col("num_reward_days"),
    )

    txn_info = paid_transactions.select(
        F.col("transaction_id"),
        F.col("transaction_status"),
        F.col("transaction_at_local").alias("transaction_at"),
        F.col("transaction_at").alias("transaction_at_raw"),
        F.col("transaction_location"),
        F.col("transaction_type"),
    )

    lead_info = lead_logs.select(
        F.col("lead_id"),
        F.col("source_category").alias("lead_source_category"),
    )

    # Reward-granted timestamp: latest log entry per referral where the
    # reward was actually granted.
    reward_granted = (
        user_referral_logs
        .filter(F.col("is_reward_granted") == True)  # noqa: E712
        .withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("user_referral_id").orderBy(F.col("created_at").desc())
            ),
        )
        .filter(F.col("rn") == 1)
        .select(
            F.col("user_referral_id").alias("referral_id"),
            F.col("created_at").alias("reward_granted_at_utc"),
            F.col("is_reward_granted"),
        )
    )

    # Does this referral have ANY granted-reward log entry at all (used by
    # business rule "the reward has been granted to the referee")?
    any_reward_granted = (
        user_referral_logs
        .groupBy(F.col("user_referral_id").alias("referral_id"))
        .agg(F.max(F.col("is_reward_granted").cast("int")).alias("max_granted_flag"))
        .withColumn("reward_granted_flag", F.col("max_granted_flag") == 1)
        .drop("max_granted_flag")
    )

    report = (
        user_referrals
        .join(referrer_info, on="referrer_id", how="left")
        .join(status_info, on="user_referral_status_id", how="left")
        .join(reward_info, on="referral_reward_id", how="left")
        .join(txn_info, on="transaction_id", how="left")
        .join(lead_info, F.col("referee_id") == F.col("lead_id"), how="left")
        .join(reward_granted, on="referral_id", how="left")
        .join(any_reward_granted, on="referral_id", how="left")
        # Localize the reward-granted timestamp using the same referrer tz.
        .withColumn(
            "reward_granted_at",
            F.from_utc_timestamp(F.col("reward_granted_at_utc"), F.col("referrer_tz")),
        )
    )

    # -----------------------------------------------------------------
    # 5. SOURCE CATEGORY DERIVATION
    # -----------------------------------------------------------------
    report = report.withColumn(
        "referral_source_category",
        F.when(F.col("referral_source") == "User Sign Up", F.lit("Online"))
         .when(F.col("referral_source") == "Draft Transaction", F.lit("Offline"))
         .when(F.col("referral_source") == "Lead", F.col("lead_source_category"))
         .otherwise(F.lit(None)),
    )

    # -----------------------------------------------------------------
    # 6. STRING ADJUSTMENT (INITCAP everywhere except club/location names)
    # -----------------------------------------------------------------
    report = (
        report
        .withColumn("referrer_name", initcap_safe(F.col("referrer_name")))
        .withColumn("referee_name", initcap_safe(F.col("referee_name")))
        .withColumn("referral_source", initcap_safe(F.col("referral_source")))
        .withColumn("referral_source_category", initcap_safe(F.col("referral_source_category")))
        .withColumn("referral_status", initcap_safe(F.col("referral_status")))
        .withColumn("transaction_status", initcap_safe(F.col("transaction_status")))
        .withColumn("transaction_type", initcap_safe(F.col("transaction_type")))
        # Club / location names are kept as-is (e.g. "BENHIL", "PERMATA HIJAU")
        # per the instruction "unless the club name".
    )

    # -----------------------------------------------------------------
    # 7. BUSINESS LOGIC - FRAUD DETECTION
    # -----------------------------------------------------------------
    has_reward_value = F.col("num_reward_days").isNotNull() & (F.col("num_reward_days") > 0)
    status_berhasil = F.col("referral_status") == "Berhasil"
    status_pending_or_failed = F.col("referral_status").isin("Menunggu", "Tidak Berhasil")
    has_transaction_id = F.col("transaction_id").isNotNull()
    txn_paid = F.col("transaction_status") == "Paid"
    txn_new = F.col("transaction_type") == "New"
    txn_after_referral = F.col("transaction_at_raw") > F.col("referral_at")
    txn_before_referral = F.col("transaction_at_raw") < F.col("referral_at")
    same_month = (
        F.date_format(F.col("transaction_at_raw"), "yyyy-MM")
        == F.date_format(F.col("referral_at"), "yyyy-MM")
    )
    membership_active = F.col("referrer_membership_expired_date") >= F.to_date(F.col("referral_at"))
    referrer_not_deleted = F.col("referrer_is_deleted") == False  # noqa: E712
    reward_granted_flag = F.coalesce(F.col("reward_granted_flag"), F.lit(False))

    condition_1_valid = (
        has_reward_value
        & status_berhasil
        & has_transaction_id
        & txn_paid
        & txn_new
        & txn_after_referral
        & same_month
        & membership_active
        & referrer_not_deleted
        & reward_granted_flag
    )

    condition_2_valid = status_pending_or_failed & (~has_reward_value)

    report = report.withColumn(
        "is_business_logic_valid",
        F.when(condition_1_valid | condition_2_valid, F.lit(True)).otherwise(F.lit(False)),
    )

    # -----------------------------------------------------------------
    # 8. HANDLE NULLS (no nulls should remain in the final report)
    # -----------------------------------------------------------------
    string_cols = [f.name for f in report.schema.fields if f.dataType.simpleString() == "string"]
    report = report.fillna("Unknown", subset=string_cols)
    report = report.fillna(0, subset=["num_reward_days"])

    # -----------------------------------------------------------------
    # 9. FINAL COLUMN SELECTION (matches the spec's required output schema)
    # -----------------------------------------------------------------
    final_report = (
        report
        .withColumn("referral_details_id", F.row_number().over(Window.orderBy("referral_at")))
        .select(
            "referral_details_id",
            "referral_id",
            "referral_source",
            "referral_source_category",
            F.col("referral_at_local").alias("referral_at"),
            "referrer_id",
            "referrer_name",
            "referrer_phone_number",
            "referrer_homeclub",
            "referee_id",
            "referee_name",
            "referee_phone",
            "referral_status",
            "num_reward_days",
            "transaction_id",
            "transaction_status",
            "transaction_at",
            "transaction_location",
            "transaction_type",
            F.col("updated_at_local").alias("updated_at"),
            "reward_granted_at",
            "is_business_logic_valid",
        )
        .orderBy("referral_details_id")
    )

    row_count = final_report.count()
    print(f"Final report row count: {row_count}")

    # -----------------------------------------------------------------
    # 10. OUTPUT
    # -----------------------------------------------------------------
    out_path = os.path.join(OUTPUT_DIR, "referral_report.csv")
    import pandas as pd
    final_report.toPandas().to_csv(out_path, index=False)
    print(f"Report written to: {out_path}")

    final_report.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
