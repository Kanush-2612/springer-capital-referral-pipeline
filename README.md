# Springer Capital - Referral Program Data Pipeline

A PySpark pipeline that profiles the referral program's source data, builds a
unified referral report, and flags referrals whose rewards look fraudulent or
inconsistent with the expected business rules.

## What's in this repo

| File | Purpose |
|---|---|
| `profiling.py` | Profiles every source CSV (row count, null count, distinct count, min/max, max string length). Outputs `data_profiling_report.csv`. |
| `referral_pipeline.py` | Main pipeline: loads, cleans, joins, derives fraud flag, writes `referral_report.csv`. |
| `Dockerfile` | Containerizes both scripts. |
| `requirements.txt` | Python dependencies. |
| `docs/data_dictionary.xlsx` | Business-user-friendly description of every output column. |
| `data/` | Source CSVs (mount your own at runtime; not shipped in the image). |
| `output/` | Where reports are written. |

## Source tables expected in `data/`

`user_referrals.csv`, `user_referral_logs.csv`, `user_logs.csv`,
`user_referral_statuses.csv`, `referral_rewards.csv`, `paid_transactions.csv`,
`lead_log.csv`

---

## Running locally (without Docker)

```bash
pip install -r requirements.txt

# Data profiling
DATA_DIR=./data OUTPUT_DIR=./output python3 profiling.py

# Main referral report + fraud detection
DATA_DIR=./data OUTPUT_DIR=./output python3 referral_pipeline.py
```

Outputs land in `./output/data_profiling_report.csv` and
`./output/referral_report.csv`.

---

## Running with Docker

**1. Build the image:**
```bash
docker build -t referral-pipeline .
```

**2. Run it, mounting your local data and output folders:**
```bash
docker run --rm \
  -v $(pwd)/data:/data \
  -v $(pwd)/output:/output \
  referral-pipeline
```

This runs `profiling.py` followed by `referral_pipeline.py` inside the
container. Because `/output` is bind-mounted to your host machine, the
generated reports (`data_profiling_report.csv` and `referral_report.csv`)
appear directly in your local `./output` folder — the report is stored
outside the container, as required.

To run only one of the two scripts:
```bash
docker run --rm -v $(pwd)/data:/data -v $(pwd)/output:/output \
  referral-pipeline python3 profiling.py

docker run --rm -v $(pwd)/data:/data -v $(pwd)/output:/output \
  referral-pipeline python3 referral_pipeline.py
```

---

## Key engineering decisions & assumptions

These are documented here because they involve judgment calls the source
spec left open:

1. **Timezone resolution for tables with no timezone column.**
   `user_referrals` (`referral_at`, `updated_at`) and `user_referral_logs`
   (`created_at`, used as `reward_granted_at`) carry no timezone of their
   own. Per the instructions, these are joined to another table to obtain
   one — we use the **referrer's home club timezone**
   (`user_logs.timezone_homeclub`), since the referral action and reward
   grant are driven by the referrer's account/club context. If a referrer
   can't be resolved, we default to `Asia/Jakarta` (the dominant timezone
   in this dataset) so no timestamp is left unconverted.

2. **`lead_log` deduplication.** A single `lead_id` can appear multiple
   times in `lead_log.csv` as the lead's status changes (e.g.
   Fresh → Warm → Deal). We keep only the most recent entry per lead before
   joining, otherwise the join fans out and inflates the referral report
   beyond one row per referral.

3. **`user_logs` deduplication.** `user_logs.csv` contains exact duplicate
   rows for the same `user_id`. We dedupe to one row per user before
   joining.

4. **`referee_id`/`referee_name` only meaningfully populated for Lead
   referrals**, per the ERD note in the source spec ("Only join to leads if
   referral_source is Lead, otherwise use referee_name and referee_phone").
   We pass these columns through as-is from `user_referrals` and only join
   to `lead_log` (for `referral_source_category`) when `referee_id` matches
   a `lead_id`.

5. **Membership-active check** (business rule "the referrer's membership
   has not expired") is evaluated as
   `referrer_membership_expired_date >= referral_at` — i.e. the membership
   was still active on the date the referral was created.

6. **Null handling.** After all business-logic flags are computed (which
   need to distinguish "null" from "0"/"false"), remaining nulls in the
   final report are filled: string columns → `"Unknown"`,
   `num_reward_days` → `0`. This satisfies the "no nulls in the final
   output" requirement while keeping the underlying fraud logic correct
   (a null reward value is not the same as a $0 reward, but a missing
   referrer name should still display as something readable).

## Finding: no referral in this dataset has a fully verified reward grant

While building the fraud logic, we found that **none of the
`user_referral_logs` entries matching an actual `referral_id` have
`is_reward_granted = True`** — even for referrals with status `Berhasil`
and a matching `PAID` transaction. This means every "successful" referral
with a reward currently fails the full valid-reward chain (specifically,
condition: *"the reward has been granted to the referee"*), and is flagged
`is_business_logic_valid = FALSE`. This is worth a manual review with the
business team — it could indicate a reward-granting step that's silently
failing in production, or a logging gap in `user_referral_logs`.

## Cloud storage note

This pipeline currently writes only to local disk (`/output`). If you later
extend it to upload reports to cloud storage (S3/GCS/Azure Blob), **do not
hardcode credentials in the script.** Instead:
- Use environment variables injected at container runtime
  (`docker run -e AWS_ACCESS_KEY_ID=... -e AWS_SECRET_ACCESS_KEY=...`), or
- Mount a credentials file as a Docker volume and point the relevant SDK at
  it, or
- Use an IAM role / workload identity if running on AWS/GCP infrastructure,
  which requires no static credentials at all.
