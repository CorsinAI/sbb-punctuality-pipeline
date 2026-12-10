# Backlog / Project Plan

Each task shows who did the main part: **CH** = Corsin Hidber, **SR** = Sven Rudbog,
**Both** = shared. Names follow the Git commits where they show one main author. Open tasks
have an empty box.

## Milestone: Week 3 pitch

- [x] Define problem, user, and use case — Both
- [x] Identify and document data source — Both
- [x] Draft architecture v0.1 — Both
- [x] Set up repository skeleton and documentation — Both

## Milestone: Midterm (repo due Thu 22 Oct 2026, 15:30)

Local pipeline: ingestion → PostgreSQL, Docker Compose, orchestrator with
reruns and backfills, one transformation.

- [x] Measure raw data volume (daily file size, row count) — SR
- [x] Define the stop list (`BPUIC` values) for Central Switzerland routes — CH
- [x] Choose the orchestrator (Airflow / Dagster / Prefect / cron) — CH
- [x] Write daily ingestion script: download, validate, filter by stop list — CH
- [x] Set up local landing folder structure — CH
- [x] Set up PostgreSQL schema (staging, fact and mart; dimensions moved to the final milestone) — CH
- [x] Write loader: raw filtered CSV → PostgreSQL — CH
- [x] Implement idempotent reruns (replace-day-on-rerun logic) — CH
- [x] Implement backfill for the source's ~7-week window — CH
- [ ] Implement backfill from monthly archives — CH (not done, see README, *Known limitations*)
- [x] Write one transformation: `fact_stop_event` → `mart_punctuality` — Both
- [x] Write Docker Compose setup (PostgreSQL + orchestrator) — Both
- [x] Write initial data-quality checks (e.g. null timestamps, duplicate journeys) — SR
  (finished in the final milestone)
- [x] Update README "Setup" section with run instructions — Both
- [x] Update docs with measured volume and finalised schema — Both

## Milestone: Final (repo due Thu 10 Dec 2026, 20:00)

Cloud path: Terraform for GCS + BigQuery, cloud ingestion, BigQuery models
with partitioning and clustering, data-quality checks.

- [x] Write Terraform for GCS bucket (data lake) — SR
- [x] Write Terraform for BigQuery dataset — Both
- [x] Stream raw files from the source directly to GCS — CH
- [x] Build staging, fact, dimensions and mart in BigQuery from the data lake — CH
- [x] Partition `fact_stop_event` by operating day in BigQuery — SR
- [x] Cluster tables by stop/line where useful — SR
- [x] Migrate/extend orchestrator to the cloud path — CH
- [x] Extend data-quality checks (e.g. schema checks, delay outlier checks) — Both
- [ ] Verify SLA: yesterday's data queryable by 08:00 — Both (a run takes up to 8 minutes, so a
  06:00 start leaves enough time; a scheduled 06:00 run has not been observed yet)
- [x] Alert when a task fails for good — CH
- [x] Final README and documentation pass — Both
