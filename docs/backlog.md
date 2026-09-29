# Backlog / Project Plan

Tasks are tagged with an owner: **N1** = [Name 1], **N2** = [Name 2],
**Both** = shared.

## Milestone: Week 3 pitch

- [x] Define problem, user, and use case — Both
- [x] Identify and document data source — Both
- [x] Draft architecture v0.1 — Both
- [x] Set up repository skeleton and documentation — Both

## Milestone: Midterm (repo due Thu 22 Oct 2026, 15:30)

Local pipeline: ingestion → PostgreSQL, Docker Compose, orchestrator with
reruns and backfills, one transformation.

- [ ] Measure raw data volume (daily file size, row count) — N2
- [ ] Define the stop list (`BPUIC` values) for Central Switzerland routes — Both
- [ ] Choose the orchestrator (Airflow / Dagster / Prefect / cron) — N1
- [ ] Write daily ingestion script: download, validate, filter by stop list — N1
- [ ] Set up local landing folder structure — N1
- [ ] Set up PostgreSQL schema (DDL for `fact_stop_event`, `dim_stop`, `dim_line`) — N2
- [ ] Write loader: raw filtered CSV → PostgreSQL — N2
- [ ] Implement idempotent reruns (replace-day-on-rerun logic) — N1
- [ ] Implement backfill from monthly archives — N1
- [ ] Write one transformation: `fact_stop_event` → `mart_punctuality` — N2
- [ ] Write Docker Compose setup (PostgreSQL + orchestrator) — Both
- [ ] Write initial data-quality checks (e.g. null timestamps, duplicate journeys) — Both
- [ ] Update README "Setup" section with run instructions — Both
- [ ] Update docs with measured volume and finalised schema — Both

## Milestone: Final (repo due Thu 10 Dec 2026, 20:00)

Cloud path: Terraform for GCS + BigQuery, cloud ingestion, BigQuery models
with partitioning and clustering, data-quality checks.

- [ ] Write Terraform for GCS bucket (data lake) — Both
- [ ] Write Terraform for BigQuery dataset — Both
- [ ] Adapt ingestion to write raw files to GCS — N1
- [ ] Adapt loader to write curated tables to BigQuery — N2
- [ ] Partition `fact_stop_event` by operating day in BigQuery — N2
- [ ] Cluster tables by stop/line where useful — N2
- [ ] Migrate/extend orchestrator to the cloud path — N1
- [ ] Extend data-quality checks (e.g. schema checks, delay outlier checks) — Both
- [ ] Verify SLA: yesterday's data queryable by 08:00 — Both
- [ ] Final README and documentation pass — Both
