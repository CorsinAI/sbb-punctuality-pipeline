# TODOs before Week 3 pitch / midterm

- [x] Replace `[Name 1]`, `[Name 2]`, `Team [XX]` with real names everywhere (README.md, docs/backlog.md)
- [x] docs/data_source.md: measure actual daily file size, row count, and post-filter row count
- [ ] docs/data_source.md: decide handling of `AN_PROGNOSE_STATUS` / `AB_PROGNOSE_STATUS` values (final milestone)
- [ ] docs/data_source.md: confirm attribution requirements from the opentransportdata.swiss terms of use (final milestone)
- [x] docs/architecture.md: pick the orchestrator (Airflow / Dagster / Prefect / cron) and record why
- [x] docs/architecture.md: define the actual stop list (`BPUIC` values) for Central Switzerland routes (`seeds/stops_central_ch.csv`)
- [ ] docs/architecture.md: BigQuery partitioning/clustering strategy (final milestone)
- [x] README.md: fill in the Setup section once ingestion + Docker Compose exist (midterm)
