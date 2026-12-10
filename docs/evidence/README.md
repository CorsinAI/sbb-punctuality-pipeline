# Evidence of the cloud runs (10 December 2026)

| File | Shows |
|---|---|
| `01_backfill_3_days.txt` | Backfill of 7 to 9 December: 27 of 27 tasks succeeded |
| `02_safe_rerun.txt` | A full rerun of 9 December changes neither counts nor content |
| `03_bigquery_state.txt` | State after the first three days: files in the lake, tables, rows per day, all quality-check results |
| `04_bytes_scanned.txt` | Data read by the same question on the fact table and on the raw files |
| `05_failure_behaviour.txt` | Wrong bucket name, recovery, and a day without a file (run by hand) |
| `06_airflow_grid.png` | Airflow: the first three backfill runs and one test run, all tasks green |
| `07_bigquery_tables.png` | BigQuery console: the 9 tables of the dataset |
| `08_automatic_retry.txt` | A task killed on purpose: Airflow repeats it, the result is identical |
| `09_backfill_2_weeks.txt` | Backfill of 23 November to 6 December: 126 of 126 tasks succeeded |

In the Airflow picture, the test run (right) shows a duration of 8.5 hours. That is not
its run time: `airflow dags test` counts from the scheduled time (06:00), not from the
actual start. The backfill runs took 1 to 8 minutes.
