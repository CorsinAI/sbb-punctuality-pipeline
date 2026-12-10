# Data Source: "Ist-Daten" (opentransportdata.swiss)

## Provenance

"Ist-Daten" (actual data) is the realised (as opposed to scheduled)
arrival/departure data for public transport in Switzerland, published by
[opentransportdata.swiss](https://opentransportdata.swiss), the Swiss open
mobility data platform operated on behalf of the Swiss federal government.
It covers train, bus, tram, and boat services nationwide.

## Access method

- **Daily files**: one CSV per operating day, published for the *previous* day. Our
  pipelines find the download address through the CKAN API, which needs a free API token
  (`CKAN_API_TOKEN` in `.env`).
- **Archive**: monthly ZIP files back to 2016 at
  [archive.opentransportdata.swiss](https://archive.opentransportdata.swiss). Our pipelines
  do not load them.

## Format

- Delimited text (CSV) per operating day.
- One row = one journey at one stop on one operating day.
- Monthly archives bundle the daily CSVs into a single ZIP.

## Update frequency

- Daily: the file for operating day *D* becomes available on day *D+1*.
- This drives our SLA target: yesterday's data should be queryable by 08:00.

## History

The source offers monthly archives back to **2016**. Our pipelines do not use them: they
load the daily files, which are available for about 7 weeks.

## Schema (raw fields we use)

All fields arrive as text. The type is the one in the BigQuery fact table; PostgreSQL uses
`TIMESTAMP` without a time zone instead of `DATETIME`.

| Column               | Meaning                                                        | Type           |
|----------------------|-----------------------------------------------------------------|----------------|
| `BETRIEBSTAG`        | Operating day of the journey                                    | DATE           |
| `FAHRT_BEZEICHNER`   | Unique journey identifier                                        | STRING         |
| `BETREIBER_ABK`      | Operator abbreviation (e.g. SBB, VBL)                            | STRING         |
| `PRODUKT_ID`         | Transport mode (train, bus, tram, boat)                          | STRING         |
| `LINIEN_TEXT`        | Line label as shown to passengers                                | STRING         |
| `BPUIC`               | Stop identifier (Swiss stop UIC number)                          | STRING/INTEGER |
| `SLOID`              | Stop-location identifier (platform-level)                        | STRING         |
| `HALTESTELLEN_NAME`  | Stop name                                                        | STRING         |
| `ANKUNFTSZEIT`       | Scheduled arrival time                                           | DATETIME       |
| `AN_PROGNOSE`        | Predicted/actual arrival time                                    | DATETIME       |
| `AN_PROGNOSE_STATUS` | Status/quality of the arrival prediction                         | STRING         |
| `ABFAHRTSZEIT`       | Scheduled departure time                                         | DATETIME       |
| `AB_PROGNOSE`        | Predicted/actual departure time                                  | DATETIME       |
| `AB_PROGNOSE_STATUS` | Status/quality of the departure prediction                       | STRING         |
| `FAELLT_AUS_TF`      | Whether the journey was cancelled (boolean flag)                 | BOOLEAN        |
| `ZUSATZFAHRT_TF`     | Whether this was an additional (unscheduled) journey             | BOOLEAN        |
| `DURCHFAHRT_TF`      | Whether the vehicle passed through without stopping              | BOOLEAN        |

Derived metric: `arrival_delay = AN_PROGNOSE - ANKUNFTSZEIT` (seconds).
"On time" is defined as `arrival_delay < 3 minutes`, following the SBB
definition.

### Prediction status

`AN_PROGNOSE` is only a real measurement when `AN_PROGNOSE_STATUS = 'REAL'`.
Distribution in `fact_stop_event` in BigQuery (17 days, 23 November to 9 December 2026):

| `AN_PROGNOSE_STATUS` | Share | Avg. delay | Meaning |
|---|---|---|---|
| `REAL` | 78.8 % | 60 s | Measured actual time |
| NULL | 17.6 % | – | No arrival: the train starts at this stop |
| `UNBEKANNT` | 2.7 % | – | Unknown, no actual time |
| `PROGNOSE` | 0.9 % | 121 s | Forecast that was never confirmed |

**Decision:** delays and `is_on_time` are computed only for `REAL` times
(arrival and departure separately). `PROGNOSE` rows stay in the fact table
with their timestamps and status, but have NULL delays, so they do not count
towards punctuality. Including them would mix forecasts with measurements:
their average "delay" is more than twice the measured one. The DQ check
`measured_arrival_pct` warns if fewer than 85 % of non-cancelled arrivals are
measured (currently ~99 %), because the punctuality figures would then rest
on a shrinking, possibly biased subset.

## Volume

- Daily file size: ~620–670 MB on weekdays, ~545 MB on Saturdays
- Daily row count: ~2.5 million rows (first measured on five files with 12.5 million rows)
- Row count after filtering to our 25 stops: ~5,000 rows per day (~0.2 % of the file)

In the local path, filtering during ingestion therefore keeps only a small fraction of each
file, so PostgreSQL stores far less data than the raw CSV contains. In the cloud path the full
file stays in the data lake and the filter runs in BigQuery.

## Data-quality risks and mitigations

| Risk | Mitigation |
|------|------------|
| Huge volume, mostly irrelevant stops/lines for our use case | Keep the raw daily file untouched in the data lake as the source of truth; filter to a defined stop list by `BPUIC` when building the staging table; process and partition one operating day at a time. |
| Late or missing daily file (source publishes after our expected time, or not at all) | The ingestion task retries 3 times. After the last attempt the run fails, and a message goes to `ALERT_WEBHOOK_URL` if one is set. Missed dates can be backfilled within ~7 weeks. A file that is already in the lake unchanged is not transferred again. |
| Malformed lines (wrong field count, seen in the 2026-10-12 file) | They are counted and saved to `quarantine/` (bucket in the cloud path, `data/` in the local path) and not loaded; the share is checked by `bad_line_pct` (warn > 0 %, fail > 0.1 %). See `architecture.md`, *Data quality*. |
| Incomplete or wrong data after loading (missing stops, duplicates, implausible delays, volume drops) | Row-level and reconciliation checks in `dq_fact` / `dq_mart`; results in the table `dq_check_result`. |
| Prediction status fields (`AN_PROGNOSE_STATUS`, `AB_PROGNOSE_STATUS`) may indicate unreliable or missing predictions | Delays and on-time flag only from `REAL` (measured) times; see *Prediction status*. |

## Licence

Use of this data is governed by the opentransportdata.swiss terms of use:
<https://opentransportdata.swiss/en/terms-of-use/> (read on 10 December 2026; the German
version is binding). What matters for us:

- **Citation (5.1):** name opentransportdata.swiss as the source. The README does this.
- **Own name (5.3):** processed data and analyses are published under the name of the data
  user, which is our team.
- **No guarantee (7):** the source does not promise that the data is complete or correct.
