# On Time? — Swiss Public Transport Punctuality Pipeline

**Team [XX]** — [Name 1], [Name 2]
Module: DENG HS26, HSLU

**Status: Week 3 – planning**

## Overview

"On Time?" is a batch data pipeline that turns Switzerland's public-transport
"Ist-Daten" (actual arrival/departure data) into curated tables an analyst can
query to answer punctuality questions for commuters in Central Switzerland.

## Problem and user

Commuters travelling into Lucerne (e.g. from Sursee, Zug, or Olten) want to
know which connections are actually reliable, not just which ones are
scheduled fastest. The direct user of this data product is an **analyst**
who queries curated tables and answers questions such as:

- Which departure time gives the most reliable connection on a given route?
- At which stops and hours do delays and cancellations cluster?
- How is punctuality trending over time?

See [docs/use_case.md](docs/use_case.md) for the full problem statement,
target questions, and expected data product.

## Data source

We use the "Ist-Daten" (actual data) feed published by
[opentransportdata.swiss](https://opentransportdata.swiss), which covers all
Swiss public transport (train, bus, tram, boat) as one CSV per operating day,
with monthly archives back to 2016. Full details — schema, access method,
volume, licence, and data-quality risks — are in
[docs/data_source.md](docs/data_source.md).

## Architecture v0.1

The pipeline moves data through five stages — Generation, Ingestion,
Storage, Transformation, Serving — coordinated by an orchestrator, with a
local path for the midterm and a cloud path for the final. See
[docs/architecture.md](docs/architecture.md) for the diagram and design
decisions.

## Repo structure

```
.
├── README.md
├── docs/
│   ├── use_case.md          # problem, user, questions, data product
│   ├── data_source.md       # provenance, schema, volume, licence
│   ├── architecture.md      # architecture v0.1 diagram + decisions
│   └── backlog.md           # milestone plan with owners
├── src/
│   ├── ingestion/           # (midterm) daily batch ingestion scripts
│   └── transform/           # (midterm/final) transformation logic
├── sql/                     # DDL and transformation SQL
├── orchestration/           # orchestrator config/DAGs (tool TBD)
├── infra/
│   └── terraform/           # (final) GCS + BigQuery infrastructure
├── tests/                   # data-quality and pipeline tests
├── data/                    # local landing folder (git-ignored, not versioned)
└── .env.example             # placeholder environment variables
```

## Team and roles

| Person   | Leads                          |
|----------|---------------------------------|
| [Name 1] | Ingestion, orchestration        |
| [Name 2] | Storage, data modelling         |

Terraform, data-quality checks, and this README are shared responsibilities.
We review each other's pull requests before merging.

## Setup

TODO — setup instructions (Docker Compose, environment variables, local run)
will be added for the midterm milestone once ingestion and storage are
implemented.
