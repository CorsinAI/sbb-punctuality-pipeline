# Use Case

## Problem

Public-transport timetables promise a schedule, but not every connection
keeps it equally well. Some stops, lines, or hours of day are systematically
more prone to delays or cancellations than others. Commuters currently have
no easy way to see this — they only see today's live status, not the
historical reliability of a connection.

## User

The direct user of this data product is an **analyst** (e.g. a transport
planner or a data-savvy commuter) who queries curated tables to produce
answers and reports for **commuters in Central Switzerland**, in particular
HSLU students and staff travelling routes such as Sursee–Lucerne,
Zug–Lucerne, or Olten–Lucerne.

## Questions the data product answers

1. Which connections (stop pairs / lines) are most punctual, and which are
   least punctual?
2. For a given route, which departure time is statistically the most
   reliable choice?
3. At which stops and which hours of the day do delays and cancellations
   cluster?
4. How does punctuality trend over time (week over week, month over month)?

## Data product

An analyst works with these BigQuery tables (all tables: [README](../README.md)):

| Table | One row = |
|---|---|
| `mart_punctuality` | one stop × line × hour × operating day, aggregated |
| `fact_stop_event` | one journey × stop × operating day |
| `dim_stop` | one stop, with its route corridor |
| `dim_line` | one operator + product + line |
| `dim_date` | one calendar day |

`mart_punctuality` is the main table. For each stop, line, hour and day it holds the number
of trips, the share on time, the average delay and the number of cancellations. A p90 delay
was planned but is not included; it can be calculated from `fact_stop_event`.

## Example query (in plain words)

"For the stop Lucerne, on weekday mornings between 07:00 and 09:00, over the
last 4 weeks, list each line ordered by percentage of on-time arrivals,
showing average delay and number of cancellations." — this would be a
straightforward `SELECT ... FROM mart_punctuality WHERE ... GROUP BY ...`
against the mart table, requiring no joins back to the raw data.
