# NYC yellow taxi pipeline

Python and DuckDB. Bronze (raw files) -> silver and quarantine -> gold.

## Run on Windows

Needs Python 3.10 or newer from python.org and an internet connection. No VM or Docker.

Everything at once (Command Prompt or PowerShell, in the project folder):

    .\run.bat

Or step by step:

    py -m venv .venv
    .venv\Scripts\activate.bat
    python -m pip install -r requirements.txt
    python -m pytest -q
    python pipeline.py --month 2024-02
    python pipeline.py --month 2024-03
    python answers.py

In PowerShell use `.venv\Scripts\Activate.ps1`. If scripts are blocked, use `run.bat`.

## Layers

| Layer | Where |
|---|---|
| Bronze | `data/bronze/` (files exactly as downloaded) |
| Silver | `silver_trips`, `quarantine_trips` (with `reason`), `silver_weather` |
| Gold | `gold_daily_zone`, `gold_hourly` (all hours, including hours with no trips) |

Tables are in `data/warehouse.duckdb`. `answers.py` also exports both gold tables to `output/`.

A re-run replaces only that month's rows, inside a transaction. Downloads are reused unless
`--refresh` is given, so results do not change if a source file changes.

## Quality checks

| Check | Level |
|---|---|
| Required columns exist | Critical |
| Bronze rows = silver + quarantine | Critical |
| At most 20% of rows quarantined | Critical |
| Every day of the month has trips | Critical |
| Every real hour of the month has weather | Critical |
| Gold trips and revenue equal silver (rolled back on failure) | Critical |
| Exact duplicates, unknown pickup zones, unmatched negative rows | Warning |

A critical failure prints the check, the place and the row count, exits with code 1 and leaves
gold as it was. Silver and quarantine are kept for investigation, so after a failure they can be
newer than gold.

## Assumptions

- **Refund:** a negative row with the same vendor, pickup and drop-off time, pickup and drop-off
  zone, and absolute fare and total as a positive row. Matching is one-to-one. Refunds split
  across two monthly files are not matched.
- Each rejected row gets one reason, the first that applies. A refunded row is reported as a
  refund even if it also breaks another rule.
- 6 hours, 100 miles and fare 0 are allowed (inclusive limits).
- Rows missing a value needed by a rule are quarantined.
- Exact duplicate positive rows are kept and reported, because no business rule removes them.
- Unknown pickup zones are kept, because the trip and the money are real.
- Weather is requested in UTC and converted to New York time.
- Open-Meteo precipitation is the total for the *preceding* hour, so rain for 15:00-16:00 is the
  value stamped 16:00. Temperature is the reading at the start of the hour.
- A pickup in the hour skipped by daylight saving (10 March, 02:00) is quarantined.
- Durations use local clock time, so a trip crossing the clock change is off by one hour.
- Rainy means at least 1 mm in the hour, dry means 0 mm; hours in between are left out.
- Money is stored as DECIMAL so totals are identical on every run.

## Answers

<!-- answers:start -->
### 1. Valid trips and revenue

| month | valid trips | revenue (USD) |
|---|---|---|
| 2024-02 | 2871560 | 78242594.18 |
| 2024-03 | 3403458 | 94841301.78 |

### 2. Top 5 pickup zones, February 2024

| zone | borough | valid trips |
|---|---|---|
| Midtown Center | Manhattan | 141922 |
| Upper East Side South | Manhattan | 136801 |
| Upper East Side North | Manhattan | 130059 |
| JFK Airport | Queens | 117588 |
| Midtown East | Manhattan | 102271 |

### 3. 23 March 2024, 15:00-16:00 New York time

7131 valid trips started; 8.4 mm of precipitation fell.

### 4. Rainy and dry hours, both months

| hours | number of hours | average valid trips per hour |
|---|---|---|
| dry (0 mm) | 1227 | 4300.0 |
| rainy (>= 1 mm) | 77 | 5184.4 |

Compared with dry hours in the same month, weekday and hour of day, the 77 matched rainy hours had 11.5% more trips (a negative value means fewer).

This does **not** show that rain changes demand. The data are observational, two months give few rainy hours, rainy hours cluster in a few storms, and time of day, weekday and holidays also move demand. Completed trips also depend on taxi supply, so they are not the same as demand.

### 5. February quarantine by reason

| reason | rows |
|---|---|
| distance_not_positive | 61733 |
| refund_reversal | 31183 |
| refunded_original | 31183 |
| total_not_positive | 4641 |
| fare_negative | 4616 |
| duration_over_6h | 1726 |
| dropoff_not_after_pickup | 801 |
| distance_over_100 | 68 |
| pickup_outside_month | 15 |
| **total** | 135966 |
<!-- answers:end -->

