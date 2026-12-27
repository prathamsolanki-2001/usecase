"""NYC yellow taxi pipeline: bronze (raw files) -> silver + quarantine -> gold (DuckDB)."""
import argparse
import calendar
import json
import sys
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

TRIPS_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
WEATHER_URL = (
    "https://archive-api.open-meteo.com/v1/archive?latitude=40.7128&longitude=-74.006"
    "&start_date={start}&end_date={end}&hourly=precipitation,temperature_2m&timezone=GMT"
)
NY = ZoneInfo("America/New_York")
MAX_QUARANTINE_RATIO = 0.20

# Raw column -> silver type. Money is DECIMAL so that sums are identical on every run.
COLUMNS = {
    "VendorID": "INTEGER",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "PULocationID": "INTEGER",
    "DOLocationID": "INTEGER",
    "trip_distance": "DOUBLE",
    "fare_amount": "DECIMAL(12,2)",
    "total_amount": "DECIMAL(12,2)",
}


class CheckFailed(Exception):
    def __init__(self, check, where, rows, detail):
        super().__init__(f"CRITICAL CHECK FAILED: {check} | where: {where} | "
                         f"affected rows: {rows} | {detail}")


def month_bounds(month):
    first = datetime.strptime(month, "%Y-%m").date()
    nxt = first + timedelta(days=calendar.monthrange(first.year, first.month)[1])
    return first, nxt


def fetch(url, dest, refresh=False):
    """Download once. A temp file means an interrupted download is never used."""
    if dest.exists() and not refresh:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    print(f"Downloading {url}")
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request, timeout=300) as response, open(tmp, "wb") as out:
        while chunk := response.read(1 << 20):
            out.write(chunk)
    tmp.replace(dest)
    return dest


def fetch_bronze(month, data_dir, refresh=False):
    first, nxt = month_bounds(month)
    bronze = data_dir / "bronze"
    # One day of padding each side so UTC -> New York conversion covers the whole month.
    weather_url = WEATHER_URL.format(start=first - timedelta(days=1), end=nxt)
    return (
        fetch(TRIPS_URL.format(month=month), bronze / f"yellow_tripdata_{month}.parquet", refresh),
        fetch(ZONES_URL, bronze / "taxi_zone_lookup.csv", refresh),
        fetch(weather_url, bronze / f"weather_{month}.json", refresh),
    )


def create_tables(con):
    cols = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
    con.execute(f"CREATE TABLE IF NOT EXISTS silver_trips (month VARCHAR, {cols})")
    con.execute(f"CREATE TABLE IF NOT EXISTS quarantine_trips (month VARCHAR, {cols}, reason VARCHAR)")
    con.execute("""CREATE TABLE IF NOT EXISTS silver_weather (
        month VARCHAR, local_hour TIMESTAMP, precipitation_mm DOUBLE, temperature_c DOUBLE)""")
    con.execute("""CREATE TABLE IF NOT EXISTS zones (
        location_id INTEGER, borough VARCHAR, zone VARCHAR)""")
    con.execute("""CREATE TABLE IF NOT EXISTS gold_daily_zone (
        month VARCHAR, trip_date DATE, pu_location_id INTEGER, borough VARCHAR, zone VARCHAR,
        trips BIGINT, revenue DECIMAL(18,2))""")
    con.execute("""CREATE TABLE IF NOT EXISTS gold_hourly (
        month VARCHAR, pickup_hour TIMESTAMP, trips BIGINT, revenue DECIMAL(18,2),
        precipitation_mm DOUBLE, temperature_c DOUBLE)""")


def weather_rows(path, month):
    """Return (month, New York hour, rain during that hour, temperature at its start).

    Open-Meteo stamps precipitation at the END of the hour it was measured over,
    so rain for 15:00-16:00 is the value stamped 16:00.
    """
    hourly = json.loads(Path(path).read_text(encoding="utf-8"))["hourly"]
    stamps = [datetime.fromisoformat(t).replace(tzinfo=timezone.utc) for t in hourly["time"]]
    rain = dict(zip(stamps, hourly["precipitation"]))
    rows = []
    for stamp, temp in zip(stamps, hourly["temperature_2m"]):
        local = stamp.astimezone(NY).replace(tzinfo=None)
        if local.strftime("%Y-%m") == month:
            rows.append((month, local, rain.get(stamp + timedelta(hours=1)), temp))
    return rows


def load_silver(con, month, trips_path, zones_path, weather_path):
    first, nxt = month_bounds(month)
    source = "read_parquet('%s')" % Path(trips_path).as_posix().replace("'", "''")
    present = {r[0].lower() for r in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()}
    missing = [c for c in COLUMNS if c.lower() not in present]
    if missing:
        raise CheckFailed("required_columns", f"bronze {month}", "all", f"missing: {missing}")

    # Every clock hour that really existed in New York this month (DST skips one in March).
    start, end = (datetime.combine(d, datetime.min.time(), NY).astimezone(timezone.utc)
                  for d in (first, nxt))
    con.execute("CREATE OR REPLACE TEMP TABLE grid (local_hour TIMESTAMP)")
    con.executemany("INSERT INTO grid VALUES (?)", [
        (datetime.fromtimestamp(t, NY).replace(tzinfo=None),)
        for t in range(int(start.timestamp()), int(end.timestamp()), 3600)])

    select = ", ".join(f"CAST({n} AS {t}) AS {n}" for n, t in COLUMNS.items())
    con.execute(f"CREATE OR REPLACE TEMP TABLE raw AS SELECT {select} FROM {source}")

    # A refund is a negative row mirroring a positive row. Pair them one-to-one, so two
    # identical originals with one reversal lose only one original.
    key = ("VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, "
           "DOLocationID, abs(total_amount), abs(fare_amount)")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE numbered AS
        SELECT *, row_number() OVER (ORDER BY {', '.join(COLUMNS)}) AS rid FROM raw""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE paired AS
        WITH ranked AS (
            SELECT rid, sign(total_amount) AS s, VendorID, tpep_pickup_datetime,
                   tpep_dropoff_datetime, PULocationID, DOLocationID,
                   abs(total_amount) AS at, abs(fare_amount) AS af,
                   row_number() OVER (PARTITION BY {key}, sign(total_amount) ORDER BY rid) AS n
            FROM numbered WHERE total_amount <> 0)
        SELECT p.rid AS original_rid, m.rid AS reversal_rid
        FROM ranked p JOIN ranked m
          ON p.s = 1 AND m.s = -1 AND p.n = m.n
         AND p.VendorID IS NOT DISTINCT FROM m.VendorID
         AND p.tpep_pickup_datetime = m.tpep_pickup_datetime
         AND p.tpep_dropoff_datetime = m.tpep_dropoff_datetime
         AND p.PULocationID = m.PULocationID AND p.DOLocationID = m.DOLocationID
         AND p.at = m.at AND p.af IS NOT DISTINCT FROM m.af""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE classified AS
        SELECT *, CASE
            WHEN tpep_pickup_datetime IS NULL OR tpep_dropoff_datetime IS NULL
                 OR PULocationID IS NULL OR trip_distance IS NULL
                 OR total_amount IS NULL OR fare_amount IS NULL THEN 'missing_value'
            WHEN tpep_pickup_datetime < TIMESTAMP '{first}'
                 OR tpep_pickup_datetime >= TIMESTAMP '{nxt}' THEN 'pickup_outside_month'
            WHEN date_trunc('hour', tpep_pickup_datetime) NOT IN
                 (SELECT local_hour FROM grid) THEN 'nonexistent_local_time'
            WHEN rid IN (SELECT original_rid FROM paired) THEN 'refunded_original'
            WHEN rid IN (SELECT reversal_rid FROM paired) THEN 'refund_reversal'
            WHEN tpep_dropoff_datetime <= tpep_pickup_datetime THEN 'dropoff_not_after_pickup'
            WHEN tpep_dropoff_datetime - tpep_pickup_datetime > INTERVAL 6 HOUR THEN 'duration_over_6h'
            WHEN trip_distance <= 0 THEN 'distance_not_positive'
            WHEN trip_distance > 100 THEN 'distance_over_100'
            WHEN total_amount <= 0 THEN 'total_not_positive'
            WHEN fare_amount < 0 THEN 'fare_negative'
        END AS reason
        FROM numbered""")

    cols = ", ".join(COLUMNS)
    for table in ("silver_trips", "quarantine_trips", "silver_weather"):
        con.execute(f"DELETE FROM {table} WHERE month = ?", [month])
    con.execute(f"INSERT INTO silver_trips SELECT ?, {cols} FROM classified WHERE reason IS NULL", [month])
    con.execute(f"INSERT INTO quarantine_trips SELECT ?, {cols}, reason FROM classified "
                "WHERE reason IS NOT NULL", [month])
    con.executemany("INSERT INTO silver_weather VALUES (?, ?, ?, ?)", weather_rows(weather_path, month))
    con.execute("DELETE FROM zones")
    con.execute("INSERT INTO zones SELECT LocationID, Borough, Zone FROM read_csv(?, header=true)",
                [Path(zones_path).as_posix()])


def one(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()[0]


def check_silver(con, month):
    """Critical checks raise. Warnings only print."""
    silver = one(con, "SELECT count(*) FROM silver_trips WHERE month = ?", [month])
    rejected = one(con, "SELECT count(*) FROM quarantine_trips WHERE month = ?", [month])
    raw = one(con, "SELECT count(*) FROM raw")

    if raw != silver + rejected:
        raise CheckFailed("row_reconciliation", f"silver {month}", abs(raw - silver - rejected),
                          f"bronze={raw}, silver={silver}, quarantine={rejected}")
    if raw == 0 or rejected / raw > MAX_QUARANTINE_RATIO:
        raise CheckFailed("quarantine_ratio", f"silver {month}", rejected,
                          f"{rejected} of {raw} rows rejected; limit is {MAX_QUARANTINE_RATIO:.0%}")

    first, nxt = month_bounds(month)
    days_seen = one(con, "SELECT count(DISTINCT CAST(tpep_pickup_datetime AS DATE)) "
                         "FROM silver_trips WHERE month = ?", [month])
    if days_seen != (nxt - first).days:
        raise CheckFailed("daily_coverage", f"silver_trips {month}", silver,
                          f"trips on {days_seen} of {(nxt - first).days} days (truncated file?)")

    uncovered = one(con, """
        SELECT count(*) FROM silver_trips t
        LEFT JOIN silver_weather w
          ON w.month = t.month AND w.local_hour = date_trunc('hour', t.tpep_pickup_datetime)
        WHERE t.month = ? AND (w.precipitation_mm IS NULL OR w.temperature_c IS NULL)""", [month])
    # Empty hours need weather too, or the rainy/dry averages are biased.
    expected = one(con, "SELECT count(*) FROM grid")
    hours = one(con, "SELECT count(*) FROM silver_weather WHERE month = ? "
                     "AND precipitation_mm IS NOT NULL", [month])
    if uncovered or hours != expected:
        raise CheckFailed("weather_coverage", f"silver_weather {month}", uncovered,
                          f"{hours} of {expected} hours have weather")

    warnings = {
        "exact_duplicate_rows": f"""SELECT coalesce(sum(n - 1), 0) FROM (
            SELECT count(*) AS n FROM silver_trips WHERE month = ?
            GROUP BY {', '.join(COLUMNS)} HAVING count(*) > 1)""",
        "unknown_pickup_zone": """SELECT count(*) FROM silver_trips WHERE month = ?
            AND PULocationID NOT IN (SELECT location_id FROM zones
                                     WHERE borough NOT IN ('Unknown', 'N/A'))""",
        "negative_rows_without_original": """SELECT count(*) FROM quarantine_trips
            WHERE month = ? AND total_amount < 0 AND reason <> 'refund_reversal'""",
    }
    for name, sql in warnings.items():
        count = one(con, sql, [month])
        if count:
            print(f"WARNING: {name} {month}: {count} rows")


def build_gold(con, month):
    for table in ("gold_daily_zone", "gold_hourly"):
        con.execute(f"DELETE FROM {table} WHERE month = ?", [month])
    con.execute("""
        INSERT INTO gold_daily_zone
        SELECT t.month, CAST(t.tpep_pickup_datetime AS DATE), t.PULocationID,
               z.borough, z.zone, count(*), sum(t.total_amount)
        FROM silver_trips t LEFT JOIN zones z ON z.location_id = t.PULocationID
        WHERE t.month = ?
        GROUP BY ALL ORDER BY ALL""", [month])
    con.execute("""
        INSERT INTO gold_hourly
        WITH trips AS (
            SELECT date_trunc('hour', tpep_pickup_datetime) AS h, count(*) AS n,
                   sum(total_amount) AS revenue
            FROM silver_trips WHERE month = ? GROUP BY 1)
        SELECT w.month, w.local_hour, coalesce(t.n, 0), coalesce(t.revenue, 0),
               w.precipitation_mm, w.temperature_c
        FROM silver_weather w LEFT JOIN trips t ON t.h = w.local_hour
        WHERE w.month = ? ORDER BY w.local_hour""", [month, month])
    silver = con.execute("SELECT count(*), sum(total_amount) FROM silver_trips WHERE month = ?",
                         [month]).fetchone()
    for table in ("gold_daily_zone", "gold_hourly"):
        gold = con.execute(f"SELECT sum(trips), sum(revenue) FROM {table} WHERE month = ?",
                           [month]).fetchone()
        if gold != silver:
            raise CheckFailed("gold_reconciliation", f"{table} {month}",
                              abs(silver[0] - (gold[0] or 0)), f"silver={silver}, gold={gold}")


def transaction(con, work):
    con.execute("BEGIN")
    try:
        work()
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def run_month(month, data_dir=Path("data"), refresh=False):
    data_dir = Path(data_dir)
    paths = fetch_bronze(month, data_dir, refresh)
    con = duckdb.connect(str(data_dir / "warehouse.duckdb"))
    try:
        create_tables(con)
        # Silver and quarantine commit even if a check fails, so the rows can be inspected.
        transaction(con, lambda: load_silver(con, month, *paths))
        check_silver(con, month)
        transaction(con, lambda: build_gold(con, month))
        trips, revenue = con.execute(
            "SELECT count(*), sum(total_amount) FROM silver_trips WHERE month = ?", [month]).fetchone()
        print(f"OK {month}: {trips:,} valid trips, revenue {revenue:,.2f}")
    finally:
        con.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--refresh", action="store_true", help="download the source files again")
    args = parser.parse_args(argv)
    try:
        run_month(args.month, args.data_dir, args.refresh)
    except CheckFailed as error:
        print(error, file=sys.stderr)
        print("Gold was not updated.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
