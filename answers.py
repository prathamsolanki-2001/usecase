"""Answer the five questions from the built tables and write them into README.md."""
import argparse
import re
from pathlib import Path

import duckdb

MONTHS = ("2024-02", "2024-03")


def table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def build(con):
    q = lambda sql: con.execute(sql).fetchall()
    built = {r[0] for r in q("SELECT DISTINCT month FROM gold_hourly")}
    if not set(MONTHS) <= built:
        raise SystemExit(f"Run the pipeline for {MONTHS} first. Built: {sorted(built)}")
    where = f"month IN {MONTHS}"
    q1 = q(f"SELECT month, sum(trips), sum(revenue) FROM gold_daily_zone WHERE {where} "
           "GROUP BY month ORDER BY month")
    q2 = q("SELECT zone, borough, sum(trips) AS n FROM gold_daily_zone WHERE month='2024-02' "
           "GROUP BY pu_location_id, zone, borough ORDER BY n DESC, pu_location_id LIMIT 5")
    q3 = q("SELECT trips, precipitation_mm FROM gold_hourly "
           "WHERE pickup_hour = TIMESTAMP '2024-03-23 15:00:00'")
    bucket = ("CASE WHEN precipitation_mm >= 1 THEN 'rainy (>= 1 mm)' "
              "WHEN precipitation_mm = 0 THEN 'dry (0 mm)' END")
    q4 = q(f"SELECT {bucket} AS b, count(*), round(avg(trips), 1) FROM gold_hourly "
           f"WHERE {where} AND b IS NOT NULL GROUP BY b ORDER BY b")
    # Same month, weekday and hour of day: a fairer comparison than the raw averages.
    like = q(f"""
        WITH h AS (SELECT *, dayofweek(pickup_hour) AS d, hour(pickup_hour) AS hr
                   FROM gold_hourly WHERE {where}),
        base AS (SELECT month, d, hr, avg(trips) AS dry FROM h WHERE precipitation_mm = 0
                 GROUP BY ALL)
        SELECT count(*), round(100 * (sum(h.trips) / sum(base.dry) - 1), 1)
        FROM h JOIN base USING (month, d, hr) WHERE h.precipitation_mm >= 1""")[0]
    q5 = q("SELECT reason, count(*) AS n FROM quarantine_trips WHERE month='2024-02' "
           "GROUP BY reason ORDER BY n DESC, reason")
    q5.append(("**total**", sum(r[1] for r in q5)))

    return "\n\n".join([
        "### 1. Valid trips and revenue", table(["month", "valid trips", "revenue (USD)"], q1),
        "### 2. Top 5 pickup zones, February 2024", table(["zone", "borough", "valid trips"], q2),
        "### 3. 23 March 2024, 15:00-16:00 New York time",
        f"{q3[0][0]} valid trips started; {q3[0][1]} mm of precipitation fell.",
        "### 4. Rainy and dry hours, both months",
        table(["hours", "number of hours", "average valid trips per hour"], q4),
        f"Compared with dry hours in the same month, weekday and hour of day, the {like[0]} "
        f"matched rainy hours had {like[1]}% more trips (a negative value means fewer).",
        "This does **not** show that rain changes demand. The data are observational, two months "
        "give few rainy hours, rainy hours cluster in a few storms, and time of day, weekday and "
        "holidays also move demand. Completed trips also depend on taxi supply, so they are not "
        "the same as demand.",
        "### 5. February quarantine by reason", table(["reason", "rows"], q5),
    ])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()
    con = duckdb.connect(str(Path(args.data_dir) / "warehouse.duckdb"))
    try:
        text = build(con)
        out = Path("output")
        out.mkdir(exist_ok=True)
        (out / "ANSWERS.md").write_text(text + "\n", encoding="utf-8")
        for name, order in (("gold_daily_zone", "trip_date, pu_location_id"),
                            ("gold_hourly", "pickup_hour")):
            con.execute(f"COPY (SELECT * FROM {name} ORDER BY {order}) "
                        f"TO 'output/{name}.csv' (HEADER)")
    finally:
        con.close()
    readme = Path("README.md")
    block = f"<!-- answers:start -->\n{text}\n<!-- answers:end -->"
    content = re.sub(r"<!-- answers:start -->.*<!-- answers:end -->", lambda _: block,
                     readme.read_text(encoding="utf-8"), flags=re.S)
    readme.write_text(content, encoding="utf-8")
    print("Wrote output/ANSWERS.md, two gold CSV files, and updated README.md")


if __name__ == "__main__":
    main()
