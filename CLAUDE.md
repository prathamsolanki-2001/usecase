# Project instructions

Small taxi pipeline on Windows: Python 3.10+, DuckDB, no Docker, VM or cloud.

## Commands
- `python -m pytest -q`
- `python pipeline.py --month 2024-02`
- `python explore.py 2024-02`
- `python answers.py`

## Rules
- Business rules: valid trip = drop-off after pickup, <= 6 h, 0 < miles <= 100, total > 0,
  fare >= 0, pickup inside the file's month. Refund original and reversal are both excluded.
  Revenue = sum(total_amount). Times are New York local.
- Re-running a month gives identical results and never changes another month.
- Critical check failure: gold unchanged, non-zero exit, message with check, place, row count.
- Never commit data files.

## How to work
- Explore the real data before changing a rule, and show the query and its output.
- Do not state a number you have not computed. Do not edit tests to make them pass.
- After any change, run the tests and compare gold row counts and revenue with the previous run.
- Record new assumptions in README.md.
