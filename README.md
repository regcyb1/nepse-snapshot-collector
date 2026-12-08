# nepse-snapshot-collector

Collects NEPSE live market snapshots every 30 seconds during trading hours
(11:00-15:10 NPT, Mon-Fri) with GitHub Actions and uploads each day to Google
Drive. Closed days (weekend, `closed_days.csv`, or market status never OPEN by
11:45 NPT) save nothing.

Output per day: `stocks.parquet` (only rows that changed), `index.parquet`,
`meta.json`.

Local test: `pip install -r requirements.txt && python collector_loop.py --test-minutes 2`

Research data only. Not financial advice.
