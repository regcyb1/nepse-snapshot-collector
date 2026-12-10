"""NEPSE 30-second intraday snapshot collector (standalone, no project imports).

Runs one trading session: waits for the start time, polls the live market every
--interval seconds until --end (NPT), and writes one day folder:

    <out>/<YYYY-MM-DD>/stocks.parquet   per-symbol rows, only rows that changed
    <out>/<YYYY-MM-DD>/index.parquet    NEPSE index + market status per tick
    <out>/<YYYY-MM-DD>/meta.json        tick counts, errors, versions

Exit codes: 0 = data saved, 10 = market closed (nothing saved), 2 = open but no data.
Research data only; not financial advice.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

NPT = timezone(timedelta(hours=5, minutes=45))
EXIT_OK, EXIT_NO_DATA, EXIT_CLOSED = 0, 2, 10
CALL_TIMEOUT = 20


def log(msg: str) -> None:
    print(f"[{datetime.now(NPT):%H:%M:%S} NPT] {msg}", flush=True)


def at_npt(day: date, hhmm: str) -> datetime:
    h, m = (int(x) for x in hhmm.split(":"))
    return datetime(day.year, day.month, day.day, h, m, tzinfo=NPT)


def closed_by_calendar(day: date, calendar: Path | None) -> str | None:
    """Return a reason if the day is known closed (weekend or calendar row), else None."""
    if day.weekday() >= 5:
        return "weekend"
    if calendar and calendar.exists():
        with calendar.open(newline="") as fh:
            for row in csv.DictReader(fh):
                if row.get("date") == day.isoformat() and str(row.get("is_open", "")).lower() == "false":
                    return row.get("reason", "calendar closed")[:80]
    return None


def sleep_until(when: datetime) -> None:
    while (left := (when - datetime.now(NPT)).total_seconds()) > 0:
        time.sleep(min(left, 30))


def stock_rows(live: list, snap_ts: str) -> list[dict]:
    rows = []
    for item in live or []:
        if isinstance(item, dict) and (item.get("symbol") or item.get("securityName")):
            row = {k: v for k, v in item.items() if not isinstance(v, (dict, list))}
            row["snapshot_ts"] = snap_ts
            rows.append(row)
    return rows


def index_rows(index, status, snap_ts: str) -> list[dict]:
    rows = []
    for idx in index if isinstance(index, list) else ([index] if index else []):
        if isinstance(idx, dict):
            row = {k: v for k, v in idx.items() if not isinstance(v, (dict, list))}
            row["snapshot_ts"] = snap_ts
            row["market_status"] = (status or {}).get("isOpen")
            rows.append(row)
    return rows


def change_key(row: dict) -> tuple:
    return tuple(sorted((k, str(v)) for k, v in row.items() if k != "snapshot_ts"))


def flush(buf: list[dict], day_dir: Path, name: str, part: int) -> None:
    if buf:
        pd.DataFrame(buf).astype("string").to_parquet(day_dir / f"{name}-part{part:04d}.parquet", index=False)
        buf.clear()


def merge_parts(day_dir: Path, name: str) -> int:
    parts = sorted(day_dir.glob(f"{name}-part*.parquet"))
    if not parts:
        return 0
    df = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    sort_cols = [c for c in ("snapshot_ts", "symbol", "index") if c in df.columns]
    df = df.sort_values(sort_cols, kind="stable").reset_index(drop=True)
    df.to_parquet(day_dir / f"{name}.parquet", index=False, compression="zstd")
    for p in parts:
        p.unlink()
    return len(df)


async def run_session(args, day: date, day_dir: Path) -> int:
    from nepse_data_api import AsyncNepse

    api = AsyncNepse(cache_ttl=0)
    end = args.end_dt or at_npt(day, args.end)
    give_up = at_npt(day, args.give_up)
    last_seen: dict[str, tuple] = {}
    stocks_buf: list[dict] = []
    index_buf: list[dict] = []
    meta = {"date": day.isoformat(), "interval_s": args.interval, "ticks": 0, "ok_ticks": 0,
            "errors": 0, "stock_rows": 0, "index_rows": 0, "seen_open": False}
    part = 0

    async def call(fn):
        return await asyncio.wait_for(fn(), CALL_TIMEOUT)

    while datetime.now(NPT) < end:
        tick_start = time.monotonic()
        snap_ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        meta["ticks"] += 1
        # AsyncNepse authenticates once and never refreshes; NEPSE tokens expire
        # in ~1 min, so force a fresh token every tick (else 401 forever).
        api.access_token = None
        try:
            status = await call(api.get_market_status)
            is_open = str((status or {}).get("isOpen", "")).upper() == "OPEN"
            meta["seen_open"] |= is_open
            if not meta["seen_open"] and not args.force:
                if datetime.now(NPT) >= give_up:
                    log(f"market never opened by {args.give_up}: {status}")
                    return EXIT_CLOSED
            else:
                live = await call(api.get_live_market)
                try:
                    index = await call(api.get_nepse_index)
                except Exception:
                    index = None
                for row in stock_rows(live, snap_ts):
                    sym = str(row.get("symbol") or row.get("securityName"))
                    key = change_key(row)
                    if last_seen.get(sym) != key:
                        last_seen[sym] = key
                        stocks_buf.append(row)
                        meta["stock_rows"] += 1
                idx = index_rows(index, status, snap_ts)
                index_buf.extend(idx)
                meta["index_rows"] += len(idx)
                meta["ok_ticks"] += 1
        except Exception as exc:  # never crash the session on one bad tick
            meta["errors"] += 1
            log(f"tick error: {type(exc).__name__}: {str(exc)[:120]}")
        if meta["ticks"] % 20 == 0:
            part += 1
            flush(stocks_buf, day_dir, "stocks", part)
            flush(index_buf, day_dir, "index", part)
            log(f"ticks={meta['ticks']} ok={meta['ok_ticks']} rows={meta['stock_rows']} err={meta['errors']}")
        await asyncio.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

    part += 1
    flush(stocks_buf, day_dir, "stocks", part)
    flush(index_buf, day_dir, "index", part)
    meta["stock_rows_final"] = merge_parts(day_dir, "stocks")
    meta["index_rows_final"] = merge_parts(day_dir, "index")
    meta["finished_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    (day_dir / "meta.json").write_text(json.dumps(meta, indent=2))
    log(f"done: {meta}")
    if not meta["seen_open"] and not args.force:
        return EXIT_CLOSED
    return EXIT_OK if meta["stock_rows_final"] else EXIT_NO_DATA


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", type=Path, default=Path("out"))
    p.add_argument("--interval", type=float, default=30.0)
    p.add_argument("--start", default="10:58", help="NPT HH:MM to begin polling")
    p.add_argument("--end", default="15:10", help="NPT HH:MM to stop")
    p.add_argument("--give-up", default="11:45", help="NPT HH:MM: exit closed if never OPEN")
    p.add_argument("--not-before", default="09:00", help="NPT HH:MM: exit closed if started earlier")
    p.add_argument("--calendar", type=Path, default=Path("closed_days.csv"))
    p.add_argument("--test-minutes", type=int, default=0, help="run N minutes now, ignore window/status")
    args = p.parse_args(argv)
    args.force = args.test_minutes > 0
    args.end_dt = None

    day = datetime.now(NPT).date()
    if args.force:
        args.end_dt = datetime.now(NPT) + timedelta(minutes=args.test_minutes)
        args.end = args.end_dt.strftime("%H:%M:%S")
    else:
        reason = closed_by_calendar(day, args.calendar)
        if reason:
            log(f"{day} closed ({reason}); nothing to collect")
            return EXIT_CLOSED
        if datetime.now(NPT) >= at_npt(day, args.end):
            log(f"already past {args.end} NPT (duplicate/late trigger); nothing to collect")
            return EXIT_CLOSED
        if datetime.now(NPT) < at_npt(day, args.not_before):
            # GitHub cron can fire many hours late (12-09's fired 00:13 NPT next day);
            # sleeping till open would hold the concurrency slot and hit the job timeout.
            log(f"before {args.not_before} NPT (stale/late cron); nothing to collect")
            return EXIT_CLOSED
        sleep_until(at_npt(day, args.start))

    day_dir = args.out / day.isoformat()
    day_dir.mkdir(parents=True, exist_ok=True)
    log(f"collecting {day} every {args.interval}s until {args.end} NPT -> {day_dir}")
    code = asyncio.run(run_session(args, day, day_dir))
    if code == EXIT_CLOSED:
        for f in day_dir.glob("*"):
            f.unlink()
        day_dir.rmdir()
        log("purged empty day folder")
    return code


if __name__ == "__main__":
    sys.exit(main())
