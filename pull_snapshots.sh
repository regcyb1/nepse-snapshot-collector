#!/usr/bin/env bash
# Pull collected day folders from Google Drive to this machine, then check each day.
#
# Usage: ./pull_snapshots.sh [DEST]        (default DEST: ~/nepse-snapshots)
# Env:   REMOTE  rclone path to pull from  (default: gdrive:nepse-snapshots)
#
# Uses `rclone copy`, never `sync`: local files are added or updated, never deleted.
# Exit 0 = all days complete, 1 = rclone failed, 2 = at least one day incomplete.
set -euo pipefail

REMOTE="${REMOTE:-gdrive:nepse-snapshots}"
DEST="${1:-$HOME/nepse-snapshots}"

command -v rclone >/dev/null || { echo "rclone not installed (brew install rclone)" >&2; exit 1; }
mkdir -p "$DEST"

echo "pull $REMOTE -> $DEST"
rclone copy "$REMOTE" "$DEST" --retries 5 --low-level-retries 20 --stats-one-line -q || exit 1

python3 - "$DEST" <<'PY'
import json, sys
from pathlib import Path

dest = Path(sys.argv[1])
days = sorted(p for p in dest.iterdir() if p.is_dir() and len(p.name) == 10 and p.name[4] == "-")
bad = 0
print(f"{'date':<11} {'ticks':>9} {'err':>4} {'stock_rows':>10} {'index_rows':>10}  status")
for d in days:
    missing = [f for f in ("meta.json", "stocks.parquet", "index.parquet") if not (d / f).is_file()]
    meta = {}
    if "meta.json" not in missing:
        try:
            meta = json.loads((d / "meta.json").read_text())
        except ValueError:
            missing.append("meta.json(unreadable)")
    problems = [f"missing {', '.join(missing)}"] if missing else []
    if meta and not meta.get("seen_open"):
        problems.append("never saw OPEN")
    if meta and meta.get("errors"):
        problems.append(f"{meta['errors']} tick errors")
    if meta and not meta.get("stock_rows_final"):
        problems.append("no stock rows")
    bad += bool(problems)
    ticks = f"{meta.get('ok_ticks', '?')}/{meta.get('ticks', '?')}"
    print(f"{d.name:<11} {ticks:>9} {meta.get('errors', '?'):>4} "
          f"{meta.get('stock_rows_final', '?'):>10} {meta.get('index_rows_final', '?'):>10}  "
          f"{'; '.join(problems) or 'ok'}")
print(f"{len(days)} day(s), {bad} with problems")
sys.exit(2 if bad else 0)
PY
