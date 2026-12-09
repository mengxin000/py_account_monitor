"""Per-account daily results for fixed-start trade-profit reports."""
from __future__ import annotations

import json
import math
import os
import re
import tempfile
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from .report_data import ReportData, base_asset, read_jsonl


def parse_trade_profit_start_day(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str) and re.fullmatch(r"[0-9]{8}", value):
        try:
            datetime.strptime(value, "%Y%m%d")
            return value
        except ValueError:
            pass
    raise ValueError('trade_profit_start_day must be a valid "YYYYMMDD" date or null')


def _day_totals(matches, exposures) -> dict[str, float]:
    totals: dict[str, float] = defaultdict(float)
    for row in matches:
        base = base_asset(row.get("current_symbol") or row.get("match_symbol"), {})
        totals[base] += float(row.get("profit", 0) or 0)
    for row in exposures:
        base = base_asset(row.get("symbol"), {})
        totals[base] += float(row.get("profit_delta", 0) or 0)
    if not all(math.isfinite(total) for total in totals.values()):
        raise ValueError("non-finite daily trade profit")
    return dict(totals)


def _read_history(path: Path) -> tuple[dict[str, dict[str, float]], bool]:
    try:
        stored = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}, False
    if not isinstance(stored, dict) or stored.get("schemaVersion") != 1 or not isinstance(stored.get("days"), dict):
        raise ValueError(f"invalid daily trade profit ledger: {path}")
    days = stored["days"]
    for day, totals in days.items():
        parse_trade_profit_start_day(day)
        if not isinstance(totals, dict) or any(type(v) not in (int, float) or not math.isfinite(v) for v in totals.values()):
            raise ValueError(f"invalid daily trade profit entry {day}: {path}")
    return days, True


def _write_history(path: Path, days: dict[str, dict[str, float]]) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=f".{path.stem}-", suffix=".tmp", delete=False) as stream:
            temporary = Path(stream.name)
            json.dump({"schemaVersion": 1, "days": days}, stream, ensure_ascii=False,
                      sort_keys=True, indent=2, allow_nan=False)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _read_replayed_day(day_dir: Path) -> dict[str, float] | None:
    matches = sorted((day_dir / "matches").glob("*.jsonl"))
    exposures = day_dir / "exposure_matches.jsonl"
    if not matches and not exposures.is_file():
        return None  # No replay yet, not an authoritative zero day.
    return _day_totals((row for path in matches for row in read_jsonl(path)), read_jsonl(exposures))


def load_cumulative_prior_trade_profit(day_dir: Path, data: ReportData, start_day: str, *,
                                       final: bool = False) -> dict[str, float]:
    """Refresh missing historical days; the current day is supplied by the report itself."""
    report_day = day_dir.name
    if report_day < start_day:
        return {}
    path = day_dir.parent / "daily_trade_profit.json"
    days, exists = _read_history(path)
    changed = not exists
    for earlier in sorted(day_dir.parent.iterdir()):
        day = earlier.name
        if (not re.fullmatch(r"[0-9]{8}", day) or not start_day <= day < report_day
                or day in days or not earlier.is_dir()):
            continue
        totals = _read_replayed_day(earlier)
        if totals is not None:
            parse_trade_profit_start_day(day)
            days[day] = totals
            changed = True
    if final:
        totals = _day_totals(data.matches, data.exposure_matches)
        if days.get(report_day) != totals:
            days[report_day] = totals
            changed = True
    if changed:
        _write_history(path, days)

    cumulative: dict[str, float] = defaultdict(float)
    for day, totals in sorted(days.items()):
        if start_day <= day < report_day:
            for base, amount in totals.items():
                cumulative[data.underlying_alias.get(base, base)] += amount
    return dict(cumulative)
