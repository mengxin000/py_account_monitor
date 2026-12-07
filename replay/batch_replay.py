"""Replay one trading day's compact fill JSONL with the legacy matcher.

Run this before the half-hour email/report. It reads the account-wide callback
stream, groups orders by underlying asset, and deterministically rewrites the
derived ``matches/<base>.jsonl`` files.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from threading import Lock
import time
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Any
try:
    from ..core.models import callback_event
    from ..config.legs import resolve_legs
except ImportError:
    from core.models import callback_event
    from config.legs import resolve_legs

try:
    from ..core.legacy_matching import LegacyMatcher
    from ..core.jsonl_io import iter_jsonl
except ImportError:
    from core.legacy_matching import LegacyMatcher  # type: ignore[no-redef]
    from core.jsonl_io import iter_jsonl  # type: ignore[no-redef]


def _event_time(event: dict[str, Any]) -> int:
    order = event.get("o") if isinstance(event.get("o"), dict) else event
    value = order.get("T", order.get("E", event.get("E", 0)))
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


ALIAS_FILE = Path(__file__).resolve().parents[1] / "config" / "underlying_alias.json"
_alias_cache: dict[str, str] | None = None
_alias_signature = None
_alias_lock = Lock()


def load_underlying_alias() -> dict[str, str]:
    """Return a validated snapshot; keep the last valid map on editing errors."""
    global _alias_cache, _alias_signature
    with _alias_lock:
        try:
            stat = ALIAS_FILE.stat()
            signature = (stat.st_mtime_ns, stat.st_size)
            if _alias_cache is not None and signature == _alias_signature:
                return dict(_alias_cache)
            data = json.loads(ALIAS_FILE.read_text(encoding="utf-8-sig"))
            if not isinstance(data, dict) or any(
                not isinstance(k, str) or not isinstance(v, str)
                or not re.fullmatch(r"[A-Z0-9]+", k)
                or not re.fullmatch(r"[A-Z0-9]+", v)
                for k, v in data.items()
            ):
                raise ValueError("aliases must be an object of uppercase asset names")
            _alias_cache, _alias_signature = data, signature
            logging.getLogger(__name__).info("underlying aliases loaded path=%s count=%d", ALIAS_FILE, len(data))
        except (OSError, ValueError):
            if _alias_cache is None:
                raise
            logging.getLogger(__name__).warning("invalid underlying aliases; keeping last valid mapping path=%s", ALIAS_FILE, exc_info=True)
        return dict(_alias_cache)

def _exposure_key(symbol: str, aliases: dict[str, str] | None = None) -> str:
    normalized = symbol.strip().upper()
    base = normalized
    for quote in ("USDT", "USDC"):
        if normalized.endswith(quote) and len(normalized) > len(quote):
            base = normalized[: -len(quote)]
            break
    aliases = load_underlying_alias() if aliases is None else aliases
    return aliases.get(base, base) or "__UNKNOWN__"


def read_trade_sources(day_dir: Path) -> dict[str, list]:
    """Capture each source once so replay and report use the same fill boundary."""
    generated_files = {
        "all_callbacks.jsonl",
        "account_info.jsonl",
        "funding.jsonl",
        "matches.jsonl",
        "unmatched.jsonl",
        "exposure_matches.jsonl",
        "exposure_remain.jsonl",
    }
    return {path.name: list(iter_jsonl(path)) for path in sorted(day_dir.glob("*.jsonl"))
            if path.name not in generated_files}


def replay_day(day_dir: Path, *, aliases: dict[str, str] | None = None,
               trade_sources: dict[str, list] | None = None, matching_rules=None,
               exposure_same_market: bool = False) -> dict[str, Any]:
    aliases = load_underlying_alias() if aliases is None else dict(aliases)
    events: list[tuple[int, str, int, int, dict[str, Any]]] = []
    sources = read_trade_sources(day_dir) if trade_sources is None else trade_sources
    for filename, rows in sorted(sources.items()):
        # Replay only original per-symbol trade callback files. Feeding a
        # generated residual back into the matcher creates a phantom order
        # with no Binance client/system ID on every subsequent report run.
        for line_no, object_no, record in rows:
            event = callback_event(record)
            if not isinstance(event, dict):
                continue
            event = dict(event)
            for key in ("exchange", "accountId", "accountScope"):
                if key in record:
                    event[key] = record[key]
            event_time = _event_time(event)
            events.append((event_time, filename, line_no, object_no, event))
    # Do not combine the line number into a string tie-breaker: lexical order
    # places line 10 before line 9. Binance can emit PARTIALLY_FILLED and
    # FILLED callbacks with the same millisecond timestamp, so preserve their
    # numeric JSONL order to accumulate quantity and commission correctly.
    events.sort(key=lambda item: (item[0], item[1], item[2], item[3]))

    # One matcher per underlying: AAVEUSDT and AAVEUSDC share all direct and
    # Exposure queues, while an unrelated asset can never enter those queues.
    matchers: dict[str, LegacyMatcher] = {}
    for event_time, _, _, _, event in events:
        probe = LegacyMatcher()
        order = probe.from_order_event(event)
        matcher = matchers.setdefault(_exposure_key(order.symbol, aliases), LegacyMatcher(matching_rules=matching_rules))
        matcher.ingest(order)
        matcher.find_not_match_order(now_ms=event_time)

    if events:
        expiry_time = max(events[-1][0], int(time.time() * 1000))
        for matcher in matchers.values():
            matcher.find_not_match_order(now_ms=expiry_time)
    pending: list[dict[str, Any]] = []
    exposure_remain: list[dict[str, Any]] = []
    exposure: list[Any] = []
    records: list[Any] = []
    buy_unmatched_count = sell_unmatched_count = 0
    deal_profit = 0.0
    # unmatched.jsonl is an audit trail before Exposure reconciliation.
    records_by_base: dict[str, list[Any]] = {}
    for base, matcher in matchers.items():
        pending.extend({"kind": "pending", "small_residual": abs(o.quantity) <= 1e-8, **asdict(o)} for o in matcher.match_orders)
        pending.extend({"kind": "buy_exposure", "small_residual": abs(o.quantity) <= 1e-8, **asdict(o)} for o in matcher.buy_not_match_orders)
        pending.extend({"kind": "sell_exposure", "small_residual": abs(o.quantity) <= 1e-8, **asdict(o)} for o in matcher.sell_not_match_orders)
        records.extend(matcher.records)
        records_by_base[base] = list(matcher.records)

        exposure.extend(matcher.handle_not_match_order(same_market=exposure_same_market))
        exposure_remain.extend({"kind": "buy_exposure_remain", "small_residual": abs(o.quantity) <= 1e-8, **asdict(o)} for o in matcher.buy_not_match_orders)
        exposure_remain.extend({"kind": "sell_exposure_remain", "small_residual": abs(o.quantity) <= 1e-8, **asdict(o)} for o in matcher.sell_not_match_orders)
        buy_unmatched_count += len(matcher.buy_not_match_orders)
        sell_unmatched_count += len(matcher.sell_not_match_orders)
    deal_profit = sum(item.deal_profit for item in matchers.values())

    matches_dir = day_dir / "matches"
    matches_dir.mkdir(parents=True, exist_ok=True)
    expected_match_files = {f"{base}.jsonl" for base, rows in records_by_base.items() if rows}
    for stale_path in matches_dir.glob("*.jsonl"):
        if stale_path.name not in expected_match_files:
            stale_path.unlink()
    for base, base_records in records_by_base.items():
        if not base_records:
            continue
        with (matches_dir / f"{base}.jsonl").open("w", encoding="utf-8", newline="\n") as stream:
            for record in sorted(base_records, key=lambda item: item.event_time_ms):
                stream.write(json.dumps(asdict(record), ensure_ascii=False, separators=(",", ":")) + "\n")
    unmatched_path = day_dir / "unmatched.jsonl"
    with unmatched_path.open("w", encoding="utf-8", newline="\n") as stream:
        for item in pending:
            stream.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
    exposure_path = day_dir / "exposure_matches.jsonl"
    with exposure_path.open("w", encoding="utf-8", newline="\n") as stream:
        for item in exposure:
            stream.write(json.dumps(asdict(item), ensure_ascii=False, separators=(",", ":")) + "\n")
    exposure_remain_path = day_dir / "exposure_remain.jsonl"
    with exposure_remain_path.open("w", encoding="utf-8", newline="\n") as stream:
        for item in exposure_remain:
            stream.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
    return {
        "day": day_dir.name,
        "events": len(events),
        "matches": len(records),
        "dealProfit": deal_profit,
        "pending": sum(len(item.match_orders) for item in matchers.values()),
        "buyNotMatch": buy_unmatched_count,
        "sellNotMatch": sell_unmatched_count,
        "matchesDir": str(matches_dir),
        "unmatchedFile": str(unmatched_path),
        "exposureFile": str(exposure_path),
        "exposureRemainFile": str(exposure_remain_path),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay one day's Binance fill JSONL")
    parser.add_argument("--day-dir", type=Path, required=True, help="runtime/<account>/YYYYMMDD")
    parser.add_argument("--account-config", type=Path, help="account local JSON for matching and Exposure policy")
    args = parser.parse_args()
    config = resolve_legs(json.loads(args.account_config.read_text(encoding="utf-8-sig"))) if args.account_config else {}
    hyperliquid = config.get("hyperliquid", {})
    result = replay_day(args.day_dir.resolve(), matching_rules=config.get("matching_rules"),
                        exposure_same_market=bool(hyperliquid.get("enabled") and hyperliquid.get("market") == "auto"))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
