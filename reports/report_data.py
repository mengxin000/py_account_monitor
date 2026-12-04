from __future__ import annotations

import json
import logging
import math
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from .funding import funding_breakdown
try:
    from ..core.basis_diagnostic import basis_total
    from ..core.models import callback_event
    from ..replay.batch_replay import load_underlying_alias, _exposure_key, read_trade_sources
except ImportError:
    from core.basis_diagnostic import basis_total
    from core.models import callback_event
    from replay.batch_replay import load_underlying_alias, _exposure_key, read_trade_sources

try:
    from ..core.jsonl_io import iter_jsonl
except ImportError:
    from core.jsonl_io import iter_jsonl  # type: ignore[no-redef]


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [row for _, _, row in iter_jsonl(path)]


def base_asset(symbol: object, aliases: dict[str, str] | None = None) -> str:
    """Return the report/matcher base for USDT and USDC quoted symbols."""
    return _exposure_key(str(symbol or "UNKNOWN"), aliases)


def load_prior_six_days_trade_profit(day_dir: Path, aliases: dict[str, str]) -> dict[str, float]:
    """Read only derived journals for the six trading days before this report."""
    day = datetime.strptime(day_dir.name, "%Y%m%d").date()
    totals: dict[str, float] = defaultdict(float)
    logger = logging.getLogger(__name__)
    for offset in range(1, 7):
        earlier = day_dir.parent / (day - timedelta(days=offset)).strftime("%Y%m%d")
        sources = [(path, "profit") for path in sorted((earlier / "matches").glob("*.jsonl"))]
        sources.append((earlier / "exposure_matches.jsonl", "profit_delta"))
        for path, amount_key in sources:
            try:
                for _, _, row in iter_jsonl(path):
                    symbol = (row.get("current_symbol") or row.get("match_symbol")) if amount_key == "profit" else row.get("symbol")
                    if not symbol:
                        continue
                    try:
                        amount = float(row.get(amount_key, 0) or 0)
                    except (TypeError, ValueError, OverflowError):
                        continue
                    if math.isfinite(amount):
                        totals[base_asset(symbol, aliases)] += amount
            except FileNotFoundError:
                continue
            except (OSError, UnicodeError):
                logger.warning("could not read prior trade profit path=%s", path, exc_info=True)
    return dict(totals)


@dataclass(slots=True)
class ReportData:
    account_id: str
    day: str
    matches: list[dict[str, Any]]
    unmatched: list[dict[str, Any]]
    snapshots: list[dict[str, Any]]
    fill_counts: dict[str, int]
    fill_volumes: dict[str, float]
    exposure_matches: list[dict[str, Any]]
    exposure_remain: list[dict[str, Any]]
    funding: list[dict[str, Any]]
    baseline_equity: float | None = None
    baseline_time: str | None = None
    baseline_positions: Any = None
    current_equity: float | None = None
    current_time: str | None = None
    current_positions: Any = None
    equity_state_present: bool = False
    equity_scope: str = "legacy_pm"
    underlying_alias: dict[str, str] = field(default_factory=load_underlying_alias)
    funding_markets: list[tuple[str, str]] = field(default_factory=list)
    basis_profit: float | None = None

    def funding_details(self) -> list[dict[str, Any]]:
        return funding_breakdown(self.funding, self.funding_markets)

    @property
    def profit_summary(self) -> dict[str, Any]:
        """Metrics that can be reconstructed from fills and match records.

        Actual P&L is measured from the 09:30 equity baseline.  Trading and
        funding P&L come from persisted records; mark-to-market P&L comes from
        persisted equity and position snapshots when available.
        """
        current_equity = self.current_equity
        if current_equity is None and self.snapshots and not self.equity_state_present:
            raw = self.last_snapshot.get("actualEquity", self.last_snapshot.get("accountEquity"))
            try:
                current_equity = float(raw) if raw is not None else None
            except (TypeError, ValueError):
                current_equity = None
        actual = (current_equity - self.baseline_equity) if current_equity is not None and self.baseline_equity is not None else None
        direct_profit = sum(float(row.get("profit", 0) or 0) for row in self.matches)
        exposure_profit = sum(float(row.get("profit_delta", 0) or 0) for row in self.exposure_matches)
        trade_profit = direct_profit + exposure_profit
        funding_profit = 0.0
        for row in self.funding:
            value = row.get("data", row)
            try:
                funding_profit += float(value.get("income", 0) or 0)
            except (TypeError, ValueError):
                pass
        vibration = self._vibration_profit()
        # A zero value is meaningful only when both the 09:30 baseline and the
        # Keep a flag so the workbook can show the per-symbol calculation.
        volatility_available = bool(
            self._position_map(self.baseline_positions)
            or self._position_map(self.current_positions)
        )
        theoretical = trade_profit + funding_profit + vibration
        matched_qty = sum(float(row.get("quantity", 0) or 0) for row in self.matches)
        unmatched_qty = sum(float(row.get("quantity", 0) or 0) for row in self.exposure_remain)
        total_records = len(self.matches) + len(self.unmatched)
        # Pair counts describe ordinary ID-based pairs only. Exposure matching
        # affects trading P&L, but it is not represented as an Excel pair.
        profit_count = sum(1 for row in self.matches if float(row.get("profit", 0) or 0) > 0)
        loss_count = sum(1 for row in self.matches if float(row.get("profit", 0) or 0) < 0)
        return {
            "actual_profit": actual,
            "theoretical_profit": theoretical,
            "profit_difference": actual - theoretical if actual is not None else None,
            "trade_profit": trade_profit,
            "fee_profit": funding_profit,
            "funding_profit": funding_profit,
            "volatility_profit": vibration,
            "volatility_available": volatility_available,
            "vibration_breakdown": self.vibration_breakdown(),
            "matched_quantity": matched_qty,
            "unmatched_quantity": unmatched_qty,
            "exposure_quantity": sum(float(row.get("quantity", 0) or 0) for row in self.exposure_matches),
            "exposure_profit": exposure_profit,
            "exposure_residual_quantity": unmatched_qty,
            "total_volume": sum(self.fill_volumes.values()),
            "profit_count": profit_count,
            "loss_count": loss_count,
            "matched_count": len(self.matches),
            "exposure_count": len(self.exposure_matches),
            "unmatched_count": len(self.unmatched),
            "match_ratio": len(self.matches) / total_records if total_records else None,
            "fill_count": sum(self.fill_counts.values()),
        }

    def _vibration_profit(self) -> float:
        """Mark-to-market movement of positions since the 09:30 baseline."""
        return sum(item["profit"] for item in self.vibration_breakdown())

    @staticmethod
    def _position_map(raw: Any) -> dict[str, tuple[float, float]]:
        if isinstance(raw, dict):
            raw = raw.get("data", raw.get("rows", []))
        result: dict[str, tuple[float, float]] = {}
        if not isinstance(raw, list):
            return result
        for row in raw:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol", ""))
            try:
                qty = float(row.get("positionAmt", row.get("pa", 0)) or 0)
                price = float(row.get("markPrice", row.get("mp", 0)) or 0)
            except (TypeError, ValueError):
                continue
            if symbol and abs(qty) > 1e-8 and price > 0:
                result[symbol] = (qty, price)
        return result

    def vibration_breakdown(self) -> list[dict[str, Any]]:
        """Return mark-to-market P&L per symbol for all symbols in either snapshot."""
        initial = self._position_map(self.baseline_positions)
        current = self._position_map(self.current_positions)
        rows: list[dict[str, Any]] = []
        for symbol in sorted(set(initial) | set(current)):
            initial_qty, initial_price = initial.get(symbol, (0.0, 0.0))
            current_qty, current_price = current.get(symbol, (0.0, 0.0))
            profit = 0.0
            if initial_qty and current_qty and initial_qty * current_qty > 0:
                effective = min(abs(initial_qty), abs(current_qty))
                profit = effective * (1 if initial_qty > 0 else -1) * (current_price - initial_price)
            rows.append({
                "symbol": symbol,
                "baseline_quantity": initial_qty,
                "current_quantity": current_qty,
                "baseline_mark_price": initial_price,
                "current_mark_price": current_price,
                "profit": profit,
            })
        return rows

    @property
    def last_snapshot(self) -> dict[str, Any]:
        return self.snapshots[-1].get("data", self.snapshots[-1]) if self.snapshots else {}

    def symbol_summary(self) -> list[dict[str, Any]]:
        summary: dict[str, dict[str, Any]] = defaultdict(lambda: {
            "symbol": "", "fill_count": 0, "volume": 0.0, "match_count": 0,
            "profit_count": 0, "loss_count": 0, "unmatched_count": 0,
            "matched_quantity": 0.0, "profit": 0.0, "fees": 0.0, "unmatched_quantity": 0.0,
            "exposure_quantity": 0.0, "exposure_profit": 0.0,
        })
        for symbol, count in self.fill_counts.items():
            base = base_asset(symbol, self.underlying_alias)
            summary[base]["symbol"] = base
            summary[base]["fill_count"] += count
            summary[base]["volume"] += self.fill_volumes.get(symbol, 0.0)
        for row in self.matches:
            base = base_asset(row.get("current_symbol") or row.get("match_symbol"), self.underlying_alias)
            item = summary[base]
            item["symbol"] = base
            item["match_count"] += 1
            item["matched_quantity"] += float(row.get("quantity", 0) or 0)
            profit = float(row.get("profit", 0) or 0)
            item["profit"] += profit
            item["profit_count"] += int(profit > 0)
            item["loss_count"] += int(profit < 0)
            item["fees"] += float(row.get("current_fee", 0) or 0) + float(row.get("match_fee", 0) or 0)
        for row in self.unmatched:
            base = base_asset(row.get("symbol"), self.underlying_alias)
            summary[base]["symbol"] = base
            summary[base]["unmatched_count"] += 1
        for row in self.exposure_remain:
            base = base_asset(row.get("symbol"), self.underlying_alias)
            summary[base]["unmatched_quantity"] += float(row.get("quantity", 0) or 0)
        for row in self.exposure_matches:
            base = base_asset(row.get("symbol"), self.underlying_alias)
            summary[base]["symbol"] = base
            summary[base]["exposure_quantity"] += float(row.get("quantity", 0) or 0)
            summary[base]["exposure_profit"] += float(row.get("profit_delta", 0) or 0)
        return sorted(summary.values(), key=lambda x: x["symbol"])


def load_report_data(day_dir: Path, account_id: str, *, aliases: dict[str, str] | None = None,
                     trade_sources: dict[str, list] | None = None) -> ReportData:
    aliases = load_underlying_alias() if aliases is None else dict(aliases)
    fill_counts: dict[str, int] = defaultdict(int)
    fill_volumes: dict[str, float] = defaultdict(float)
    sources = read_trade_sources(day_dir) if trade_sources is None else trade_sources
    for filename, rows in sorted(sources.items()):
        path = Path(filename)
        for _, _, event in rows:
            data = callback_event(event)
            nested_order = data.get("o") if isinstance(data, dict) else None
            order = nested_order if isinstance(nested_order, dict) else data
            symbol = str(order.get("s", order.get("symbol", event.get("symbol", path.stem))) or path.stem).upper()
            fill_counts[symbol] += 1
            try:
                # Each JSONL row is one fill callback. Use last-filled quantity
                # and last-filled price so partial fills are not counted twice.
                quantity = float(order.get("l", order.get("lastExecutedQty", 0)) or 0)
                price = float(order.get("L", order.get("lastExecutedPrice", 0)) or 0)
                rate = data.get("_valuationRates", {}).get("USDC", 1) if symbol.endswith("USDC") else 1
                fill_volumes[symbol] += quantity * price * float(rate)
            except (AttributeError, TypeError, ValueError):
                continue
    snapshots = [row for row in read_jsonl(day_dir / "account_info.jsonl") if row.get("recordType") == "account_snapshot"]
    resets = [row for row in read_jsonl(day_dir / "account_info.jsonl") if row.get("recordType") == "equity_reset"]
    baseline = resets[-1] if resets else {}
    state: dict[str, Any] = {}
    state_path = day_dir / "equity.json"
    if state_path.exists():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            state = {}
    try:
        baseline_equity = float(baseline["equity"]) if baseline else None
    except (TypeError, ValueError):
        baseline_equity = None
    basis_profit = None
    try:
        total = basis_total(state.get("baselineBasisSnapshot"), state.get("latestBasisSnapshot"), aliases)
        if total is not None:
            basis_profit = float(total)
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError):
        logging.getLogger(__name__).warning("invalid basis snapshots account=%s day=%s",
                                            account_id, day_dir.name, exc_info=True)
    return ReportData(
        underlying_alias=aliases,
        account_id=account_id,
        day=day_dir.name,
        matches=(
            [row for path in sorted((day_dir / "matches").glob("*.jsonl")) for row in read_jsonl(path)]
            if (day_dir / "matches").exists()
            else read_jsonl(day_dir / "matches.jsonl")
        ),
        unmatched=read_jsonl(day_dir / "unmatched.jsonl"),
        snapshots=snapshots,
        fill_counts=dict(fill_counts),
        fill_volumes=dict(fill_volumes),
        exposure_matches=read_jsonl(day_dir / "exposure_matches.jsonl"),
        exposure_remain=read_jsonl(day_dir / "exposure_remain.jsonl"),
        funding=read_jsonl(day_dir / "funding.jsonl"),
        baseline_equity=(float(state["baselineEquity"]) if state.get("baselineEquity") is not None else baseline_equity),
        baseline_time=state.get("baselineTime") or baseline.get("resetTime"),
        baseline_positions=state.get("baselinePositions", baseline.get("positions", [])),
        current_equity=(float(state["latestEquity"]) if state.get("latestEquity") is not None else None),
        current_time=state.get("latestTime"),
        current_positions=state.get("latestPositions", []),
        equity_state_present=bool(state),
        equity_scope=str(state.get("equityScope", "legacy_pm")),
        basis_profit=basis_profit,
    )
