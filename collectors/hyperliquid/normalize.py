import math
import re
from dataclasses import asdict
try:
    from ...core.models import MatchOrder
    from ...core.order_linking import reference_sid_from_cloid
except ImportError:
    from core.models import MatchOrder
    from core.order_linking import reference_sid_from_cloid


def is_spot_coin(coin):
    return coin.startswith("@") or "/" in coin


def spot_pairs(meta):
    tokens = {int(token["index"]): token["name"].upper() for token in meta["tokens"]}
    pairs = {}
    for pair in meta["universe"]:
        base, quote = (tokens.get(int(i)) for i in pair["tokens"])
        if base and quote:
            pairs[pair["name"]] = (base, quote)
            pairs[f"@{pair['index']}"] = (base, quote)
    return pairs


def symbol_for(coin, config, spot_pair=None):
    mapping = config.get("symbol_map", {})
    if coin in mapping:
        symbol = str(mapping[coin]).upper()
    elif spot_pair:
        symbol = "".join(spot_pair)
    else:
        base = coin[4:] if coin.lower().startswith("xyz:") else coin
        if not re.fullmatch(r"[A-Za-z0-9]+", base):
            raise ValueError(f"hyperliquid.symbol_map required for {coin}")
        symbol = base.upper() + "USDC"
    if not re.fullmatch(r"[A-Z0-9]+(?:USDT|USDC)", symbol):
        raise ValueError(f"invalid Hyperliquid canonical symbol {symbol}")
    return symbol


def rates(config):
    result = {"USDT": 1.0, "USDC": float(config.get("usdc_to_usdt", 1.0))}
    result.update({k: float(v) for k, v in config.get("token_rates", {}).items()})
    if any(not math.isfinite(v) or v <= 0 for v in result.values()):
        raise ValueError("Hyperliquid token conversion rates must be finite and positive")
    return result


def extend_spot_rates(conversion, response):
    """Fill missing token rates using spot marks keyed by the native market ID."""
    meta, contexts = response
    tokens = {int(token["index"]): token["name"] for token in meta["tokens"]}
    marks = {}
    for ctx in contexts:
        coin = ctx.get("coin")
        if not isinstance(coin, str) or not coin:
            continue
        try:
            mark = float(ctx.get("markPx"))
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(mark) and mark > 0:
            marks[coin] = mark

    # Keep explicit token_rates. The universe may contain holes or be ordered
    # differently to contexts, so neither list position is a price key.
    for pair in meta["universe"]:
        base, quote = (tokens.get(int(i)) for i in pair["tokens"])
        if not base or base in conversion or quote not in conversion:
            continue
        mark = marks.get(pair["name"]) or marks.get(f"@{pair['index']}")
        if mark is not None:
            value = mark * conversion[quote]
            if math.isfinite(value) and value > 0:
                conversion[base] = value


def normalize_fill(fill, account_id, config, cloid="", *, spot_pair=None):
    coin = str(fill["coin"])
    spot = is_spot_coin(coin)
    if spot and not spot_pair:
        raise ValueError(f"missing Hyperliquid spot metadata for {coin}")
    symbol = symbol_for(coin, config, spot_pair)
    rate = rates(config)
    quote = spot_pair[1] if spot else ("USDT" if symbol.endswith("USDT") else "USDC")
    asset = str(fill.get("feeToken") or ("" if spot else "USDC")).strip()
    px, qty, fee = float(fill["px"]), float(fill["sz"]), float(fill["fee"])
    if not all(math.isfinite(x) for x in (px, qty, fee)) or px <= 0 or qty <= 0:
        raise ValueError("invalid Hyperliquid executed price/quantity/fee")
    if fill["side"] not in {"B", "A"}:
        raise ValueError("unknown Hyperliquid side")
    if spot:
        rate = {name.upper(): value for name, value in rate.items()}
    if quote not in rate:
        raise ValueError(f"missing quote conversion rate for {quote}")
    price = px * rate[quote]
    fee_rate = price if spot and asset.upper() == spot_pair[0] else rate.get(asset.upper() if spot else asset)
    if fee != 0 and fee_rate is None:
        raise ValueError(f"missing fee conversion rate for {asset or '(feeToken missing)'}")
    stamp = int(fill["time"])
    order = MatchOrder(
        id=str(fill.get("cloid") or cloid or ""), system_id=str(fill["oid"]),
        side="BUY" if fill["side"] == "B" else "SELL", status="FILLED",
        price=price, quantity=qty, fee=fee * (fee_rate or 0.0),
        time_ms=stamp, fill_time=stamp, symbol=symbol, native_symbol=coin,
        market_type="spot" if spot else "futures", exchange="hyperliquid", account_id=account_id,
        account_scope="hyperliquid", execution_id=f"{stamp}:{fill['tid']}",
        fee_currency=asset, leg=config.get("leg", "hedge"),
        reference_sid=reference_sid_from_cloid(str(fill.get("cloid") or cloid or "")) or "")
    return asdict(order)


def normalize_order(update, config, spot_pair=None):
    o = update["order"]
    status = str(update["status"])
    symbol = symbol_for(o["coin"], config, spot_pair) if spot_pair else o["coin"].upper()
    return {"exchange": "hyperliquid", "s": symbol,
            "nativeSymbol": o["coin"], "i": str(o["oid"]), "c": o.get("cloid") or "",
            "S": "BUY" if o["side"] == "B" else "SELL", "p": o["limitPx"],
            "q": o.get("origSz", o["sz"]),
            "z": float(o.get("origSz", o["sz"])) - float(o["sz"]),
            "X": "NEW" if status == "open" else "FILLED" if status == "filled" else "CANCELED",
            "T": update.get("statusTimestamp", o.get("timestamp", 0))}
