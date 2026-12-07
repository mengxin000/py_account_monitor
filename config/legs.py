"""Resolve account-local exchange leg configuration."""
import math
import re
from .credentials import credential_pair


def resolve_legs(values):
    if "legs" not in values:
        return values
    legs = values["legs"]
    if not isinstance(legs, dict) or not 1 <= len(legs) <= 2:
        raise ValueError("legs must contain one or two named legs")
    result = dict(values)
    result.update(spot={"mode": "none"}, futures={"mode": "none"}, usdm={}, hyperliquid={"enabled": False}, okx={"enabled": False}, bybit={"enabled": False, "categories": []}, lighter={"enabled": False})
    used = set()
    pm_pair = None
    for name, leg in legs.items():
        if not isinstance(leg, dict):
            raise ValueError(f"leg {name} must be an object")
        exchange, market = leg.get("exchange"), leg.get("market")
        if exchange == "hyperliquid" and market in {"spot", "perp", "auto"}:
            if "hyperliquid" in used:
                raise ValueError("only one Hyperliquid account is supported per monitoring account")
            result["hyperliquid"] = {**leg, "enabled": True, "leg": name}
            used.add("hyperliquid")
        elif exchange == "lighter" and market == "perp":
            if "lighter" in used:
                raise ValueError("only one Lighter account is supported per monitoring account")
            index = leg.get("account_index")
            if type(index) is not int or index < 0:
                raise ValueError(f"leg {name}: Lighter account_index must be a non-negative integer")
            interval = leg.get("rest_interval_seconds", 60)
            if type(interval) not in (int, float) or not math.isfinite(interval) or interval <= 0:
                raise ValueError(f"leg {name}: Lighter rest_interval_seconds must be positive and finite")
            result["lighter"] = {"enabled": True, "account_index": index, "rest_interval_seconds": interval}
            used.add("lighter")
        elif exchange == "okx" and market in {"spot", "margin", "perp", "futures"}:
            inst_type = {"spot": "SPOT", "margin": "MARGIN", "perp": "SWAP", "futures": "FUTURES"}[market]
            settings = {**values.get("okx", {}), **leg.get("credentials", {}), **leg, "enabled": True}
            for key in ("exchange", "market", "credentials", "inst_types"):
                settings.pop(key, None)
            if "okx" in used:
                previous = {k: v for k, v in result["okx"].items() if k != "inst_types"}
                if previous != settings:
                    raise ValueError("two OKX legs must share identical account credentials and valuation settings")
                if inst_type in result["okx"]["inst_types"]:
                    raise ValueError("duplicate OKX market leg")
                result["okx"]["inst_types"].append(inst_type)
            else:
                result["okx"] = {**settings, "inst_types": [inst_type]}
                used.add("okx")
        elif exchange == "bybit" and market in {"spot", "linear"}:
            credentials = leg.get("credentials", {})
            settings = {**values.get("bybit", {}), **credentials, **leg}
            for key in ("exchange", "market", "credentials"):
                settings.pop(key, None)
            if "bybit" in used:
                previous = {k: v for k, v in result["bybit"].items() if k not in {"categories", "enabled"}}
                comparable = {k: v for k, v in settings.items() if k not in {"categories", "enabled"}}
                if previous != comparable:
                    raise ValueError("two Bybit legs must share identical account credentials")
                category = market
                if category in result["bybit"]["categories"]:
                    raise ValueError("duplicate Bybit market leg")
                result["bybit"]["categories"].append(category)
            else:
                result["bybit"] = {**settings, "enabled": True, "categories": [market]}
                used.add("bybit")
        elif exchange == "binance" and market in {"spot", "pm_margin", "usdm", "pm_um"}:
            kind = "spot" if market in {"spot", "pm_margin"} else "futures"
            if kind in used:
                raise ValueError(f"duplicate Binance {kind} leg")
            settings = {**leg.get("credentials", {}), **leg, "mode": market}
            result[kind] = settings
            if market in {"pm_margin", "pm_um"}:
                pair = credential_pair([settings])
                if pair[0] is not None:
                    if pm_pair is not None:
                        if pair[:2] != pm_pair[:2] or (pair[2] != pm_pair[2] and "auto" not in (pair[2], pm_pair[2])):
                            raise ValueError("PM margin and PM futures share one connection; their credentials must agree")
                        if pair[2] == "auto":
                            pair = (pair[0], pair[1], pm_pair[2])
                    pm_pair = pair
                    # Explicit legs override legacy top-level credentials.
                    for key in ("api_key_env", "secret_key_env", "key_type_env", "apiKey", "secKey"):
                        result.pop(key, None)
                    result.update(api_key=pair[0], secret_key=pair[1], key_type=pair[2])
            if market == "usdm":
                result["usdm"] = settings
            used.add(kind)
        else:
            raise ValueError(f"unsupported leg {name}: {exchange}/{market}")
    return result


def validate_hyperliquid(config):
    if not config.get("enabled", False):
        return
    if config.get("market", "perp") not in {"spot", "perp", "auto"}:
        raise ValueError("hyperliquid.market must be spot, perp or auto")
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", config.get("address", "")):
        raise ValueError("hyperliquid.address must be the actual 0x account/subaccount address")
    rate = float(config.get("usdc_to_usdt", 1))
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("hyperliquid.usdc_to_usdt must be positive")
