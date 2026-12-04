"""Read-only Lighter mainnet account REST and WebSocket client."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import math
import sys
from collections.abc import AsyncIterator
from datetime import datetime, timezone

import aiohttp

REST_ORIGIN = "https://mainnet.zklighter.elliot.ai"
STREAM_URL = "wss://mainnet.zklighter.elliot.ai/stream"


class LighterError(RuntimeError):
    pass


def _index(value: int) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Lighter account_index must be a non-negative integer")
    return value


class LighterReadClient:
    def __init__(self, session: aiohttp.ClientSession, *, proxy: str | None = None) -> None:
        self.session = session
        self.proxy = proxy

    async def _get(self, path: str, params: dict, *, token: str = "") -> dict:
        headers = {"Authorization": token} if token else {}
        try:
            async with self.session.get(REST_ORIGIN + path, params=params, headers=headers,
                                        allow_redirects=False, proxy=self.proxy) as response:
                if response.status != 200:
                    raise LighterError(f"{path}: HTTP {response.status}")
                payload = await response.json(content_type=None)
        except (aiohttp.ClientError, TimeoutError, UnicodeError, ValueError) as exc:
            raise LighterError(f"{path}: {type(exc).__name__}") from None
        if not isinstance(payload, dict) or payload.get("code") != 200:
            code = payload.get("code") if isinstance(payload, dict) else None
            raise LighterError(f"{path}: Lighter code {code if type(code) is int else 'missing'}")
        return payload

    async def account(self, account_index: int) -> dict:
        return await self._get("/api/v1/account", {"by": "index", "value": str(_index(account_index))})

    async def position_funding(self, account_index: int, token: str, *, limit: int = 20,
                               cursor: str | None = None) -> dict:
        if not token or not token.strip():
            raise ValueError("A read-only Lighter token is required for the funding probe")
        params = {"account_index": _index(account_index), "limit": limit}
        if cursor:
            params["cursor"] = cursor
        return await self._get("/api/v1/positionFunding", params, token=token)

    async def account_stream(self, account_index: int, *, seconds: float | None = None) -> AsyncIterator[dict]:
        """Yield raw snapshots and updates until disconnect or the optional probe deadline."""
        if seconds is not None and (not math.isfinite(seconds) or seconds <= 0):
            raise ValueError("Lighter watch duration must be positive")
        index = _index(account_index)
        ack = False
        try:
            async with asyncio.timeout(seconds):
                async with asyncio.timeout(15) as ack_deadline:
                    async with self.session.ws_connect(STREAM_URL, proxy=self.proxy) as ws:
                        async for packet in self._account_packets(ws, index):
                            if not ack:
                                if packet["type"] != "subscribed/account_all":
                                    raise LighterError("Lighter account update arrived before subscription acknowledgement")
                                ack = True
                                ack_deadline.reschedule(None)
                            yield packet
        except TimeoutError:
            if not ack:
                raise LighterError("Lighter account subscription acknowledgement timed out") from None
        except (aiohttp.ClientError, ValueError) as exc:
            raise LighterError(f"Lighter WebSocket: {type(exc).__name__}") from None

    @staticmethod
    async def _account_packets(ws, index: int) -> AsyncIterator[dict]:
        while True:
            try:
                msg = await ws.receive(timeout=90)
            except TimeoutError:
                raise LighterError("Lighter WebSocket receive timed out") from None
            if msg.type in {aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSING}:
                raise LighterError("Lighter WebSocket closed")
            if msg.type == aiohttp.WSMsgType.ERROR:
                raise LighterError("Lighter WebSocket receive error")
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            packet = json.loads(msg.data)
            if not isinstance(packet, dict):
                raise LighterError("Lighter WebSocket returned a non-object payload")
            kind = packet.get("type")
            if kind == "connected":
                await ws.send_json({"type": "subscribe", "channel": f"account_all/{index}"})
            elif kind == "ping":
                await ws.send_json({"type": "pong"})
            elif kind in {"error", "shutdown"} or "error" in packet:
                code = packet.get("code")
                raise LighterError(f"Lighter WebSocket subscription rejected or closed (code={code if type(code) is int else '-'})")
            elif kind in {"subscribed/account_all", "update/account_all"}:
                if packet.get("channel") != f"account_all:{index}":
                    raise LighterError("Lighter WebSocket account index does not match subscription")
                yield packet


async def _probe(args) -> None:
    def emit(kind, payload):
        print(json.dumps({"kind": kind, "receivedAt": datetime.now(timezone.utc).isoformat(),
                          "data": payload}, ensure_ascii=True), flush=True)

    token = getpass.getpass("Lighter read-only token: ").strip() if args.funding else ""
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
        client = LighterReadClient(session)
        emit("account", await client.account(args.account_index))
        if args.funding:
            emit("positionFunding", await client.position_funding(args.account_index, token))
        if args.watch_seconds:
            async for packet in client.account_stream(args.account_index, seconds=args.watch_seconds):
                emit(packet["type"], packet)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("account_index", type=int)
    parser.add_argument("--watch-seconds", type=float, default=0)
    parser.add_argument("--funding", action="store_true", help="prompt locally for a read-only token")
    args = parser.parse_args()
    if args.account_index < 0 or not math.isfinite(args.watch_seconds) or args.watch_seconds < 0:
        parser.error("account_index and watch-seconds must be non-negative")
    try:
        asyncio.run(_probe(args))
    except (LighterError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
