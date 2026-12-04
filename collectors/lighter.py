"""Opt-in Lighter collection; raw account payloads only."""
import asyncio
import logging
from contextlib import aclosing
from datetime import datetime

import aiohttp

try:
    from ..connections.lighter import LighterError, LighterReadClient
except ImportError:
    from connections.lighter import LighterError, LighterReadClient


class LighterCollector:
    def __init__(self, account_id, store, *, account_index, rest_interval_seconds, proxy=None):
        self.account_id = account_id
        self.store = store
        self.account_index = account_index
        self.rest_interval_seconds = rest_interval_seconds
        self.proxy = proxy
        self.logger = logging.getLogger(f"account_monitor.{account_id}.lighter")

    async def _append(self, source, event_type, snapshot, payload):
        received = datetime.now()
        await asyncio.to_thread(self.store.append, "lighter/callbacks.jsonl", {
            "exchange": "lighter",
            "source": source,
            "accountScope": "perp",
            "recordType": "lighter_account_callback",
            "accountId": self.account_id,
            "accountIndex": self.account_index,
            "receivedTime": received.isoformat(timespec="microseconds"),
            "eventType": event_type,
            "isSnapshot": snapshot,
            "data": payload,
        }, now=received)

    @staticmethod
    async def _wait(stop, delay):
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            pass

    async def _stream_loop(self, client, stop):
        delay = 3
        while not stop.is_set():
            try:
                async with aclosing(client.account_stream(self.account_index)) as stream:
                    async for packet in stream:
                        kind = packet["type"]
                        snapshot = kind == "subscribed/account_all"
                        await self._append("lighter_stream", kind, snapshot, packet)
                        if snapshot:
                            self.logger.info("Lighter account stream subscribed index=%s", self.account_index)
                        else:
                            delay = 3
            except (LighterError, OSError) as exc:
                self.logger.warning("Lighter account stream interrupted: %s; retry in %ss", exc, delay)
            await self._wait(stop, delay)
            delay = min(delay * 2, 30)

    async def _rest_loop(self, client, stop):
        ready = False
        while not stop.is_set():
            try:
                payload = await client.account(self.account_index)
                await self._append("lighter_rest", "account", True, payload)
                if not ready:
                    self.logger.info("Lighter account REST ready index=%s", self.account_index)
                    ready = True
            except (LighterError, OSError) as exc:
                self.logger.warning("Lighter account REST snapshot failed: %s", exc)
                ready = False
            await self._wait(stop, self.rest_interval_seconds)

    async def run(self, stop):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
            client = LighterReadClient(session, proxy=self.proxy)
            rest = asyncio.create_task(self._rest_loop(client, stop))
            stream = asyncio.create_task(self._stream_loop(client, stop))
            shutdown = asyncio.create_task(stop.wait())
            tasks = (rest, stream, shutdown)
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
