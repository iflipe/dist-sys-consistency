from __future__ import annotations

import asyncio
import random
from typing import Iterable, List, Optional

import httpx

from .config import PeerEndpoint, ReplicationConfig
from .models import Message, MessageResponse, ReplicationEnvelope


class Replicator:
    def __init__(self, config: ReplicationConfig, mode: str) -> None:
        self._config = config
        self._mode = mode

    async def propagate(
        self, message: Message, via: Optional[List[int]] = None
    ) -> None:
        if not self._config.peers:
            return
        via_chain = list(via or []) + [self._config.server_id]
        payload = ReplicationEnvelope(
            message=MessageResponse(**message.to_dict()),
            origin_server=message.server_id,
            via=via_chain,
        ).model_dump()
        send_tasks = [
            self._send(peer, payload) for peer in self._filtered_peers(via_chain)
        ]
        if send_tasks:
            await asyncio.gather(*send_tasks, return_exceptions=True)

    def _filtered_peers(self, via_chain: Iterable[int]) -> Iterable[PeerEndpoint]:
        visited = set(via_chain)
        for peer in self._config.peers:
            if peer.server_id is not None and peer.server_id in visited:
                continue
            yield peer

    async def _send(self, peer: PeerEndpoint, payload: dict) -> None:
        if random.random() < self._config.delay_probability:
            print(f"Delaying message to peer {peer.server_id} at {peer.url}")
            await asyncio.sleep(self._config.delay_seconds)
        url = peer.url.rstrip("/") + f"/{self._mode}/replicate"
        async with httpx.AsyncClient(timeout=5) as client:
            try:
                await client.post(url, json=payload)
            except httpx.HTTPError:
                # Silent drop keeps the demo simple; real code would log
                return
