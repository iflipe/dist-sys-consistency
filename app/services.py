from __future__ import annotations

import asyncio
from enum import Enum
from typing import List, Optional

from .clocks import LamportClock, VectorClock
from .config import ReplicationConfig
from .models import CreateMessageRequest, Message, ReplicationEnvelope
from .replication import Replicator
from .storage import CausalMessageStore, InMemoryMessageStore


class ConsistencyMode(str, Enum):
    EVENTUAL = "eventual"
    CAUSAL = "causal"


class MessageService:
    def __init__(
        self,
        config: ReplicationConfig,
        mode: ConsistencyMode,
        store: InMemoryMessageStore,
    ) -> None:
        self._config = config
        self._mode = mode
        self._store = store
        self._replicator = Replicator(config, mode.value)
        self._lamport = LamportClock(server_id=config.server_id)
        self._vector = VectorClock(server_id=config.server_id)
        self._local_sequence = 0
        self._lock = asyncio.Lock()

    async def create_local_message(self, payload: CreateMessageRequest) -> Message:
        async with self._lock:
            message_id = payload.explicit_id or self._generate_id()
            timestamp = self._lamport.tick()
            vector = self._vector.local_tick(timestamp)
            message = Message(
                message_id=message_id,
                server_id=self._config.server_id,
                author=payload.author,
                content=payload.content,
                timestamp=timestamp,
                prev_message=payload.prev_message,
                vector_clock=vector,
            )
        await self._store.add_message(message)
        return message

    async def ingest_replica(
        self, envelope: ReplicationEnvelope
    ) -> tuple[Optional[Message], bool]:
        message = Message.from_dict(envelope.message.model_dump())
        async with self._lock:
            self._lamport.update(message.timestamp)
            self._vector.merge(message.vector_clock)
            self._vector.local_tick(self._lamport.read())
        outcome = await self._store.add_message(message)
        should_propagate = outcome != "duplicate"
        return (message if should_propagate else None, should_propagate)

    async def propagate(
        self, message: Message, via: Optional[List[int]] = None
    ) -> None:
        await self._replicator.propagate(message, via=via)

    async def fetch_feed(self) -> List[Message]:
        return await self._store.list_messages()

    async def pending_replies(self) -> List[Message]:
        if isinstance(self._store, CausalMessageStore):
            return await self._store.pending_messages()
        return []

    def _generate_id(self) -> int:
        self._local_sequence += 1
        return self._config.server_id * 1_000_000 + self._local_sequence


def build_service(config: ReplicationConfig, mode: ConsistencyMode) -> MessageService:
    if mode is ConsistencyMode.CAUSAL:
        store: InMemoryMessageStore = CausalMessageStore()
    else:
        store = InMemoryMessageStore()
    return MessageService(config=config, mode=mode, store=store)
