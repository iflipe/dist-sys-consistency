from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import Dict, List, Optional

from .models import Message


class InMemoryMessageStore:
    def __init__(self) -> None:
        self._messages: Dict[int, Message] = {}
        self._lock = asyncio.Lock()

    async def add_message(self, message: Message) -> str:
        async with self._lock:
            if message.message_id in self._messages:
                return "duplicate"
            self._messages[message.message_id] = message
            return "stored"

    async def get_message(self, message_id: int) -> Optional[Message]:
        async with self._lock:
            return self._messages.get(message_id)

    async def list_messages(self) -> List[Message]:
        async with self._lock:
            return sorted(
                self._messages.values(),
                key=lambda msg: (msg.timestamp, msg.message_id),
            )

    async def size(self) -> int:
        async with self._lock:
            return len(self._messages)


class CausalMessageStore(InMemoryMessageStore):
    def __init__(self) -> None:
        super().__init__()
        self._pending: Dict[int, List[Message]] = defaultdict(list)

    async def add_message(self, message: Message) -> str:
        async with self._lock:
            if message.message_id in self._messages:
                return "duplicate"
            if (
                message.prev_message is not None
                and message.prev_message not in self._messages
            ):
                self._pending[message.prev_message].append(message)
                return "pending"
            self._insert_message(message)
            self._release_dependents(message.message_id)
            return "stored"

    def _insert_message(self, message: Message) -> None:
        self._messages[message.message_id] = message

    def _release_dependents(self, parent_id: int) -> None:
        dependents = self._pending.pop(parent_id, [])
        for dependent in dependents:
            if dependent.message_id in self._messages:
                continue
            if (
                dependent.prev_message is not None
                and dependent.prev_message not in self._messages
            ):
                # dependency still missing, push back for future processing
                self._pending[dependent.prev_message].append(dependent)
                continue
            self._insert_message(dependent)
            self._release_dependents(dependent.message_id)

    async def pending_messages(self) -> List[Message]:
        async with self._lock:
            return [msg for bucket in self._pending.values() for msg in bucket]
