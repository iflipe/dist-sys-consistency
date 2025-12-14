from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict


@dataclass
class LamportClock:
    server_id: int
    value: int = 0

    def tick(self) -> int:
        self.value += 1
        return self.value

    def update(self, other_value: int) -> int:
        self.value = max(self.value, other_value) + 1
        return self.value

    def read(self) -> int:
        return self.value


@dataclass
class VectorClock:
    server_id: int
    values: Dict[int, int] = field(default_factory=dict)

    def snapshot(self) -> Dict[int, int]:
        return dict(self.values)

    def local_tick(self, lamport_value: int) -> Dict[int, int]:
        self.values[self.server_id] = lamport_value
        return self.snapshot()

    def merge(self, incoming: Dict[int, int]) -> Dict[int, int]:
        for server, ts in incoming.items():
            current = self.values.get(server, 0)
            if ts > current:
                self.values[server] = ts
        return self.snapshot()

    def dominates(self, other: Dict[int, int]) -> bool:
        for server, ts in other.items():
            if self.values.get(server, 0) < ts:
                return False
        return True
