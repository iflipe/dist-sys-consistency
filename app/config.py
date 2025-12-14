from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List, Optional

from dotenv import load_dotenv

load_dotenv()

DEFAULT_DELAY_PROBABILITY = 1 / 3
DEFAULT_DELAY_SECONDS = 20


@dataclass(frozen=True)
class PeerEndpoint:
    url: str
    server_id: Optional[int] = None


def _parse_peers(raw: str | None) -> List[PeerEndpoint]:
    if not raw:
        return []
    peers: List[PeerEndpoint] = []
    for item in raw.split(","):
        token = item.strip()
        if not token:
            continue
        if "=" in token:
            identifier, url = token.split("=", 1)
            peers.append(PeerEndpoint(url=url.strip(), server_id=int(identifier)))
        else:
            peers.append(PeerEndpoint(url=token))
    return peers


@dataclass
class ReplicationConfig:
    server_id: int = field(default_factory=lambda: int(os.getenv("SERVER_ID", "1")))
    peers: List[PeerEndpoint] = field(
        default_factory=lambda: _parse_peers(os.getenv("PEER_URLS"))
    )
    delay_probability: float = field(
        default_factory=lambda: float(
            os.getenv("REPLICATION_DELAY_PROBABILITY", DEFAULT_DELAY_PROBABILITY)
        )
    )
    delay_seconds: float = field(
        default_factory=lambda: float(
            os.getenv("REPLICATION_DELAY_SECONDS", DEFAULT_DELAY_SECONDS)
        )
    )


@dataclass
class AppConfig:
    mode: str
    replication: ReplicationConfig = field(default_factory=ReplicationConfig)

    @staticmethod
    def from_env(mode: str) -> "AppConfig":
        return AppConfig(mode=mode)
