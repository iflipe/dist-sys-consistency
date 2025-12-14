from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional

from pydantic import BaseModel, ConfigDict, Field


@dataclass(slots=True)
class Message:
    message_id: int
    server_id: int
    author: str
    content: str
    timestamp: int
    prev_message: Optional[int]
    vector_clock: Dict[int, int]

    def to_dict(self) -> Dict[str, object]:
        return {
            "id": self.message_id,
            "server_id": self.server_id,
            "author": self.author,
            "content": self.content,
            "timestamp": self.timestamp,
            "prev_message": self.prev_message,
            "vector_clock": self.vector_clock,
        }

    @staticmethod
    def from_dict(payload: Dict[str, object]) -> "Message":
        return Message(
            message_id=int(payload["id"]),
            server_id=int(payload["server_id"]),
            author=str(payload["author"]),
            content=str(payload["content"]),
            timestamp=int(payload["timestamp"]),
            prev_message=int(payload["prev_message"])
            if payload.get("prev_message") is not None
            else None,
            vector_clock={
                int(k): int(v) for k, v in dict(payload.get("vector_clock", {})).items()
            },
        )


class CreateMessageRequest(BaseModel):
    author: str = Field(..., min_length=1)
    content: str = Field(..., min_length=1)
    prev_message: Optional[int] = None
    explicit_id: Optional[int] = Field(None, alias="id")

    model_config = ConfigDict(populate_by_name=True)


class MessageResponse(BaseModel):
    id: int
    server_id: int
    author: str
    content: str
    timestamp: int
    prev_message: Optional[int]
    vector_clock: Dict[int, int]


class ReplicationEnvelope(BaseModel):
    message: MessageResponse
    origin_server: int
    via: list[int] = Field(default_factory=list)
