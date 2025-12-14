from __future__ import annotations

import pytest

from app.config import ReplicationConfig
from app.models import (
    CreateMessageRequest,
    Message,
    MessageResponse,
    ReplicationEnvelope,
)
from app.services import ConsistencyMode, build_service


@pytest.mark.asyncio
async def test_eventual_allows_reply_without_parent():
    # Arrange two servers with eventual consistency
    service = build_service(
        ReplicationConfig(
            server_id=2, peers=[], delay_probability=0.0, delay_seconds=0.0
        ),
        ConsistencyMode.EVENTUAL,
    )

    parent_id = 100
    reply = Message(
        message_id=200,
        server_id=3,
        author="carol",
        content="reply before parent",
        timestamp=5,
        prev_message=parent_id,
        vector_clock={3: 5},
    )

    envelope = ReplicationEnvelope(
        message=MessageResponse(**reply.to_dict()),
        origin_server=reply.server_id,
        via=[],
    )

    # Act - ingest reply before the parent arrives
    message, should_propagate = await service.ingest_replica(envelope)

    # Assert - message accepted, visible in feed even without parent
    assert message is not None
    assert should_propagate is True
    feed = await service.fetch_feed()
    assert [item.message_id for item in feed] == [reply.message_id]


@pytest.mark.asyncio
async def test_causal_holds_reply_until_parent_received():
    service = build_service(
        ReplicationConfig(
            server_id=5, peers=[], delay_probability=0.0, delay_seconds=0.0
        ),
        ConsistencyMode.CAUSAL,
    )

    parent_id = 501
    reply = Message(
        message_id=777,
        server_id=6,
        author="dave",
        content="waiting on parent",
        timestamp=2,
        prev_message=parent_id,
        vector_clock={6: 2},
    )

    envelope = ReplicationEnvelope(
        message=MessageResponse(**reply.to_dict()),
        origin_server=reply.server_id,
        via=[],
    )

    message, should_propagate = await service.ingest_replica(envelope)

    assert message is not None  # accepted for replication
    assert should_propagate is True

    feed = await service.fetch_feed()
    assert feed == []  # hidden until parent arrives

    pending = await service.pending_replies()
    assert [item.message_id for item in pending] == [reply.message_id]

    parent = Message(
        message_id=parent_id,
        server_id=7,
        author="erin",
        content="original post",
        timestamp=1,
        prev_message=None,
        vector_clock={7: 3},
    )

    parent_envelope = ReplicationEnvelope(
        message=MessageResponse(**parent.to_dict()),
        origin_server=parent.server_id,
        via=[],
    )

    await service.ingest_replica(parent_envelope)

    feed_after = await service.fetch_feed()
    assert [item.message_id for item in feed_after] == [
        parent.message_id,
        reply.message_id,
    ]


@pytest.mark.asyncio
async def test_vector_clock_merges_on_replica():
    service = build_service(
        ReplicationConfig(
            server_id=10, peers=[], delay_probability=0.0, delay_seconds=0.0
        ),
        ConsistencyMode.EVENTUAL,
    )

    payload = Message(
        message_id=42,
        server_id=1,
        author="alice",
        content="hello",
        timestamp=7,
        prev_message=None,
        vector_clock={1: 7, 2: 4},
    )

    envelope = ReplicationEnvelope(
        message=MessageResponse(**payload.to_dict()),
        origin_server=payload.server_id,
        via=[],
    )

    await service.ingest_replica(envelope)
    local_message = await service.create_local_message(
        CreateMessageRequest(author="local", content="follow-up"),
    )

    assert local_message.vector_clock[1] == 7
    assert local_message.vector_clock[2] == 4
    assert local_message.vector_clock[10] >= 1
