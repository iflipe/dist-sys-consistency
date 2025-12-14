from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, HTTPException, status

from .models import CreateMessageRequest, MessageResponse, ReplicationEnvelope
from .services import ConsistencyMode, MessageService


def create_router(service: MessageService, mode: ConsistencyMode) -> APIRouter:
    router = APIRouter(
        prefix=f"/{mode.value}", tags=[f"{mode.value.title()} Consistency"]
    )

    @router.post(
        "/messages", response_model=MessageResponse, status_code=status.HTTP_201_CREATED
    )
    async def post_message(
        payload: CreateMessageRequest, background: BackgroundTasks
    ) -> MessageResponse:
        try:
            message = await service.create_local_message(payload)
        except ValueError as exc:  # pragma: no cover - defensive branch
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)
            ) from exc
        background.add_task(service.propagate, message)
        return MessageResponse(**message.to_dict())

    @router.get("/feed", response_model=list[MessageResponse])
    async def get_feed() -> list[MessageResponse]:
        messages = await service.fetch_feed()
        return [MessageResponse(**message.to_dict()) for message in messages]

    @router.post("/replicate", status_code=status.HTTP_202_ACCEPTED)
    async def accept_replication(
        envelope: ReplicationEnvelope, background: BackgroundTasks
    ) -> dict[str, str]:
        message, should_propagate = await service.ingest_replica(envelope)
        if should_propagate and message is not None:
            background.add_task(service.propagate, message, envelope.via)
            return {"status": "accepted"}
        return {"status": "duplicate"}

    if mode is ConsistencyMode.CAUSAL:

        @router.get("/pending", response_model=list[MessageResponse])
        async def view_pending() -> list[MessageResponse]:
            pending = await service.pending_replies()
            return [MessageResponse(**message.to_dict()) for message in pending]

    return router
