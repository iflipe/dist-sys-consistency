from __future__ import annotations

import os

from dotenv import load_dotenv
from fastapi import FastAPI

from .factory import create_app
from .services import ConsistencyMode

load_dotenv()


def resolve_mode() -> ConsistencyMode:
    raw = os.getenv("CONSISTENCY_MODE", ConsistencyMode.EVENTUAL.value).lower()
    try:
        return ConsistencyMode(raw)
    except ValueError as exc:  # pragma: no cover - defensive branch
        raise RuntimeError(f"Unknown consistency mode '{raw}'") from exc


app: FastAPI = create_app(resolve_mode())
