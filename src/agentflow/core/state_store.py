"""PostgreSQL snapshot storage for AgentFlow's single-writer service process."""

from __future__ import annotations

import json
import os
from typing import Any


class PostgresStateStore:
    """Persist one complete service snapshot atomically in PostgreSQL.

    AgentFlow currently runs as one API process. This store makes request state survive
    process restarts; deployments with multiple API workers need row-level repositories
    and distributed job claiming before they can safely scale horizontally.
    """

    def __init__(self, database_url: str) -> None:
        try:
            from sqlalchemy.ext.asyncio import create_async_engine
            from sqlalchemy import text
        except ImportError as exc:  # pragma: no cover - depends on optional deployment extra
            raise RuntimeError("PostgreSQL persistence needs the 'postgres' extra.") from exc

        url = database_url
        if url.startswith("postgresql://"):
            url = "postgresql+asyncpg://" + url.removeprefix("postgresql://")
        self._engine = create_async_engine(url, pool_pre_ping=True)
        self._text = text

    async def initialize(self) -> None:
        async with self._engine.begin() as conn:
            await conn.execute(
                self._text(
                    "CREATE TABLE IF NOT EXISTS agentflow_state ("
                    "state_key VARCHAR(64) PRIMARY KEY, payload TEXT NOT NULL, "
                    "updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
                )
            )

    async def load(self) -> dict[str, Any] | None:
        async with self._engine.connect() as conn:
            result = await conn.execute(
                self._text("SELECT payload FROM agentflow_state WHERE state_key = 'service'")
            )
            row = result.first()
        return json.loads(row[0]) if row else None

    async def save(self, state: dict[str, Any]) -> None:
        payload = json.dumps(state, ensure_ascii=False, separators=(",", ":"))
        async with self._engine.begin() as conn:
            await conn.execute(
                self._text(
                    "INSERT INTO agentflow_state (state_key, payload, updated_at) "
                    "VALUES ('service', :payload, NOW()) "
                    "ON CONFLICT (state_key) DO UPDATE "
                    "SET payload = EXCLUDED.payload, updated_at = NOW()"
                ),
                {"payload": payload},
            )

    async def close(self) -> None:
        await self._engine.dispose()


def state_store_from_env() -> PostgresStateStore | None:
    database_url = os.getenv("AGENTFLOW_DB_URL", "").strip()
    return PostgresStateStore(database_url) if database_url else None
