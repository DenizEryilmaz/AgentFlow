"""JSON codec for restoring typed AgentFlow state from the database snapshot."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from agentflow.domain import contracts


def encode_state_value(value: Any) -> Any:
    if isinstance(value, UUID):
        return {"__agentflow_uuid__": str(value)}
    if isinstance(value, (date, datetime)):
        return {
            "__agentflow_date__": value.isoformat(),
            "datetime": isinstance(value, datetime),
        }
    if isinstance(value, BaseModel):
        return {
            "__agentflow_model__": type(value).__name__,
            "value": value.model_dump(mode="json"),
        }
    if isinstance(value, dict):
        return {"__agentflow_map__": [[encode_state_value(k), encode_state_value(v)] for k, v in value.items()]}
    if isinstance(value, tuple):
        return {"__agentflow_tuple__": [encode_state_value(v) for v in value]}
    if isinstance(value, list):
        return [encode_state_value(v) for v in value]
    return value


def decode_state_value(value: Any) -> Any:
    if isinstance(value, list):
        return [decode_state_value(v) for v in value]
    if not isinstance(value, dict):
        return value
    if "__agentflow_model__" in value:
        model_name = value["__agentflow_model__"]
        model_type = getattr(contracts, model_name, None)
        if not isinstance(model_type, type) or not issubclass(model_type, BaseModel):
            raise ValueError(f"Unknown persisted AgentFlow model: {model_name}")
        return model_type.model_validate(value["value"])
    if "__agentflow_uuid__" in value:
        return UUID(value["__agentflow_uuid__"])
    if "__agentflow_date__" in value:
        if value["datetime"]:
            return datetime.fromisoformat(value["__agentflow_date__"])
        return date.fromisoformat(value["__agentflow_date__"])
    if "__agentflow_tuple__" in value:
        return tuple(decode_state_value(v) for v in value["__agentflow_tuple__"])
    if "__agentflow_map__" in value:
        return {
            decode_state_value(k): decode_state_value(v)
            for k, v in value["__agentflow_map__"]
        }
    return {k: decode_state_value(v) for k, v in value.items()}
