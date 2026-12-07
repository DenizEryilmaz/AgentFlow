"""ERP integration exports."""

from .odoo_client import (
    ALLOWED_MODEL_FIELDS,
    InMemoryOdooBackend,
    OdooBackend,
    OdooJson2Client,
    OdooRpcError,
)

__all__ = [
    "ALLOWED_MODEL_FIELDS",
    "InMemoryOdooBackend",
    "OdooBackend",
    "OdooJson2Client",
    "OdooRpcError",
]
