"""AgentFlow: Human-in-the-loop Odoo ERP operations agent built on GPUFlow, DocFlow, and RagFlow."""

from __future__ import annotations

from typing import Final

__version__ = "0.1.0"

# Hard architectural invariant: AgentFlow NEVER executes ERP writes autonomously.
AUTO_EXECUTE_ENABLED: Final[bool] = False

__all__ = ["AUTO_EXECUTE_ENABLED", "__version__"]
