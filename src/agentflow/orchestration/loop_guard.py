"""Loop prevention, duplicate tool-call suppression, and bounded execution budget."""

from __future__ import annotations

import time
from typing import Any
from uuid import UUID

from agentflow.core.crypto import canonical_digest
from agentflow.domain.contracts import ToolStepTrace


class LoopBudgetExceededError(RuntimeError):
    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class LoopGuard:
    """Prevents small local models from repeating identical tool calls or exceeding step/time budgets."""

    def __init__(
        self,
        *,
        max_steps: int = 6,
        max_wall_clock_ms: float = 45_000.0,
    ) -> None:
        self.max_steps = max_steps
        self.max_wall_clock_ms = max_wall_clock_ms
        self._started = time.monotonic()
        self._seen_calls: set[tuple[str, str]] = set()
        self.traces: list[ToolStepTrace] = []

    def check_budget(self) -> None:
        if len(self.traces) >= self.max_steps:
            raise LoopBudgetExceededError(
                f"Ajan adım sınırı ({self.max_steps}) aşıldı; döngü güvenli biçimde durduruldu."
            )
        elapsed_ms = (time.monotonic() - self._started) * 1000.0
        if elapsed_ms > self.max_wall_clock_ms:
            raise LoopBudgetExceededError(
                f"Ajan çalışma süresi bütçesi ({int(self.max_wall_clock_ms)} ms) aşıldı."
            )

    def should_execute(self, tool_name: str, args: dict[str, Any]) -> tuple[bool, str]:
        self.check_budget()
        digest = canonical_digest({"tool": tool_name, "args": args})
        key = (tool_name, digest)
        if key in self._seen_calls:
            return False, digest
        self._seen_calls.add(key)
        return True, digest

    def record_step(
        self,
        *,
        node_name: str,
        tool_name: str,
        args_digest: str,
        args_summary: dict[str, Any],
        latency_ms: float,
        device: str = "cpu",
        vram_budget_mb: int = 0,
        erp_record_refs: list[str] | None = None,
        citation_ids: list[UUID] | None = None,
        status: str = "ok",
        note: str = "",
    ) -> ToolStepTrace:
        step = ToolStepTrace(
            step_index=len(self.traces),
            node_name=node_name,
            tool_name=tool_name,
            args_digest=args_digest,
            args_summary=args_summary,
            latency_ms=round(max(0.0, latency_ms), 3),
            device="cuda" if device == "cuda" else "cpu",
            vram_budget_mb=vram_budget_mb,
            erp_record_refs=erp_record_refs or [],
            citation_ids=citation_ids or [],
            status=status,  # type: ignore[arg-type]
            note=note,
        )
        self.traces.append(step)
        return step
