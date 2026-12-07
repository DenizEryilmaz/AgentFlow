"""Integration tests verifying GPUFlow 8 GB VRAM admission, model eviction, checkpointing, and JSONL traces."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from agentflow.orchestration.gpuflow_adapters import AgentFlowGpuOrchestrator


def test_gpuflow_8gb_single_gpu_ocr_rag_and_ollama_co_residency_without_oom(tmp_path: Path) -> None:
    """
    Combined peak VRAM of DocFlow OCR (2200 MB) + RagFlow (800 MB) + Ollama (5312 MB) + 384 MB reserve
    = 8696 MB > 8192 MB (RTX 5060 8 GB). GPUFlow ResourceAwarePolicy must admit and evict cleanly with 0 OOM.
    """
    orch = AgentFlowGpuOrchestrator(
        state_dir=tmp_path / "gpuflow_state",
        total_vram_mb=8192,
        total_ram_mb=16384,
    )
    run_id = uuid4()
    report, trace_path = orch.execute_run_dag(
        run_id=run_id,
        playbook="payables_contract_check",
        llm_model="qwen2.5:7b-instruct-q4_K_M",
        has_rag_stage=True,
        include_background_ocr=True,
        summary_payload={"overcharge_eur": "2800.00"},
    )

    assert report.status == "completed"
    assert not report.failed_tasks
    assert report.model_unloads >= 1  # Confirms eviction occurred to fit within 8192 MB VRAM!
    assert set(report.execution_order) == {
        "scope_and_pin",
        "docflow_ocr_prepare",
        "ragflow_hybrid_retrieve",
        "agent_constrained_synthesis",
        "deterministic_decimal_verify",
    }
    assert trace_path.is_file()
    trace_events = [
        json.loads(line)
        for line in trace_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(trace_events) >= 5

    # Re-running identical DAG with the same run_id restores all 5 verified stages from StageCheckpointStore!
    report_cached, _ = orch.execute_run_dag(
        run_id=run_id,
        playbook="payables_contract_check",
        llm_model="qwen2.5:7b-instruct-q4_K_M",
        has_rag_stage=True,
        include_background_ocr=True,
        summary_payload={"overcharge_eur": "2800.00"},
    )
    assert report_cached.status == "completed"
    assert report_cached.cache_hits == 5
