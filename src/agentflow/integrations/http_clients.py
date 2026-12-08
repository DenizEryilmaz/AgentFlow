"""Pure HTTP clients for DocFlow (port 14000) and RagFlow (port 14100) with W3C trace propagation."""

from __future__ import annotations

import asyncio
from datetime import date
import json
from typing import Any
from uuid import UUID, uuid4

import httpx


class DownstreamHttpError(RuntimeError):
    def __init__(self, service: str, status_code: int, code: str, detail: str) -> None:
        super().__init__(f"[{service}] HTTP {status_code} ({code}): {detail}")
        self.service = service
        self.status_code = status_code
        self.code = code
        self.detail = detail


def _parse_problem(service: str, resp: httpx.Response) -> DownstreamHttpError:
    try:
        body = resp.json()
        code = str(body.get("code", "DOWNSTREAM_ERROR"))
        detail = str(body.get("detail", resp.text))
    except Exception:
        code = "DOWNSTREAM_ERROR"
        detail = resp.text
    return DownstreamHttpError(service, resp.status_code, code, detail)


class DocFlowHttpClient:
    """Strictly HTTP-isolated client for DocFlow `/v1/sources` and `/v1/packages`."""

    def __init__(
        self,
        *,
        base_url: str = "http://127.0.0.1:14000",
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._transport = transport
        self._timeout = timeout

    def _headers(
        self,
        bearer_token: str,
        *,
        traceparent: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, str]:
        h = {"Authorization": f"Bearer {bearer_token}"}
        if traceparent:
            h["traceparent"] = traceparent
        if idempotency_key:
            h["Idempotency-Key"] = idempotency_key
        return h

    async def upload_source(
        self,
        *,
        bearer_token: str,
        filename: str,
        content: bytes,
        mime_type: str = "application/pdf",
        classification: str = "internal",
        metadata: dict[str, Any] | None = None,
        traceparent: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.post(
                "/v1/sources",
                headers=self._headers(
                    bearer_token,
                    traceparent=traceparent,
                    idempotency_key=idempotency_key or f"src-{uuid4()}",
                ),
                files={"file": (filename, content, mime_type)},
                data={
                    "classification": classification,
                    "metadata_json": json.dumps(metadata or {}, ensure_ascii=False),
                },
            )
        if not resp.is_success:
            raise _parse_problem("docflow", resp)
        return dict(resp.json())

    async def create_and_wait_processing_job(
        self,
        *,
        bearer_token: str,
        source_id: UUID,
        profile: str = "adaptive",
        traceparent: str | None = None,
        idempotency_key: str | None = None,
        poll_interval_sec: float = 0.05,
        max_polls: int = 200,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            create_resp = await client.post(
                f"/v1/sources/{source_id}/processing-jobs",
                headers=self._headers(
                    bearer_token,
                    traceparent=traceparent,
                    idempotency_key=idempotency_key or f"job-{uuid4()}",
                ),
                json={"profile": profile, "force_reprocess": False},
            )
            if not create_resp.is_success:
                raise _parse_problem("docflow", create_resp)
            job = dict(create_resp.json())
            job_id = job["job_id"]

            for _ in range(max_polls):
                if job.get("status") in ("succeeded", "failed", "cancelled"):
                    break
                await asyncio.sleep(poll_interval_sec)
                poll_resp = await client.get(
                    f"/v1/processing-jobs/{job_id}",
                    headers=self._headers(bearer_token, traceparent=traceparent),
                )
                if not poll_resp.is_success:
                    raise _parse_problem("docflow", poll_resp)
                job = dict(poll_resp.json())

            if job.get("status") != "succeeded" or not job.get("package_id"):
                raise DownstreamHttpError(
                    "docflow",
                    502,
                    str(job.get("error_code") or "DOCFLOW_JOB_FAILED"),
                    str(job.get("error_detail") or f"Job ended in status={job.get('status')}"),
                )

            pkg_id = job["package_id"]
            pkg_resp = await client.get(
                f"/v1/packages/{pkg_id}",
                headers=self._headers(bearer_token, traceparent=traceparent),
            )
            if not pkg_resp.is_success:
                raise _parse_problem("docflow", pkg_resp)
            return job, dict(pkg_resp.json())

    async def delete_source(
        self,
        *,
        bearer_token: str,
        source_id: UUID,
        traceparent: str | None = None,
    ) -> None:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.delete(
                f"/v1/sources/{source_id}",
                headers=self._headers(bearer_token, traceparent=traceparent),
            )
        if resp.status_code != 404 and not resp.is_success:
            raise _parse_problem("docflow", resp)


class RagFlowHttpClient:
    """Strictly HTTP-isolated client for RagFlow `/v1/corpora`, `/v1/retrieve`, and `/v1/compare`."""

    def __init__(
        self,
        *,
        base_url: str = "http://127.0.0.1:14100",
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._transport = transport
        self._timeout = timeout

    def _headers(
        self,
        bearer_token: str,
        *,
        traceparent: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, str]:
        h = {"Authorization": f"Bearer {bearer_token}"}
        if traceparent:
            h["traceparent"] = traceparent
        if idempotency_key:
            h["Idempotency-Key"] = idempotency_key
        return h

    async def list_corpora(
        self,
        *,
        bearer_token: str,
        traceparent: str | None = None,
    ) -> list[dict[str, Any]]:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.get(
                "/v1/corpora",
                headers=self._headers(bearer_token, traceparent=traceparent),
            )
        if not resp.is_success:
            raise _parse_problem("ragflow", resp)
        return list(resp.json())

    async def ensure_company_corpus(
        self,
        *,
        bearer_token: str,
        company_id: int,
        scope_id: str,
        docflow_base_url: str,
        quality_policy: str = "allow_flagged",
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        code = f"COMPANY-{company_id}-{scope_id}-OPS"
        existing = await self.list_corpora(bearer_token=bearer_token, traceparent=traceparent)
        for corp in existing:
            if str(corp.get("code", "")).upper() == code.upper():
                return corp

        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.post(
                "/v1/corpora",
                headers=self._headers(
                    bearer_token,
                    traceparent=traceparent,
                    idempotency_key=f"ensure-corpus-{code}",
                ),
                json={
                    "code": code,
                    "title": f"Company {company_id} ERP Contracts & Policies",
                    "docflow_base_url": docflow_base_url,
                    "quality_policy": quality_policy,
                    "required_scope_fields": [],
                },
            )
        if not resp.is_success:
            raise _parse_problem("ragflow", resp)
        return dict(resp.json())

    async def sync_packages(
        self,
        *,
        bearer_token: str,
        corpus_id: UUID,
        package_ids: list[UUID] | None = None,
        reconcile_deletions: bool = True,
        traceparent: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.post(
                f"/v1/corpora/{corpus_id}/sync-jobs",
                headers=self._headers(
                    bearer_token,
                    traceparent=traceparent,
                    idempotency_key=idempotency_key or f"sync-{uuid4()}",
                ),
                json={
                    "package_ids": [str(p) for p in package_ids] if package_ids else None,
                    "reconcile_deletions": reconcile_deletions,
                },
            )
            if not resp.is_success:
                raise _parse_problem("ragflow", resp)
            job = dict(resp.json())
            job_id = job["job_id"]
            for _ in range(100):
                if job.get("status") in ("succeeded", "failed", "cancelled"):
                    break
                await asyncio.sleep(0.05)
                p_resp = await client.get(
                    f"/v1/sync-jobs/{job_id}",
                    headers=self._headers(bearer_token, traceparent=traceparent),
                )
                if not p_resp.is_success:
                    raise _parse_problem("ragflow", p_resp)
                job = dict(p_resp.json())
        if job.get("status") != "succeeded":
            raise DownstreamHttpError(
                "ragflow",
                502,
                str(job.get("error_code") or "RAGFLOW_SYNC_FAILED"),
                str(job.get("error_detail") or "Sync job failed"),
            )
        return job

    async def delete_source(
        self,
        *,
        bearer_token: str,
        corpus_id: UUID,
        source_id: UUID,
        traceparent: str | None = None,
    ) -> None:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.delete(
                f"/v1/corpora/{corpus_id}/sources/{source_id}",
                headers=self._headers(bearer_token, traceparent=traceparent),
            )
        if resp.status_code != 404 and not resp.is_success:
            raise _parse_problem("ragflow", resp)

    async def retrieve(
        self,
        *,
        bearer_token: str,
        corpus_id: UUID,
        query: str,
        snapshot_id: UUID | None = None,
        mode: str = "current",
        effective_date: date | None = None,
        family_code: str | None = None,
        top_k: int = 5,
        max_context_tokens: int = 1500,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        scope: dict[str, Any] = {}
        if family_code:
            scope["family_code"] = family_code
        payload: dict[str, Any] = {
            "corpus_id": str(corpus_id),
            "query": query,
            "mode": mode,
            "scope": scope,
            "top_k": top_k,
            "max_context_tokens": max_context_tokens,
        }
        if snapshot_id is not None:
            payload["snapshot_id"] = str(snapshot_id)
        if effective_date is not None:
            payload["effective_date"] = effective_date.isoformat()

        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.post(
                "/v1/retrieve",
                headers=self._headers(bearer_token, traceparent=traceparent),
                json=payload,
            )
        if not resp.is_success:
            raise _parse_problem("ragflow", resp)
        return dict(resp.json())

    async def compare_packages(
        self,
        *,
        bearer_token: str,
        corpus_id: UUID,
        base_package_id: UUID,
        target_package_id: UUID,
        traceparent: str | None = None,
    ) -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.post(
                "/v1/compare",
                headers=self._headers(bearer_token, traceparent=traceparent),
                json={
                    "corpus_id": str(corpus_id),
                    "base_package_id": str(base_package_id),
                    "target_package_id": str(target_package_id),
                },
            )
        if not resp.is_success:
            raise _parse_problem("ragflow", resp)
        return dict(resp.json())

    async def fetch_citation_preview(
        self,
        *,
        bearer_token: str,
        citation_id: UUID,
        traceparent: str | None = None,
    ) -> bytes:
        async with httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            resp = await client.get(
                f"/v1/citations/{citation_id}/preview",
                headers=self._headers(bearer_token, traceparent=traceparent),
            )
        if not resp.is_success:
            raise _parse_problem("ragflow", resp)
        return resp.content
