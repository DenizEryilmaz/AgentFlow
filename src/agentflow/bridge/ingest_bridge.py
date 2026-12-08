"""DocFlow -> RagFlow document ingestion bridge, incremental CDC reconciler, and late-binding Odoo ACL."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from agentflow.core.crypto import canonical_digest
from agentflow.domain.contracts import (
    DocumentBindingRecord,
    EvidenceCitation,
    IngestDocumentRequest,
    IngestJobRecord,
    PrincipalBinding,
    ReconcileDocumentsResponse,
    utc_now,
)
from agentflow.erp.odoo_client import OdooBackend
from agentflow.integrations.http_clients import DocFlowHttpClient, RagFlowHttpClient
from agentflow.policy.engine import PolicyEngine


class DocumentIngestBridge:
    """Bridges corporate PDFs & Odoo `ir.attachment` files across DocFlow and RagFlow with live ACL safety."""

    def __init__(
        self,
        *,
        odoo: OdooBackend,
        docflow: DocFlowHttpClient,
        ragflow: RagFlowHttpClient,
    ) -> None:
        self.odoo = odoo
        self.docflow = docflow
        self.ragflow = ragflow
        self._policy = PolicyEngine()
        self._bindings_by_source: dict[UUID, DocumentBindingRecord] = {}
        self._company_corpora: dict[tuple[tuple[str, str, str], int], UUID] = {}
        self._jobs: dict[UUID, IngestJobRecord] = {}
        self._resource_scopes: dict[UUID, tuple[str, str, str]] = {}

    def get_company_corpus_id(self, principal: PrincipalBinding, company_id: int) -> UUID | None:
        return self._company_corpora.get((principal.resource_scope, company_id))

    def register_external_corpus(self, principal: PrincipalBinding, company_id: int, corpus_id: UUID) -> None:
        self._company_corpora[(principal.resource_scope, company_id)] = corpus_id

    def get_job(self, principal: PrincipalBinding, job_id: UUID) -> IngestJobRecord | None:
        if self._resource_scopes.get(job_id) != principal.resource_scope:
            return None
        return self._jobs.get(job_id)

    def list_bindings(self, principal: PrincipalBinding, company_id: int) -> list[DocumentBindingRecord]:
        return [
            b
            for source_id, b in self._bindings_by_source.items()
            if b.company_id == company_id and b.active
            and self._resource_scopes.get(source_id) == principal.resource_scope
        ]

    def get_binding_by_source(self, source_id: UUID) -> DocumentBindingRecord | None:
        return self._bindings_by_source.get(source_id)

    def dump_state(self) -> dict[str, Any]:
        return {
            "bindings": self._bindings_by_source,
            "company_corpora": self._company_corpora,
            "jobs": self._jobs,
            "resource_scopes": self._resource_scopes,
        }

    def restore_state(self, state: dict[str, Any]) -> None:
        self._bindings_by_source = state.get("bindings", {})
        self._company_corpora = state.get("company_corpora", {})
        self._jobs = state.get("jobs", {})
        self._resource_scopes = state.get("resource_scopes", {})

    async def ingest_document(
        self,
        *,
        principal: PrincipalBinding,
        req: IngestDocumentRequest,
        filename: str | None = None,
        content: bytes | None = None,
        mime_type: str = "application/pdf",
        trace_id: str,
        traceparent: str | None = None,
    ) -> IngestJobRecord:
        self._policy.assert_company_access(principal, req.company_id)
        await self.odoo.verify_identity(principal, req.company_id)

        linked_model = req.linked_odoo_model
        linked_res_id = req.linked_odoo_res_id

        if req.odoo_attachment_id is not None:
            att_meta, att_bytes = await self.odoo.get_attachment_bytes(
                principal, req.company_id, req.odoo_attachment_id
            )
            content = att_bytes
            filename = str(att_meta.get("name") or f"attachment_{req.odoo_attachment_id}.pdf")
            mime_type = str(att_meta.get("mimetype") or "application/pdf")
            if not linked_model and att_meta.get("res_model"):
                linked_model = str(att_meta["res_model"])
            if linked_res_id is None and att_meta.get("res_id"):
                linked_res_id = int(att_meta["res_id"])

        if not content:
            raise ValueError("Yüklenecek belge içeriği (`file` veya `odoo_attachment_id`) gerekli.")
        effective_filename = filename or "document.pdf"

        job = IngestJobRecord(
            company_id=req.company_id,
            status="packaging",
            trace_id=trace_id,
        )
        self._jobs[job.job_id] = job
        self._resource_scopes[job.job_id] = principal.resource_scope

        rev_meta: dict[str, Any] = {
            "family_code": (req.document_family or f"COMP{req.company_id}-{req.doc_type}").upper(),
            "revision_label": req.revision_label,
            "status": "approved",
        }
        if req.effective_from is not None:
            rev_meta["valid_from"] = req.effective_from.isoformat()
        if req.effective_to is not None:
            rev_meta["valid_to"] = req.effective_to.isoformat()

        doc_meta: dict[str, Any] = {
            "company_id": req.company_id,
            "title": req.title,
            "doc_type": req.doc_type,
            "partner_id": req.partner_id,
            "odoo_attachment_id": req.odoo_attachment_id,
            "linked_odoo_model": linked_model,
            "linked_odoo_res_id": linked_res_id,
            "revision_metadata": rev_meta,
        }

        try:
            src = await self.docflow.upload_source(
                bearer_token=principal.docflow_token,
                filename=effective_filename,
                content=content,
                mime_type=mime_type,
                classification=req.classification,
                metadata=doc_meta,
                traceparent=traceparent,
            )
            source_id = UUID(str(src["source_id"]))
            df_job, manifest = await self.docflow.create_and_wait_processing_job(
                bearer_token=principal.docflow_token,
                source_id=source_id,
                traceparent=traceparent,
            )
            package_id = UUID(str(manifest["package_id"]))
            quality_status = str(manifest.get("quality_status", "ready"))

            job = job.model_copy(
                update={
                    "status": "indexing",
                    "docflow_source_id": source_id,
                    "docflow_job_id": UUID(str(df_job["job_id"])),
                    "docflow_package_id": package_id,
                    "quality_status": quality_status,
                    "updated_at": utc_now(),
                }
            )
            self._jobs[job.job_id] = job

            corpus = await self.ragflow.ensure_company_corpus(
                bearer_token=principal.ragflow_token,
                company_id=req.company_id,
                scope_id=canonical_digest(principal.resource_scope)[:12],
                docflow_base_url=self.docflow.base_url,
                quality_policy=req.quality_policy,
                traceparent=traceparent,
            )
            corpus_id = UUID(str(corpus["corpus_id"]))
            self.register_external_corpus(principal, req.company_id, corpus_id)

            sync_job = await self.ragflow.sync_packages(
                bearer_token=principal.ragflow_token,
                corpus_id=corpus_id,
                package_ids=[package_id],
                reconcile_deletions=False,
                traceparent=traceparent,
            )
            snap_raw = sync_job.get("produced_snapshot_id")
            snapshot_id = UUID(str(snap_raw)) if snap_raw else None

            binding = DocumentBindingRecord(
                company_id=req.company_id,
                title=req.title,
                filename=effective_filename,
                doc_type=req.doc_type,
                odoo_attachment_id=req.odoo_attachment_id,
                linked_odoo_model=linked_model,
                linked_odoo_res_id=linked_res_id,
                partner_id=req.partner_id,
                document_family=rev_meta["family_code"],
                revision_label=req.revision_label,
                effective_from=req.effective_from,
                effective_to=req.effective_to,
                docflow_source_id=source_id,
                docflow_package_id=package_id,
                quality_status=quality_status,
                rag_corpus_id=corpus_id,
                rag_snapshot_id=snapshot_id,
            )
            self._bindings_by_source[source_id] = binding
            self._resource_scopes[source_id] = principal.resource_scope

            job = job.model_copy(
                update={
                    "status": "succeeded",
                    "rag_corpus_id": corpus_id,
                    "rag_sync_job_id": UUID(str(sync_job["job_id"])),
                    "rag_snapshot_id": snapshot_id,
                    "binding_id": binding.binding_id,
                    "updated_at": utc_now(),
                }
            )
            self._jobs[job.job_id] = job
            return job
        except Exception as exc:
            job = job.model_copy(
                update={
                    "status": "failed",
                    "error_detail": str(exc),
                    "updated_at": utc_now(),
                }
            )
            self._jobs[job.job_id] = job
            raise

    async def reconcile_odoo_attachments(
        self,
        *,
        principal: PrincipalBinding,
        company_id: int,
        traceparent: str | None = None,
    ) -> ReconcileDocumentsResponse:
        """Incremental deletion/revocation CDC: purge attachments deleted or unshared in Odoo."""
        self._policy.assert_company_access(principal, company_id)
        await self.odoo.verify_identity(principal, company_id)

        checked = 0
        revoked = 0
        removed_sources: list[UUID] = []
        updated_corpora: set[UUID] = set()

        for source_id, binding in list(self._bindings_by_source.items()):
            if (
                not binding.active or binding.company_id != company_id
                or self._resource_scopes.get(source_id) != principal.resource_scope
            ):
                continue
            if binding.odoo_attachment_id is None:
                continue
            checked += 1
            still_accessible = await self.odoo.can_read_record(
                principal,
                company_id,
                model="ir.attachment",
                res_id=binding.odoo_attachment_id,
            )
            if not still_accessible:
                await self.ragflow.delete_source(
                    bearer_token=principal.ragflow_token,
                    corpus_id=binding.rag_corpus_id,
                    source_id=source_id,
                    traceparent=traceparent,
                )
                await self.docflow.delete_source(
                    bearer_token=principal.docflow_token,
                    source_id=source_id,
                    traceparent=traceparent,
                )
                self._bindings_by_source[source_id] = binding.model_copy(update={"active": False})
                revoked += 1
                removed_sources.append(source_id)
                updated_corpora.add(binding.rag_corpus_id)

        return ReconcileDocumentsResponse(
            company_id=company_id,
            checked_bindings=checked,
            revoked_bindings=revoked,
            removed_docflow_sources=removed_sources,
            updated_rag_corpora=sorted(updated_corpora, key=str),
        )

    async def can_read_source(self, principal: PrincipalBinding, company_id: int, source_id: UUID) -> bool:
        binding = self._bindings_by_source.get(source_id)
        if binding is None:
            # External sources are filtered by RagFlow under the caller's bearer token.
            return True
        if (
            not binding.active or binding.company_id != company_id
            or self._resource_scopes.get(source_id) != principal.resource_scope
        ):
            return False
        if binding.odoo_attachment_id is not None and not await self.odoo.can_read_record(
            principal, company_id, model="ir.attachment", res_id=binding.odoo_attachment_id,
        ):
            return False
        if binding.linked_odoo_model and binding.linked_odoo_res_id is not None:
            return await self.odoo.can_read_record(
                principal, company_id, model=binding.linked_odoo_model, res_id=binding.linked_odoo_res_id,
            )
        return True

    async def filter_citations_late_binding_acl(
        self,
        *,
        principal: PrincipalBinding,
        company_id: int,
        raw_citations: list[dict[str, Any]],
    ) -> list[EvidenceCitation]:
        """Verify live Odoo record read permission before surfacing any ERP-linked citation."""
        verified: list[EvidenceCitation] = []
        for raw in raw_citations:
            source_id = UUID(str(raw["source_id"]))
            if not await self.can_read_source(principal, company_id, source_id):
                continue
            binding = self._bindings_by_source.get(source_id)
            linked_model = binding.linked_odoo_model if binding else None
            linked_res_id = binding.linked_odoo_res_id if binding else None

            cid = UUID(str(raw["citation_id"]))
            flags = list(raw.get("quality_flags") or [])
            if binding and binding.quality_status == "needs_review" and "needs_review" not in flags:
                flags.append("needs_review")

            verified.append(
                EvidenceCitation(
                    citation_id=cid,
                    source_id=source_id,
                    package_id=UUID(str(raw["package_id"])),
                    chunk_id=str(raw.get("chunk_id")) if raw.get("chunk_id") is not None else None,
                    filename=str(raw.get("filename", "document.pdf")),
                    page_number=int(raw.get("page_number", 1)),
                    printed_page_label=raw.get("printed_page_label"),
                    section_path=list(raw.get("section_path") or []),
                    bboxes=list(raw.get("bboxes") or []),
                    quote=str(raw.get("quote", "")),
                    score=float(raw.get("score", 0.0)),
                    quality_flags=flags,
                    preview_url=f"/v1/citations/{cid}/preview",
                    linked_odoo_model=linked_model,
                    linked_odoo_res_id=linked_res_id,
                )
            )
        return verified
