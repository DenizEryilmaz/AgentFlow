"""OIDC access-token validation through the configured provider user-info endpoint."""

from __future__ import annotations

import json
import os
from typing import Any
from urllib.parse import urlparse

import httpx

from agentflow.domain.contracts import PrincipalBinding


class OidcAuthenticationError(RuntimeError):
    pass


class OidcPrincipalAuthenticator:
    """Validate bearer tokens remotely, then map the verified subject to ERP scopes."""

    def __init__(self, *, userinfo_url: str, issuer: str, profiles_json: str) -> None:
        parsed = urlparse(userinfo_url)
        if parsed.scheme != "https" and parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("OIDC_USERINFO_URL must use HTTPS outside localhost.")
        profiles = json.loads(profiles_json)
        if not isinstance(profiles, dict) or not profiles:
            raise ValueError("AGENTFLOW_OIDC_PRINCIPALS_JSON must be a non-empty JSON object.")
        self.userinfo_url = userinfo_url
        self.issuer = issuer.rstrip("/")
        self.profiles = profiles

    def configured_principals(self) -> list[PrincipalBinding]:
        """Return trusted authorization mappings so queued jobs survive an API restart."""
        configured: list[PrincipalBinding] = []
        default_odoo_url = os.getenv("ODOO_URL", "http://127.0.0.1:18069")
        default_database = os.getenv("ODOO_DATABASE", "agentflow_erp")
        default_docflow_token = os.getenv("AGENTFLOW_DOCFLOW_TOKEN", "")
        default_ragflow_token = os.getenv("AGENTFLOW_RAGFLOW_TOKEN", "")
        for subject, profile in self.profiles.items():
            if not isinstance(subject, str) or not isinstance(profile, dict):
                raise ValueError("OIDC principal mappings must be keyed by subject.")
            if not (profile.get("docflow_token") or default_docflow_token):
                raise ValueError(f"OIDC subject {subject!r} has no DocFlow bearer token mapping.")
            if not (profile.get("ragflow_token") or default_ragflow_token):
                raise ValueError(f"OIDC subject {subject!r} has no RagFlow bearer token mapping.")
            configured.append(
                PrincipalBinding.model_validate(
                    {
                        **profile,
                        "subject": subject,
                        "name": profile.get("name") or subject,
                        "issuer": self.issuer,
                        "odoo_url": profile.get("odoo_url") or default_odoo_url,
                        "odoo_database": profile.get("odoo_database") or default_database,
                    "docflow_token": profile.get("docflow_token") or default_docflow_token,
                    "ragflow_token": profile.get("ragflow_token") or default_ragflow_token,
                    }
                )
            )
        return configured

    @classmethod
    def from_env(cls) -> OidcPrincipalAuthenticator:
        userinfo_url = os.getenv("AGENTFLOW_OIDC_USERINFO_URL", "").strip()
        issuer = os.getenv("AGENTFLOW_OIDC_ISSUER", "").strip()
        profiles = os.getenv("AGENTFLOW_OIDC_PRINCIPALS_JSON", "").strip()
        if not userinfo_url or not issuer or not profiles:
            raise ValueError(
                "OIDC mode requires AGENTFLOW_OIDC_USERINFO_URL, "
                "AGENTFLOW_OIDC_ISSUER and AGENTFLOW_OIDC_PRINCIPALS_JSON."
            )
        return cls(userinfo_url=userinfo_url, issuer=issuer, profiles_json=profiles)

    async def resolve(self, access_token: str) -> PrincipalBinding:
        try:
            async with httpx.AsyncClient(timeout=5.0, trust_env=False, follow_redirects=False) as client:
                response = await client.get(
                    self.userinfo_url,
                    headers={"Authorization": f"Bearer {access_token}"},
                )
            if response.status_code != 200:
                raise OidcAuthenticationError("OIDC provider rejected the access token.")
            claims: dict[str, Any] = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise OidcAuthenticationError("OIDC provider could not validate the access token.") from exc

        subject = claims.get("sub")
        profile = self.profiles.get(subject) if isinstance(subject, str) else None
        if not isinstance(profile, dict):
            raise OidcAuthenticationError("OIDC subject has no AgentFlow ERP authorization mapping.")
        try:
            return PrincipalBinding.model_validate(
                {
                    **profile,
                    "subject": subject,
                    "name": claims.get("name") or claims.get("preferred_username") or subject,
                    "issuer": self.issuer,
                    "odoo_url": profile.get("odoo_url") or os.getenv("ODOO_URL", "http://127.0.0.1:18069"),
                    "odoo_database": profile.get("odoo_database") or os.getenv("ODOO_DATABASE", "agentflow_erp"),
                    "docflow_token": profile.get("docflow_token") or os.getenv("AGENTFLOW_DOCFLOW_TOKEN", ""),
                    "ragflow_token": profile.get("ragflow_token") or os.getenv("AGENTFLOW_RAGFLOW_TOKEN", ""),
                }
            )
        except Exception as exc:
            raise OidcAuthenticationError("OIDC principal mapping is invalid.") from exc
