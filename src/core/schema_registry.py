"""Schema Registry REST client using httpx."""

from __future__ import annotations

from typing import Any

import httpx


class SchemaRegistryError(Exception):
    """Schema Registry operation failed."""

    def __init__(self, message: str, status_code: int | None = None, error_code: int | None = None):
        self.status_code = status_code
        self.error_code = error_code
        super().__init__(message)


class SchemaRegistryClient:
    """REST client for Confluent Schema Registry."""

    def __init__(self, url: str, auth: tuple[str, str] | None = None, token: str | None = None):
        self._url = url.rstrip("/")
        headers: dict[str, str] = {
            "Accept": "application/vnd.schemaregistry.v1+json",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._client = httpx.Client(
            base_url=self._url,
            headers=headers,
            auth=auth,
            timeout=30.0,
        )

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        """Send request and handle errors."""
        try:
            response = self._client.request(method, path, **kwargs)
        except httpx.ConnectError as e:
            raise SchemaRegistryError(f"Cannot connect to Schema Registry at {self._url}: {e}")
        except httpx.TimeoutException:
            raise SchemaRegistryError(f"Schema Registry request timed out: {method} {path}")

        if response.status_code == 404:
            data = response.json() if response.content else {}
            msg = data.get("message", f"Not found: {path}")
            raise SchemaRegistryError(msg, status_code=404, error_code=data.get("error_code"))

        if response.status_code >= 400:
            try:
                data = response.json()
                msg = data.get("message", response.text)
                error_code = data.get("error_code")
            except Exception:
                msg = response.text
                error_code = None
            raise SchemaRegistryError(msg, status_code=response.status_code, error_code=error_code)

        if response.status_code == 204:
            return None

        return response.json()

    # ─── Subjects ─────────────────────────────────────────────────────────────

    def list_subjects(self, deleted: bool = False) -> list[str]:
        """List all subjects."""
        params: dict[str, Any] = {}
        if deleted:
            params["deleted"] = "true"
        return self._request("GET", "/subjects", params=params)

    def get_versions(self, subject: str) -> list[int]:
        """List all version numbers for a subject."""
        return self._request("GET", f"/subjects/{subject}/versions")

    def get_schema(self, subject: str, version: str | int = "latest") -> dict[str, Any]:
        """Get schema by subject and version."""
        return self._request("GET", f"/subjects/{subject}/versions/{version}")

    def get_schema_by_id(self, schema_id: int) -> dict[str, Any]:
        """Get schema by global ID."""
        return self._request("GET", f"/schemas/ids/{schema_id}")

    # ─── Register & Compatibility ─────────────────────────────────────────────

    def register_schema(
        self,
        subject: str,
        schema_str: str,
        schema_type: str = "AVRO",
    ) -> dict[str, Any]:
        """Register a new schema under a subject. Returns {'id': <global_id>}."""
        body: dict[str, str] = {"schema": schema_str}
        if schema_type != "AVRO":
            body["schemaType"] = schema_type
        return self._request(
            "POST",
            f"/subjects/{subject}/versions",
            json=body,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )

    def test_compatibility(
        self,
        subject: str,
        schema_str: str,
        version: str | int = "latest",
        schema_type: str = "AVRO",
    ) -> dict[str, Any]:
        """Test schema compatibility. Returns {'is_compatible': bool}."""
        body: dict[str, str] = {"schema": schema_str}
        if schema_type != "AVRO":
            body["schemaType"] = schema_type
        return self._request(
            "POST",
            f"/compatibility/subjects/{subject}/versions/{version}",
            json=body,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )

    # ─── Delete ───────────────────────────────────────────────────────────────

    def delete_subject(self, subject: str, permanent: bool = False) -> Any:
        """Delete a subject (soft or hard)."""
        params: dict[str, str] = {}
        if permanent:
            params["permanent"] = "true"
        return self._request("DELETE", f"/subjects/{subject}", params=params)

    def delete_version(
        self, subject: str, version: str | int, permanent: bool = False
    ) -> Any:
        """Delete a specific version."""
        params: dict[str, str] = {}
        if permanent:
            params["permanent"] = "true"
        return self._request(
            "DELETE", f"/subjects/{subject}/versions/{version}", params=params
        )

    # ─── Config ───────────────────────────────────────────────────────────────

    def get_config(self, subject: str | None = None) -> dict[str, Any]:
        """Get compatibility level (global or per-subject)."""
        path = f"/config/{subject}" if subject else "/config"
        return self._request("GET", path)

    def set_config(self, level: str, subject: str | None = None) -> dict[str, Any]:
        """Set compatibility level (global or per-subject)."""
        path = f"/config/{subject}" if subject else "/config"
        return self._request(
            "PUT",
            path,
            json={"compatibility": level},
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )

    def close(self) -> None:
        """Close the HTTP client."""
        self._client.close()
