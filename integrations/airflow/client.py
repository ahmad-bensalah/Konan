"""HTTP client for the Apache Airflow Stable REST API (/api/v1)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass
class AirflowConfig:
    base_url: str
    username: str = ""
    password: str = ""
    token: str = ""
    timeout_seconds: float = 8.0

    @property
    def configured(self) -> bool:
        return bool(self.base_url.strip())

    @classmethod
    def from_env(cls) -> AirflowConfig:
        return cls(
            base_url=os.environ.get("AIRFLOW_BASE_URL", "http://localhost:8080").strip().rstrip("/"),
            username=os.environ.get("AIRFLOW_USERNAME", "admin").strip(),
            password=os.environ.get("AIRFLOW_PASSWORD", "admin").strip(),
            token=os.environ.get("AIRFLOW_API_TOKEN", "").strip(),
            timeout_seconds=float(os.environ.get("AIRFLOW_TIMEOUT_SECONDS", "8.0")),
        )


class AirflowClientError(RuntimeError):
    """Raised when Airflow REST API calls fail or return unexpected payloads."""


class AirflowClient:
    """Safe, timeout-bounded REST client for Airflow metadata (read-only)."""

    def __init__(self, config: AirflowConfig | None = None) -> None:
        self.config = config or AirflowConfig.from_env()

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.config.token:
            headers["Authorization"] = f"Bearer {self.config.token}"
        return headers

    def _auth(self) -> tuple[str, str] | None:
        if self.config.token:
            return None
        if self.config.username:
            return (self.config.username, self.config.password)
        return None

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if not self.config.configured:
            raise AirflowClientError("AIRFLOW_BASE_URL is not configured.")
        url = f"{self.config.base_url}{path}"
        try:
            with httpx.Client(
                timeout=self.config.timeout_seconds,
                headers=self._headers(),
                auth=self._auth(),
            ) as client:
                resp = client.get(url, params=params)
        except httpx.RequestError as exc:
            raise AirflowClientError(f"Unable to reach Airflow at {self.config.base_url}: {type(exc).__name__}") from exc

        if resp.status_code == 401:
            raise AirflowClientError("Airflow authentication failed (401 Unauthorized).")
        if resp.status_code == 403:
            raise AirflowClientError("Airflow access denied (403 Forbidden).")
        if resp.status_code >= 400:
            raise AirflowClientError(f"Airflow API returned HTTP {resp.status_code} for {path}.")
        try:
            data = resp.json()
        except ValueError as exc:
            raise AirflowClientError(f"Invalid JSON returned by Airflow API for {path}.") from exc
        if not isinstance(data, dict):
            raise AirflowClientError(f"Unexpected Airflow API response type for {path}.")
        return data

    def health(self) -> dict[str, Any]:
        return self._get("/api/v1/health")

    def list_dags(self, limit: int = 100, offset: int = 0) -> list[dict[str, Any]]:
        data = self._get("/api/v1/dags", params={"limit": limit, "offset": offset})
        return list(data.get("dags") or [])

    def get_dag_details(self, dag_id: str) -> dict[str, Any]:
        return self._get(f"/api/v1/dags/{dag_id}/details")

    def list_tasks(self, dag_id: str) -> list[dict[str, Any]]:
        data = self._get(f"/api/v1/dags/{dag_id}/tasks")
        return list(data.get("tasks") or [])

    def list_dag_runs(self, dag_id: str, limit: int = 25, offset: int = 0) -> list[dict[str, Any]]:
        data = self._get(
            f"/api/v1/dags/{dag_id}/dagRuns",
            params={"limit": limit, "offset": offset, "order_by": "-execution_date"},
        )
        return list(data.get("dag_runs") or [])

    def list_task_instances(self, dag_id: str, dag_run_id: str) -> list[dict[str, Any]]:
        data = self._get(f"/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances")
        return list(data.get("task_instances") or [])
