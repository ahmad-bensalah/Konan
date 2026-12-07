"""HTTP client for Apache Spark Master Web UI JSON API and Spark History Server."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass
class SparkConfig:
    master_ui_url: str
    history_url: str = ""
    timeout_seconds: float = 8.0

    @property
    def configured(self) -> bool:
        return bool(self.master_ui_url.strip() or self.history_url.strip())

    @property
    def primary_endpoint(self) -> str:
        return self.history_url.strip() or self.master_ui_url.strip()

    @classmethod
    def from_env(cls) -> SparkConfig:
        return cls(
            master_ui_url=os.environ.get("SPARK_MASTER_UI_URL", "http://localhost:8081").strip().rstrip("/"),
            history_url=os.environ.get("SPARK_HISTORY_URL", "").strip().rstrip("/"),
            timeout_seconds=float(os.environ.get("SPARK_TIMEOUT_SECONDS", "8.0")),
        )


class SparkClientError(RuntimeError):
    """Raised when Spark REST API calls fail or return invalid payloads."""


class SparkClient:
    """Safe, timeout-bounded read-only client for Spark cluster & history metadata."""

    def __init__(self, config: SparkConfig | None = None) -> None:
        self.config = config or SparkConfig.from_env()

    def _get_json(self, url: str) -> Any:
        try:
            with httpx.Client(timeout=self.config.timeout_seconds) as client:
                resp = client.get(url, headers={"Accept": "application/json"})
        except httpx.RequestError as exc:
            raise SparkClientError(f"Unable to reach Spark at {url}: {type(exc).__name__}") from exc

        if resp.status_code >= 400:
            raise SparkClientError(f"Spark API returned HTTP {resp.status_code} for {url}.")
        try:
            return resp.json()
        except ValueError as exc:
            raise SparkClientError(f"Invalid JSON returned by Spark API for {url}.") from exc

    def master_status(self) -> dict[str, Any]:
        if not self.config.master_ui_url:
            raise SparkClientError("SPARK_MASTER_UI_URL is not configured.")
        data = self._get_json(f"{self.config.master_ui_url}/json/")
        if not isinstance(data, dict):
            raise SparkClientError("Unexpected Spark master JSON payload.")
        return data

    def history_applications(self, limit: int = 50) -> list[dict[str, Any]]:
        if not self.config.history_url:
            return []
        data = self._get_json(f"{self.config.history_url}/api/v1/applications?limit={limit}")
        return list(data) if isinstance(data, list) else []

    def history_jobs(self, app_id: str) -> list[dict[str, Any]]:
        if not self.config.history_url:
            return []
        data = self._get_json(f"{self.config.history_url}/api/v1/applications/{app_id}/jobs")
        return list(data) if isinstance(data, list) else []
