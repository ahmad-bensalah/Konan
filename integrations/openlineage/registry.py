"""Persistent OpenLineage event store and integration sync registry."""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from integrations.openlineage.models import NormalizedEvent
from integrations.openlineage.normalizer import normalize_event

ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_EVENTS_DIR = ROOT / "data" / "openlineage"
DEFAULT_STATE_FILE = ROOT / "data" / "integrations_state.json"


@dataclass
class IntegrationStatus:
    name: str
    configured: bool = False
    connected: bool = False
    endpoint: str = ""
    last_sync_at: str | None = None
    last_success_at: str | None = None
    last_error: str | None = None
    counts: dict[str, int] = field(default_factory=dict)


class IntegrationRegistry:
    """Tracks synchronization status, timestamps, and non-secret endpoints per platform."""

    def __init__(self, state_file: Path | None = None) -> None:
        self.state_file = state_file or Path(os.environ.get("KONAN_INTEGRATIONS_STATE", DEFAULT_STATE_FILE))
        self._lock = threading.Lock()

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self.state_file.exists():
            return {}
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def _save(self, data: dict[str, dict[str, Any]]) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
        tmp.replace(self.state_file)

    def get(self, name: str) -> IntegrationStatus:
        with self._lock:
            raw = self._load().get(name) or {}
        return IntegrationStatus(
            name=name,
            configured=bool(raw.get("configured", False)),
            connected=bool(raw.get("connected", False)),
            endpoint=str(raw.get("endpoint") or ""),
            last_sync_at=raw.get("last_sync_at"),
            last_success_at=raw.get("last_success_at"),
            last_error=raw.get("last_error"),
            counts=dict(raw.get("counts") or {}),
        )

    def record_sync(
        self,
        name: str,
        *,
        configured: bool,
        connected: bool,
        endpoint: str,
        counts: dict[str, int] | None = None,
        error: str | None = None,
    ) -> IntegrationStatus:
        now = time.strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            data = self._load()
            prev = data.get(name) or {}
            entry = {
                "name": name,
                "configured": configured,
                "connected": connected,
                "endpoint": endpoint,
                "last_sync_at": now,
                "last_success_at": now if error is None else prev.get("last_success_at"),
                "last_error": error,
                "counts": counts if counts is not None else dict(prev.get("counts") or {}),
            }
            data[name] = entry
            self._save(data)
        return IntegrationStatus(**entry)

    def all(self) -> dict[str, IntegrationStatus]:
        return {name: self.get(name) for name in ("airflow", "spark", "dbt")}


class OpenLineageEventStore:
    """Thread-safe JSONL spool for OpenLineage events emitted by Airflow and Spark."""

    def __init__(self, events_dir: Path | None = None) -> None:
        self.events_dir = events_dir or Path(os.environ.get("OPENLINEAGE_EVENTS_DIR", DEFAULT_EVENTS_DIR))
        self._lock = threading.Lock()

    def _seen_keys_path(self) -> Path:
        return self.events_dir / ".seen_keys.json"

    def _load_seen(self) -> set[str]:
        p = self._seen_keys_path()
        if not p.exists():
            return set()
        try:
            return set(json.loads(p.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            return set()

    def _save_seen(self, seen: set[str]) -> None:
        p = self._seen_keys_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(sorted(seen)), encoding="utf-8")
        tmp.replace(p)

    def append_raw(self, raw_events: list[dict[str, Any]]) -> tuple[list[NormalizedEvent], int]:
        """Validate, deduplicate, and persist OpenLineage events; returns `(new_events, skipped_duplicates)`."""
        normalized: list[NormalizedEvent] = []
        duplicates = 0
        with self._lock:
            seen = self._load_seen()
            self.events_dir.mkdir(parents=True, exist_ok=True)
            for raw in raw_events:
                ev = normalize_event(raw)
                if ev.dedup_key in seen:
                    duplicates += 1
                    continue
                seen.add(ev.dedup_key)
                target_file = self.events_dir / f"{ev.platform}_events.jsonl"
                with target_file.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(raw, ensure_ascii=False) + "\n")
                normalized.append(ev)
            self._save_seen(seen)
        return normalized, duplicates

    def read_events(self, platform: str | None = None) -> list[NormalizedEvent]:
        """Read and deduplicate all OpenLineage events from the events directory."""
        if not self.events_dir.exists():
            return []
        files = sorted(self.events_dir.rglob("*.json*"))
        seen: set[str] = set()
        events: list[NormalizedEvent] = []
        for path in files:
            if path.name.startswith("."):
                continue
            try:
                text = path.read_text(encoding="utf-8").strip()
            except OSError:
                continue
            if not text:
                continue
            raw_items: list[dict[str, Any]] = []
            if path.suffix == ".jsonl":
                for line in text.splitlines():
                    line = line.strip()
                    if line:
                        try:
                            obj = json.loads(line)
                            if isinstance(obj, dict):
                                raw_items.append(obj)
                        except ValueError:
                            continue
            else:
                try:
                    obj = json.loads(text)
                    if isinstance(obj, dict):
                        raw_items.append(obj)
                    elif isinstance(obj, list):
                        raw_items.extend(x for x in obj if isinstance(x, dict))
                except ValueError:
                    continue

            for raw in raw_items:
                if "run" not in raw or "job" not in raw:
                    continue
                try:
                    ev = normalize_event(raw)
                except Exception:
                    continue
                if platform and ev.platform != platform:
                    continue
                if ev.dedup_key in seen:
                    continue
                seen.add(ev.dedup_key)
                events.append(ev)
        return events


def status_to_dict(s: IntegrationStatus) -> dict[str, Any]:
    return asdict(s)
