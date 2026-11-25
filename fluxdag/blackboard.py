"""Versioned shared blackboard with optimistic/exclusive lease locking for FluxDAG."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from typing import Any


class LeaseError(Exception):
    """Raised when a node attempts a lease or commit operation on a key held by another node."""


def _utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat()


def _compute_checksum(content: Any) -> str:
    """Compute a deterministic SHA-256 hex digest for arbitrary JSON-serializable or string content."""
    if isinstance(content, str):
        payload = content.encode("utf-8")
    elif isinstance(content, bytes):
        payload = content
    else:
        payload = json.dumps(content, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


@dataclass
class ArtifactVersion:
    """Immutable snapshot of a single committed version of a blackboard artifact."""

    artifact_id: str
    version: int
    author_node: str
    content: Any
    checksum: str
    timestamp: str = field(default_factory=_utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the artifact version to a JSON-compatible dictionary."""
        return {
            "artifact_id": self.artifact_id,
            "version": self.version,
            "author_node": self.author_node,
            "content": self.content,
            "checksum": self.checksum,
            "timestamp": self.timestamp,
        }


class VersionedBlackboard:
    """Shared versioned artifact store with per-key lease locking and an audit event log."""

    def __init__(self) -> None:
        self._artifacts: dict[str, list[ArtifactVersion]] = {}
        self._leases: dict[str, str] = {}
        self._events: list[dict[str, Any]] = []

    def _log_event(self, event_type: str, **details: Any) -> None:
        self._events.append(
            {
                "type": event_type,
                "timestamp": _utc_now_iso(),
                **details,
            }
        )

    def acquire_lease(self, key: str, node_id: str) -> bool:
        """Acquire an exclusive write lease on `key` for `node_id`, raising LeaseError if held elsewhere."""
        holder = self._leases.get(key)
        if holder is not None and holder != node_id:
            raise LeaseError(f"Lease for '{key}' is currently held by '{holder}'")
        self._leases[key] = node_id
        self._log_event("lease_acquired", key=key, node_id=node_id)
        return True

    def release_lease(self, key: str, node_id: str) -> bool:
        """Release the lease on `key` held by `node_id`, raising LeaseError if held by another node."""
        holder = self._leases.get(key)
        if holder is None:
            return False
        if holder != node_id:
            raise LeaseError(
                f"Lease for '{key}' is held by '{holder}', cannot be released by '{node_id}'"
            )
        del self._leases[key]
        self._log_event("lease_released", key=key, node_id=node_id)
        return True

    def commit_artifact(self, key: str, node_id: str, content: Any) -> ArtifactVersion:
        """Commit a new version of `key`, checking lease ownership and logging the event."""
        holder = self._leases.get(key)
        if holder is not None and holder != node_id:
            raise LeaseError(
                f"Cannot commit '{key}' as '{node_id}': lease is held by '{holder}'"
            )

        versions = self._artifacts.setdefault(key, [])
        next_version = len(versions) + 1
        checksum = _compute_checksum(content)
        artifact = ArtifactVersion(
            artifact_id=key,
            version=next_version,
            author_node=node_id,
            content=content,
            checksum=checksum,
        )
        versions.append(artifact)
        self._log_event(
            "artifact_committed",
            key=key,
            version=next_version,
            node_id=node_id,
            checksum=checksum,
        )
        return artifact

    def read_artifact(self, key: str, version: int | None = None) -> ArtifactVersion | None:
        """Read the latest version of `key`, or a specific 1-indexed `version` if provided."""
        versions = self._artifacts.get(key)
        if not versions:
            return None
        if version is None:
            return versions[-1]
        for artifact in versions:
            if artifact.version == version:
                return artifact
        return None

    def list_artifacts(self) -> dict[str, ArtifactVersion]:
        """Return a mapping of each artifact key to its latest committed ArtifactVersion."""
        return {
            key: versions[-1]
            for key, versions in self._artifacts.items()
            if versions
        }

    def get_leases(self) -> dict[str, str]:
        """Return a snapshot of active leases (`key -> holder_node_id`)."""
        return dict(self._leases)

    def get_events(self) -> list[dict[str, Any]]:
        """Return a copy of the blackboard audit event log."""
        return [dict(event) for event in self._events]

    def to_dict(self) -> dict[str, Any]:
        """Serialize artifacts, active leases, and events to a JSON-compatible dictionary."""
        return {
            "artifacts": {
                key: [v.to_dict() for v in versions]
                for key, versions in self._artifacts.items()
            },
            "latest": {
                key: versions[-1].to_dict()
                for key, versions in self._artifacts.items()
                if versions
            },
            "leases": self.get_leases(),
            "events": self.get_events(),
        }
