"""Versioned shared blackboard with TTL-bound exact and file-glob lease locking."""

from __future__ import annotations

import fnmatch
import posixpath
import time
from typing import Any

from fluxdag.models import ArtifactVersion, LeaseRecord, compute_checksum, utc_now_iso

DEFAULT_LEASE_TTL_SECONDS = 300.0
_GLOB_CHARS = frozenset({"*", "?", "["})


class LeaseError(Exception):
    """Raised when a lease or commit conflicts with another active lease holder."""


def normalize_lease_key(key: str) -> str:
    """Normalize a lease key, normalizing POSIX paths for `file:` prefixed keys."""
    stripped = key.strip()
    if stripped.startswith("file:"):
        raw_path = stripped[5:].strip().replace("\\", "/")
        while raw_path.startswith("./"):
            raw_path = raw_path[2:]
        if not raw_path:
            return "file:"
        norm = posixpath.normpath(raw_path).lstrip("/")
        return f"file:{norm}"
    return stripped


def _has_glob(pattern: str) -> bool:
    return any(ch in pattern for ch in _GLOB_CHARS)


def _glob_prefix(pattern: str) -> str:
    idx = len(pattern)
    for ch in _GLOB_CHARS:
        pos = pattern.find(ch)
        if pos != -1 and pos < idx:
            idx = pos
    prefix = pattern[:idx]
    if "/" in prefix:
        return prefix.rsplit("/", 1)[0]
    return ""


def keys_conflict(key_a: str, key_b: str) -> bool:
    """Return True if two lease keys collide (exact match or overlapping `file:` path/glob)."""
    norm_a = normalize_lease_key(key_a)
    norm_b = normalize_lease_key(key_b)
    if norm_a == norm_b:
        return True

    if not (norm_a.startswith("file:") and norm_b.startswith("file:")):
        return False

    path_a = norm_a[5:]
    path_b = norm_b[5:]
    if not path_a or not path_b:
        return False

    # Directory prefix containment when either has trailing slash or exact dir match
    if path_a.startswith(path_b + "/") or path_b.startswith(path_a + "/"):
        return True

    glob_a = _has_glob(path_a)
    glob_b = _has_glob(path_b)
    if glob_a and not glob_b:
        return fnmatch.fnmatch(path_b, path_a) or path_b.startswith(path_a.rstrip("*/") + "/")
    if glob_b and not glob_a:
        return fnmatch.fnmatch(path_a, path_b) or path_a.startswith(path_b.rstrip("*/") + "/")
    if glob_a and glob_b:
        pref_a = _glob_prefix(path_a)
        pref_b = _glob_prefix(path_b)
        if not pref_a or not pref_b:
            return True
        return pref_a == pref_b or pref_a.startswith(pref_b + "/") or pref_b.startswith(pref_a + "/")
    return False


class VersionedBlackboard:
    """In-memory versioned artifact store with TTL + file-glob lease locking."""

    def __init__(self) -> None:
        self._artifacts: dict[str, list[ArtifactVersion]] = {}
        self._leases: dict[str, LeaseRecord] = {}
        self._events: list[dict[str, Any]] = []

    def _log_event(self, event_type: str, **details: Any) -> None:
        self._events.append({"type": event_type, "timestamp": utc_now_iso(), **details})

    def _purge_expired(self, now: float | None = None) -> None:
        ts = time.time() if now is None else now
        expired = [k for k, rec in self._leases.items() if rec.expires_at <= ts]
        for key in expired:
            rec = self._leases.pop(key)
            self._log_event("lease_expired", key=key, holder=rec.holder)

    def acquire_lease(
        self,
        key: str,
        node_id: str,
        ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS,
    ) -> bool:
        """Acquire or renew an exclusive TTL write lease on `key` for `node_id`."""
        now = time.time()
        self._purge_expired(now)
        norm_key = normalize_lease_key(key)
        for existing_key, rec in self._leases.items():
            if rec.holder != node_id and keys_conflict(norm_key, existing_key):
                raise LeaseError(
                    f"Lease conflict: '{norm_key}' overlaps '{existing_key}' held by '{rec.holder}'"
                )
        self._leases[norm_key] = LeaseRecord(
            key=norm_key,
            holder=node_id,
            acquired_at=now,
            expires_at=now + max(0.01, float(ttl_seconds)),
            ttl_seconds=float(ttl_seconds),
        )
        self._log_event("lease_acquired", key=norm_key, node_id=node_id, ttl_seconds=ttl_seconds)
        return True

    def release_lease(self, key: str, node_id: str) -> bool:
        """Release the lease on `key` held by `node_id`, raising LeaseError if held by another node."""
        self._purge_expired()
        norm_key = normalize_lease_key(key)
        rec = self._leases.get(norm_key)
        if rec is None:
            return False
        if rec.holder != node_id:
            raise LeaseError(
                f"Lease for '{norm_key}' is held by '{rec.holder}', cannot be released by '{node_id}'"
            )
        del self._leases[norm_key]
        self._log_event("lease_released", key=norm_key, node_id=node_id)
        return True

    def release_all_for(self, node_id: str) -> int:
        """Release every active lease held by `node_id`."""
        self._purge_expired()
        keys = [k for k, rec in self._leases.items() if rec.holder == node_id]
        for k in keys:
            del self._leases[k]
            self._log_event("lease_released", key=k, node_id=node_id)
        return len(keys)

    def commit_artifact(self, key: str, node_id: str, content: Any) -> ArtifactVersion:
        """Commit a new version of `key`, enforcing active lease conflicts."""
        self._purge_expired()
        norm_key = normalize_lease_key(key)
        for existing_key, rec in self._leases.items():
            if rec.holder != node_id and keys_conflict(norm_key, existing_key):
                raise LeaseError(
                    f"Cannot commit '{norm_key}' as '{node_id}': lease '{existing_key}' is held by '{rec.holder}'"
                )

        versions = self._artifacts.setdefault(norm_key, [])
        next_version = len(versions) + 1
        checksum = compute_checksum(content)
        artifact = ArtifactVersion(
            artifact_id=norm_key,
            version=next_version,
            author_node=node_id,
            content=content,
            checksum=checksum,
        )
        versions.append(artifact)
        self._log_event(
            "artifact_committed",
            key=norm_key,
            version=next_version,
            node_id=node_id,
            checksum=checksum,
        )
        return artifact

    def read_artifact(self, key: str, version: int | None = None) -> ArtifactVersion | None:
        norm_key = normalize_lease_key(key)
        versions = self._artifacts.get(norm_key)
        if not versions:
            return None
        if version is None:
            return versions[-1]
        for artifact in versions:
            if artifact.version == version:
                return artifact
        return None

    def list_artifacts(self) -> dict[str, ArtifactVersion]:
        return {k: v[-1] for k, v in self._artifacts.items() if v}

    def get_leases(self) -> dict[str, str]:
        self._purge_expired()
        return {k: rec.holder for k, rec in self._leases.items()}

    def get_lease_records(self) -> list[LeaseRecord]:
        self._purge_expired()
        return list(self._leases.values())

    def get_events(self) -> list[dict[str, Any]]:
        return [dict(event) for event in self._events]

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifacts": {k: [v.to_dict() for v in vers] for k, vers in self._artifacts.items()},
            "latest": {k: vers[-1].to_dict() for k, vers in self._artifacts.items() if vers},
            "leases": self.get_leases(),
            "lease_records": [r.to_dict() for r in self.get_lease_records()],
            "events": self.get_events(),
        }
