"""Core data models for FluxDAG v2.0."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
from typing import Any


MAX_CONTRACT_CHARS = 1200
MAX_CONTRACT_TOKENS = 300


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp string."""
    return datetime.now(timezone.utc).isoformat()


def compute_checksum(content: Any) -> str:
    """Compute a deterministic SHA-256 hex digest for JSON-serializable or string content."""
    if isinstance(content, str):
        payload = content.encode("utf-8")
    elif isinstance(content, bytes):
        payload = content
    else:
        payload = json.dumps(content, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def truncate_summary(text: str, max_chars: int = MAX_CONTRACT_CHARS) -> str:
    """Cap a handoff summary to at most `max_chars` characters (~300 tokens)."""
    if len(text) <= max_chars:
        return text
    if max_chars <= 3:
        return text[:max_chars]
    return text[: max_chars - 3] + "..."


class NodeStatus(str, Enum):
    """Execution lifecycle status of a DAG node."""

    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    PRUNED = "pruned"
    KILLED = "killed"


class OperatorType(str, Enum):
    """Typed cognitive operator executed by a DAG node."""

    PLAN = "plan"
    EXECUTE = "execute"
    VERIFY = "verify"
    DIAGNOSE = "diagnose"
    PATCH = "patch"
    SYNTHESIZE = "synthesize"
    REVIEW = "review"


class WorkerState(str, Enum):
    """Lifecycle state of a registered swarm worker."""

    WAITING = "waiting"
    WORKING = "working"
    DONE = "done"
    FAILED = "failed"
    STOPPED = "stopped"
    KILLED = "killed"


class WorkspaceMode(str, Enum):
    """Workspace isolation mode for a worker/node."""

    INHERIT = "inherit"
    WORKTREE = "worktree"


class ModelTier(str, Enum):
    """Provider-agnostic model capability tier."""

    FAST = "fast"
    BALANCED = "balanced"
    REASONING = "reasoning"


VALID_MESSAGE_KINDS = frozenset(
    {"brief", "update", "handoff", "question", "blocker", "decision", "system"}
)


@dataclass
class HandoffContract:
    """Compact Cognitive Information Bottleneck (CIB) handoff between nodes."""

    source_node: str
    target_node: str
    summary: str
    status: str = "ok"
    artifact_ids: list[str] = field(default_factory=list)
    files_changed: list[str] = field(default_factory=list)
    verification_passed: bool | None = None
    open_questions: list[str] = field(default_factory=list)
    confidence: float = 1.0

    def __post_init__(self) -> None:
        self.summary = truncate_summary(str(self.summary), MAX_CONTRACT_CHARS)

    def token_count(self) -> int:
        """Estimate token count of the summary using a 4-chars-per-token heuristic."""
        if not self.summary:
            return 0
        return (len(self.summary) + 3) // 4

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_node": self.source_node,
            "target_node": self.target_node,
            "summary": self.summary,
            "status": self.status,
            "artifact_ids": list(self.artifact_ids),
            "files_changed": list(self.files_changed),
            "verification_passed": self.verification_passed,
            "open_questions": list(self.open_questions),
            "confidence": self.confidence,
            "token_count": self.token_count(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HandoffContract:
        return cls(
            source_node=str(data["source_node"]),
            target_node=str(data["target_node"]),
            summary=str(data.get("summary", "")),
            status=str(data.get("status", "ok")),
            artifact_ids=list(data.get("artifact_ids", [])),
            files_changed=list(data.get("files_changed", [])),
            verification_passed=data.get("verification_passed"),
            open_questions=list(data.get("open_questions", [])),
            confidence=float(data.get("confidence", 1.0)),
        )


@dataclass
class DAGNode:
    """A single executable unit inside a DynamicDAG."""

    node_id: str
    goal: str
    operator: OperatorType
    model_tier: str = ModelTier.BALANCED.value
    model: str | None = None
    adapter: str = "host"
    workspace_mode: WorkspaceMode = WorkspaceMode.INHERIT
    command: str | None = None
    tools: list[str] = field(default_factory=list)
    lease_keys: list[str] = field(default_factory=list)
    status: NodeStatus = NodeStatus.PENDING
    dependencies: list[str] = field(default_factory=list)
    output_contract: HandoffContract | None = None
    importance_score: float = 1.0
    retry_count: int = 0
    max_retries: int = 2
    error: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "goal": self.goal,
            "operator": self.operator.value if isinstance(self.operator, Enum) else str(self.operator),
            "model_tier": self.model_tier,
            "model": self.model,
            "adapter": self.adapter,
            "workspace_mode": (
                self.workspace_mode.value
                if isinstance(self.workspace_mode, Enum)
                else str(self.workspace_mode)
            ),
            "command": self.command,
            "tools": list(self.tools),
            "lease_keys": list(self.lease_keys),
            "status": self.status.value if isinstance(self.status, Enum) else str(self.status),
            "dependencies": list(self.dependencies),
            "output_contract": self.output_contract.to_dict() if self.output_contract else None,
            "importance_score": self.importance_score,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "error": self.error,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DAGNode:
        oc_raw = data.get("output_contract")
        oc = HandoffContract.from_dict(oc_raw) if isinstance(oc_raw, dict) else None
        raw_op = data.get("operator", OperatorType.EXECUTE.value)
        raw_status = data.get("status", NodeStatus.PENDING.value)
        raw_ws = data.get("workspace_mode", WorkspaceMode.INHERIT.value)
        return cls(
            node_id=str(data["node_id"]),
            goal=str(data.get("goal", "")),
            operator=OperatorType(raw_op),
            model_tier=str(data.get("model_tier", ModelTier.BALANCED.value)),
            model=data.get("model"),
            adapter=str(data.get("adapter", "host")),
            workspace_mode=WorkspaceMode(raw_ws),
            command=data.get("command"),
            tools=list(data.get("tools", [])),
            lease_keys=list(data.get("lease_keys", [])),
            status=NodeStatus(raw_status),
            dependencies=list(data.get("dependencies", [])),
            output_contract=oc,
            importance_score=float(data.get("importance_score", 1.0)),
            retry_count=int(data.get("retry_count", 0)),
            max_retries=int(data.get("max_retries", 2)),
            error=data.get("error"),
            metadata=dict(data.get("metadata", {})),
        )


@dataclass
class DAGEdge:
    """Directed dependency edge between two DAG nodes with an optional handoff contract."""

    source: str
    target: str
    contract: HandoffContract | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "target": self.target,
            "contract": self.contract.to_dict() if self.contract else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DAGEdge:
        c_raw = data.get("contract")
        contract = HandoffContract.from_dict(c_raw) if isinstance(c_raw, dict) else None
        return cls(
            source=str(data["source"]),
            target=str(data["target"]),
            contract=contract,
        )


@dataclass
class BoardMessage:
    """A public message on the shared swarm message board."""

    id: int
    run_id: str
    sender: str
    recipients: list[str]
    kind: str
    body: str
    node_id: str | None = None
    timestamp: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "run_id": self.run_id,
            "sender": self.sender,
            "recipients": list(self.recipients),
            "kind": self.kind,
            "body": self.body,
            "node_id": self.node_id,
            "timestamp": self.timestamp,
        }


@dataclass
class ArtifactVersion:
    """Immutable snapshot of a single committed version of a blackboard artifact."""

    artifact_id: str
    version: int
    author_node: str
    content: Any
    checksum: str
    timestamp: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "artifact_id": self.artifact_id,
            "version": self.version,
            "author_node": self.author_node,
            "content": self.content,
            "checksum": self.checksum,
            "timestamp": self.timestamp,
        }


@dataclass
class LeaseRecord:
    """Active TTL-bound exclusive write lease on an artifact or file/glob key."""

    key: str
    holder: str
    acquired_at: float
    expires_at: float
    ttl_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "holder": self.holder,
            "acquired_at": self.acquired_at,
            "expires_at": self.expires_at,
            "ttl_seconds": self.ttl_seconds,
        }


@dataclass
class WorkerRecord:
    """Tracked worker in the swarm roster."""

    name: str
    run_id: str
    node_id: str
    role: str
    adapter: str
    model: str | None
    state: WorkerState = WorkerState.WAITING
    workspace_mode: WorkspaceMode = WorkspaceMode.INHERIT
    workspace_path: str | None = None
    branch: str | None = None
    pid: int | None = None
    tokens_in: int = 0
    tokens_out: int = 0
    duration_ms: float = 0.0
    current_activity: str = ""
    updated_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "run_id": self.run_id,
            "node_id": self.node_id,
            "role": self.role,
            "adapter": self.adapter,
            "model": self.model,
            "state": self.state.value if isinstance(self.state, Enum) else str(self.state),
            "workspace_mode": (
                self.workspace_mode.value
                if isinstance(self.workspace_mode, Enum)
                else str(self.workspace_mode)
            ),
            "workspace_path": self.workspace_path,
            "branch": self.branch,
            "pid": self.pid,
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "duration_ms": round(self.duration_ms, 2),
            "current_activity": self.current_activity,
            "updated_at": self.updated_at,
        }


@dataclass
class SwarmRun:
    """Metadata header for a single swarm execution or host-coordinated run."""

    run_id: str
    title: str
    goal: str
    workspace_root: str
    mode: str = "host_swarm"
    status: str = "active"
    created_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)
    routing: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "title": self.title,
            "goal": self.goal,
            "workspace_root": self.workspace_root,
            "mode": self.mode,
            "status": self.status,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "routing": dict(self.routing) if self.routing else None,
        }
