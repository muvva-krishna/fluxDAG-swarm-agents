"""FluxDAG v2.0 — Antigravity-Swarm-Grade Universal Dynamic DAG Swarm Engine & MCP Control Plane."""

__version__ = "2.0.0"

from fluxdag.adapters import (
    AdapterRegistry,
    AdapterResult,
    ClaudeCLIAdapter,
    CodexCLIAdapter,
    MockAdapter,
    OpenAICompatAdapter,
    ShellAdapter,
)
from fluxdag.blackboard import LeaseError, VersionedBlackboard, keys_conflict
from fluxdag.engine import RunResult, SwarmEngine
from fluxdag.graph import DynamicDAG
from fluxdag.models import (
    ArtifactVersion,
    BoardMessage,
    DAGEdge,
    DAGNode,
    HandoffContract,
    LeaseRecord,
    ModelTier,
    NodeStatus,
    OperatorType,
    SwarmRun,
    WorkerRecord,
    WorkerState,
    WorkspaceMode,
)
from fluxdag.router import ComplexityRouter, RoutingDecision, TopologyType
from fluxdag.store import SwarmStore
from fluxdag.worktree import WorktreeError, WorktreeInfo, WorktreeManager

__all__ = [
    "__version__",
    "AdapterRegistry",
    "AdapterResult",
    "ArtifactVersion",
    "BoardMessage",
    "ClaudeCLIAdapter",
    "CodexCLIAdapter",
    "ComplexityRouter",
    "DAGEdge",
    "DAGNode",
    "DynamicDAG",
    "HandoffContract",
    "LeaseError",
    "LeaseRecord",
    "MockAdapter",
    "ModelTier",
    "NodeStatus",
    "OpenAICompatAdapter",
    "OperatorType",
    "RoutingDecision",
    "RunResult",
    "ShellAdapter",
    "SwarmEngine",
    "SwarmRun",
    "SwarmStore",
    "TopologyType",
    "VersionedBlackboard",
    "WorkerRecord",
    "WorkerState",
    "WorkspaceMode",
    "WorktreeError",
    "WorktreeInfo",
    "WorktreeManager",
    "keys_conflict",
]
