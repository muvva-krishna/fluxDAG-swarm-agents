"""FluxDAG: Adaptive, token-efficient multi-agent DAG orchestration."""

from __future__ import annotations

from importlib import import_module
from typing import Any

from .blackboard import ArtifactVersion, LeaseError, VersionedBlackboard
from .graph import (
    DAGEdge,
    DAGNode,
    DynamicDAG,
    HandoffContract,
    MAX_CONTRACT_CHARS,
    MAX_CONTRACT_TOKENS,
    NodeStatus,
    OperatorType,
)

__all__ = [
    "ArtifactVersion",
    "DAGEdge",
    "DAGNode",
    "DynamicDAG",
    "HandoffContract",
    "LeaseError",
    "MAX_CONTRACT_CHARS",
    "MAX_CONTRACT_TOKENS",
    "NodeStatus",
    "OperatorType",
    "VersionedBlackboard",
    "ComplexityRouter",
    "RoutingDecision",
    "TopologyType",
    "AgentContributionTracker",
    "FluxScheduler",
    "LLMBackend",
    "MockSwarmLLM",
    "RunResult",
    "MemLoomBridge",
    "MCPServer",
    "handle_rpc_request",
    "run_stdio_server",
    "handle_http_request",
]

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ComplexityRouter": (".router", "ComplexityRouter"),
    "RoutingDecision": (".router", "RoutingDecision"),
    "TopologyType": (".router", "TopologyType"),
    "AgentContributionTracker": (".scheduler", "AgentContributionTracker"),
    "FluxScheduler": (".scheduler", "FluxScheduler"),
    "LLMBackend": (".scheduler", "LLMBackend"),
    "MockSwarmLLM": (".scheduler", "MockSwarmLLM"),
    "RunResult": (".scheduler", "RunResult"),
    "MemLoomBridge": (".memloom_bridge", "MemLoomBridge"),
    "MCPServer": (".mcp_server", "MCPServer"),
    "handle_rpc_request": (".mcp_server", "handle_rpc_request"),
    "run_stdio_server": (".mcp_server", "run_stdio_server"),
    "handle_http_request": (".live_board", "handle_http_request"),
}


def __getattr__(name: str) -> Any:
    if name in _LAZY_EXPORTS:
        module_name, attr_name = _LAZY_EXPORTS[name]
        module = import_module(module_name, __name__)
        return getattr(module, attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
