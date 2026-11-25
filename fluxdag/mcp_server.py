"""Zero-dependency stdio JSON-RPC 2.0 MCP server for FluxDAG."""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO

from fluxdag.blackboard import LeaseError
from fluxdag.live_board import BoardStateStore

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "fluxdag", "version": "0.1.0"}

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "fluxdag_plan_and_run",
        "description": (
            "Score goal complexity, route to Fast Path / Pipeline / Hybrid Dynamic DAG, "
            "and execute with CIB HandoffContracts, TDAG failure recovery, and VersionedBlackboard."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "goal": {"type": "string", "description": "The task or goal to orchestrate."},
                "simulate_failure": {
                    "type": "boolean",
                    "description": "Inject a first-attempt VERIFY failure to trigger TDAG split_node recovery.",
                    "default": False,
                },
            },
            "required": ["goal"],
        },
    },
    {
        "name": "fluxdag_decompose",
        "description": (
            "Decompose a goal into distinct subtasks, assign Argon/Hydrogen swarm agents + lease keys, "
            "persist to the Live Swarm Board, and return the ready-to-spawn Swarm Assignments."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "goal": {"type": "string", "description": "The task or goal to decompose."}
            },
            "required": ["goal"],
        },
    },
    {
        "name": "fluxdag_start_node",
        "description": "Mark a DAG node RUNNING for a host swarm agent and acquire its Blackboard write lease.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "DAG node ID to start."},
                "agent_name": {"type": "string", "description": "Host swarm agent name (optional)."},
                "acquire_lease": {"type": "boolean", "default": True},
            },
            "required": ["node_id"],
        },
    },
    {
        "name": "fluxdag_complete_node",
        "description": "Complete a DAG node, commit its Blackboard artifact, release its lease, emit CIB HandoffContracts, and return newly ready nodes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "DAG node ID to complete."},
                "summary": {"type": "string", "description": "CIB HandoffContract summary (<=300 tokens)."},
                "artifact_content": {"description": "Artifact payload to commit to VersionedBlackboard."},
                "confidence": {"type": "number", "default": 0.95},
            },
            "required": ["node_id", "summary"],
        },
    },
    {
        "name": "fluxdag_fail_node",
        "description": "Mark a DAG node FAILED and trigger TDAG split_node (Diagnose -> Patch -> Retest) recovery.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string", "description": "Failed DAG node ID."},
                "error": {"type": "string", "description": "Failure reason / error message."},
            },
            "required": ["node_id", "error"],
        },
    },
    {
        "name": "fluxdag_blackboard_read",
        "description": "Read a versioned artifact from the VersionedBlackboard, or list all artifacts if key is omitted.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string", "description": "Artifact key to read (optional)."},
                "version": {"type": "integer", "description": "Specific version number (optional)."},
                "node_id": {"type": "string", "description": "Reader node ID or agent name for access tracking (optional)."},
            },
        },
    },
    {
        "name": "fluxdag_blackboard_commit",
        "description": "Commit a new version of an artifact to the VersionedBlackboard (enforces active write leases).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string", "description": "Artifact key."},
                "node_id": {"type": "string", "description": "Author node ID committing the artifact."},
                "content": {"description": "Artifact content (string, object, array, etc.)."},
            },
            "required": ["key", "node_id", "content"],
        },
    },
    {
        "name": "fluxdag_acquire_lease",
        "description": "Acquire or release a write lease on a VersionedBlackboard artifact key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string", "description": "Artifact key to lock or unlock."},
                "node_id": {"type": "string", "description": "Node ID requesting or releasing the lease."},
                "action": {
                    "type": "string",
                    "enum": ["acquire", "release"],
                    "default": "acquire",
                    "description": "Lease operation to perform.",
                },
            },
            "required": ["key", "node_id"],
        },
    },
    {
        "name": "fluxdag_board_status",
        "description": "Return the current Live Swarm Board snapshot (DAG, routing, blackboard, leases, metrics).",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def _ok_tool_result(payload: Any) -> dict[str, Any]:
    return {
        "content": [{"type": "text", "text": json.dumps(payload, indent=2, default=str)}],
        "isError": False,
    }


def _err_tool_result(message: str) -> dict[str, Any]:
    return {
        "content": [{"type": "text", "text": message}],
        "isError": True,
    }


def _call_tool(runtime: BoardStateStore, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    if name == "fluxdag_plan_and_run":
        goal = str(arguments.get("goal", "")).strip()
        if not goal:
            return _err_tool_result("Missing required argument: goal")
        simulate_failure = bool(arguments.get("simulate_failure", False))
        result = runtime.run_goal(goal, simulate_failure=simulate_failure)
        return _ok_tool_result(result.to_dict())

    if name == "fluxdag_decompose":
        goal = str(arguments.get("goal", "")).strip()
        if not goal:
            return _err_tool_result("Missing required argument: goal")
        return _ok_tool_result(runtime.decompose_goal(goal))

    if name == "fluxdag_start_node":
        node_id = str(arguments.get("node_id", "")).strip()
        if not node_id:
            return _err_tool_result("Missing required argument: node_id")
        try:
            return _ok_tool_result(
                runtime.start_node(
                    node_id=node_id,
                    agent_name=arguments.get("agent_name"),
                    acquire_lease=bool(arguments.get("acquire_lease", True)),
                )
            )
        except (KeyError, LeaseError) as exc:
            return _err_tool_result(str(exc))

    if name == "fluxdag_complete_node":
        node_id = str(arguments.get("node_id", "")).strip()
        summary = str(arguments.get("summary", "")).strip()
        if not node_id or not summary:
            return _err_tool_result("Arguments 'node_id' and 'summary' are required")
        try:
            return _ok_tool_result(
                runtime.complete_node(
                    node_id=node_id,
                    summary=summary,
                    artifact_content=arguments.get("artifact_content"),
                    confidence=float(arguments.get("confidence", 0.95)),
                )
            )
        except (KeyError, LeaseError) as exc:
            return _err_tool_result(str(exc))

    if name == "fluxdag_fail_node":
        node_id = str(arguments.get("node_id", "")).strip()
        error = str(arguments.get("error", "")).strip()
        if not node_id or not error:
            return _err_tool_result("Arguments 'node_id' and 'error' are required")
        try:
            return _ok_tool_result(runtime.fail_node(node_id=node_id, error=error))
        except KeyError as exc:
            return _err_tool_result(str(exc))

    if name == "fluxdag_blackboard_read":
        runtime._load_from_disk()
        key = arguments.get("key")
        version = arguments.get("version")
        reader_node = str(arguments.get("node_id") or "host_agent").strip() or "host_agent"
        if not key:
            arts = {k: v.to_dict() for k, v in runtime.blackboard.list_artifacts().items()}
            runtime.record_blackboard_read("*", reader_node)
            return _ok_tool_result({"artifacts": arts, "leases": runtime.blackboard.get_leases()})
        art = runtime.blackboard.read_artifact(str(key), version=version)
        if art is None:
            return _err_tool_result(f"Artifact '{key}' (version={version}) not found")
        runtime.record_blackboard_read(str(key), reader_node)
        return _ok_tool_result(art.to_dict())

    if name == "fluxdag_blackboard_commit":
        runtime._load_from_disk()
        key = str(arguments.get("key", "")).strip()
        node_id = str(arguments.get("node_id", "")).strip()
        if not key or not node_id or "content" not in arguments:
            return _err_tool_result("Arguments 'key', 'node_id', and 'content' are required")
        try:
            art = runtime.blackboard.commit_artifact(key, node_id, arguments["content"])
            runtime._save_to_disk()
        except LeaseError as exc:
            return _err_tool_result(f"LeaseError: {exc}")
        return _ok_tool_result(art.to_dict())

    if name == "fluxdag_acquire_lease":
        runtime._load_from_disk()
        key = str(arguments.get("key", "")).strip()
        node_id = str(arguments.get("node_id", "")).strip()
        action = str(arguments.get("action", "acquire")).lower()
        if not key or not node_id:
            return _err_tool_result("Arguments 'key' and 'node_id' are required")
        try:
            if action == "release":
                ok = runtime.blackboard.release_lease(key, node_id)
                runtime._save_to_disk()
                return _ok_tool_result({"key": key, "node_id": node_id, "action": "release", "released": ok})
            if action == "acquire":
                ok = runtime.blackboard.acquire_lease(key, node_id)
                runtime._save_to_disk()
                return _ok_tool_result({"key": key, "node_id": node_id, "action": "acquire", "acquired": ok})
            return _err_tool_result(f"Unsupported lease action: {action}")
        except LeaseError as exc:
            return _err_tool_result(f"LeaseError: {exc}")

    if name == "fluxdag_board_status":
        return _ok_tool_result(runtime.snapshot())

    return _err_tool_result(f"Unknown tool: {name}")


def handle_rpc_request(runtime: BoardStateStore, request: dict[str, Any]) -> dict[str, Any] | None:
    """Process a single JSON-RPC 2.0 request and return a response dict (or None for notifications)."""
    req_id = request.get("id")
    method = request.get("method", "")
    params = request.get("params") or {}

    if method == "notifications/initialized" or (req_id is None and method.startswith("notifications/")):
        return None

    def ok(result: Any) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    def err(code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}

    if method == "initialize":
        return ok(
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": SERVER_INFO,
            }
        )

    if method == "ping":
        return ok({})

    if method == "tools/list":
        return ok({"tools": TOOL_DEFINITIONS})

    if method == "tools/call":
        tool_name = params.get("name", "")
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            return err(-32602, "Tool arguments must be a JSON object")
        return ok(_call_tool(runtime, tool_name, arguments))

    return err(-32601, f"Method not found: {method}")


class MCPServer:
    """Stateful MCP server wrapper around BoardStateStore."""

    def __init__(self, runtime: BoardStateStore | None = None) -> None:
        self.runtime = runtime or BoardStateStore(persist=True)

    def handle(self, request: dict[str, Any]) -> dict[str, Any] | None:
        return handle_rpc_request(self.runtime, request)

    def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> None:
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout

        while True:
            line = in_stream.readline()
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue

            # Support optional Content-Length framing as well as standard NDJSON
            if stripped.lower().startswith("content-length:"):
                length = int(stripped.split(":", 1)[1].strip())
                # Consume blank separator line(s)
                while True:
                    sep = in_stream.readline()
                    if not sep or sep.strip() == "":
                        break
                raw_body = in_stream.read(length)
                if not raw_body:
                    break
            else:
                raw_body = stripped

            try:
                request = json.loads(raw_body)
            except json.JSONDecodeError as exc:
                resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                out_stream.write(json.dumps(resp) + "\n")
                out_stream.flush()
                continue

            response = self.handle(request)
            if response is not None:
                out_stream.write(json.dumps(response, default=str) + "\n")
                out_stream.flush()


def run_stdio_server(runtime: BoardStateStore | None = None) -> None:
    """Run the blocking stdio JSON-RPC 2.0 MCP server."""
    MCPServer(runtime=runtime).serve_stdio()


if __name__ == "__main__":
    run_stdio_server()
