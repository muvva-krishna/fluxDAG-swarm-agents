"""Dual-transport (stdio + Streamable HTTP) JSON-RPC 2.0 MCP server for FluxDAG v2.0."""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO

from fluxdag.blackboard import DEFAULT_LEASE_TTL_SECONDS, LeaseError
from fluxdag.engine import SwarmEngine
from fluxdag.worktree import WorktreeError

SUPPORTED_PROTOCOL_VERSIONS = ("2025-03-26", "2024-11-05")
DEFAULT_PROTOCOL_VERSION = "2025-03-26"
SERVER_INFO = {"name": "fluxdag", "version": "2.0.0"}

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "fluxdag_create_swarm",
        "description": (
            "Create a new swarm run with either an auto-routed Dynamic DAG or a custom "
            "DAG of nodes/edges. Returns assignments, ready frontier, and run_id."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "goal": {"type": "string"},
                "title": {"type": "string"},
                "nodes": {"type": "array", "items": {"type": "object"}},
                "edges": {"type": "array", "items": {"type": "array", "items": {"type": "string"}}},
                "workspace_root": {"type": "string"},
                "isolation": {"type": "string", "enum": ["inherit", "worktree"], "default": "inherit"},
                "default_adapter": {"type": "string", "default": "host"},
            },
            "required": ["goal"],
        },
    },
    {
        "name": "fluxdag_shard_task",
        "description": (
            "Dynamically shard a task into `<base_name>-1..k` parallel worker nodes, "
            "optionally wired into a downstream barrier node."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "base_name": {"type": "string"},
                "tasks": {"type": "array", "items": {"type": "string"}},
                "role": {"type": "string", "default": "Shard Worker"},
                "operator": {"type": "string", "default": "execute"},
                "model_tier": {"type": "string", "enum": ["fast", "balanced", "reasoning"], "default": "balanced"},
                "model": {"type": "string"},
                "adapter": {"type": "string", "default": "host"},
                "workspace_mode": {"type": "string", "enum": ["inherit", "worktree"], "default": "worktree"},
                "dependencies": {"type": "array", "items": {"type": "string"}},
                "downstream_node_id": {"type": "string"},
                "run_id": {"type": "string"},
            },
            "required": ["base_name", "tasks"],
        },
    },
    {
        "name": "fluxdag_next_ready",
        "description": "Return ready PENDING nodes bundled with CIB predecessor contracts and @mention messages.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string"},
                "worker_name": {"type": "string"},
                "since_message_id": {"type": "integer", "default": 0},
            },
        },
    },
    {
        "name": "fluxdag_start_node",
        "description": "Start a node, acquire TTL artifact/file leases, and create an isolated git worktree if configured.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string"},
                "agent_name": {"type": "string"},
                "model": {"type": "string"},
                "workspace_mode": {"type": "string", "enum": ["inherit", "worktree"]},
                "lease_keys": {"type": "array", "items": {"type": "string"}},
                "acquire_lease": {"type": "boolean", "default": True},
                "ttl_seconds": {"type": "number", "default": DEFAULT_LEASE_TTL_SECONDS},
                "activity": {"type": "string"},
                "run_id": {"type": "string"},
            },
            "required": ["node_id"],
        },
    },
    {
        "name": "fluxdag_complete_node",
        "description": "Complete a node, commit artifact, emit CIB HandoffContract, optionally land worktree, and return newly ready nodes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string"},
                "summary": {"type": "string"},
                "artifact_content": {},
                "files_changed": {"type": "array", "items": {"type": "string"}},
                "verification_passed": {"type": "boolean"},
                "open_questions": {"type": "array", "items": {"type": "string"}},
                "confidence": {"type": "number", "default": 0.95},
                "tokens_in": {"type": "integer", "default": 0},
                "tokens_out": {"type": "integer", "default": 0},
                "consensus_vote": {"type": "boolean", "default": False},
                "auto_land": {"type": "boolean", "default": False},
                "run_id": {"type": "string"},
            },
            "required": ["node_id", "summary"],
        },
    },
    {
        "name": "fluxdag_fail_node",
        "description": "Mark a node FAILED and optionally trigger TDAG split_node (Diagnose -> Patch -> Retest) recovery.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "node_id": {"type": "string"},
                "error": {"type": "string"},
                "auto_split": {"type": "boolean", "default": True},
                "run_id": {"type": "string"},
            },
            "required": ["node_id", "error"],
        },
    },
    {
        "name": "fluxdag_board_post",
        "description": "Post a message to the shared public swarm Message Board (@mentions are auto-extracted).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "sender": {"type": "string"},
                "body": {"type": "string"},
                "kind": {
                    "type": "string",
                    "enum": ["brief", "update", "handoff", "question", "blocker", "decision", "system"],
                    "default": "update",
                },
                "recipients": {"type": "array", "items": {"type": "string"}},
                "node_id": {"type": "string"},
                "run_id": {"type": "string"},
            },
            "required": ["sender", "body"],
        },
    },
    {
        "name": "fluxdag_board_read",
        "description": "Read messages from the shared swarm Message Board with optional @mention or since_id filter.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "since_id": {"type": "integer", "default": 0},
                "mention": {"type": "string"},
                "kind": {"type": "string"},
                "limit": {"type": "integer", "default": 100},
                "run_id": {"type": "string"},
            },
        },
    },
    {
        "name": "fluxdag_blackboard",
        "description": "Commit, read, or list versioned artifacts on the SQLite Blackboard.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["commit", "read", "list"], "default": "list"},
                "key": {"type": "string"},
                "version": {"type": "integer"},
                "node_id": {"type": "string"},
                "content": {},
                "run_id": {"type": "string"},
            },
        },
    },
    {
        "name": "fluxdag_lease",
        "description": "Acquire, release, or list TTL-bound exact and `file:` path/glob leases.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["acquire", "release", "list"], "default": "list"},
                "key": {"type": "string"},
                "holder": {"type": "string"},
                "ttl_seconds": {"type": "number", "default": DEFAULT_LEASE_TTL_SECONDS},
                "run_id": {"type": "string"},
            },
        },
    },
    {
        "name": "fluxdag_worktree",
        "description": "Inspect diff, safely merge/land (fail-closed on conflict), or clean up a worker's git worktree.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["diff", "land", "cleanup"]},
                "node_id": {"type": "string"},
                "delete_branch": {"type": "boolean", "default": True},
                "run_id": {"type": "string"},
            },
            "required": ["action", "node_id"],
        },
    },
    {
        "name": "fluxdag_worker_control",
        "description": "Switch model on waiting/stopped workers, send live activity heartbeat, or kill a worker.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["switch_model", "kill", "heartbeat"]},
                "target": {"type": "string"},
                "model": {"type": "string"},
                "activity": {"type": "string"},
                "cleanup_worktree": {"type": "boolean", "default": True},
                "run_id": {"type": "string"},
            },
            "required": ["action", "target"],
        },
    },
    {
        "name": "fluxdag_run_autonomous",
        "description": "Run a full DAG autonomously using a configured worker adapter (mock, shell, codex, claude, openai).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "goal": {"type": "string"},
                "adapter": {"type": "string", "default": "mock"},
                "workspace_root": {"type": "string"},
                "isolation": {"type": "string", "enum": ["inherit", "worktree"], "default": "inherit"},
                "max_concurrency": {"type": "integer", "default": 3},
                "simulate_failure": {"type": "boolean", "default": False},
                "auto_land": {"type": "boolean", "default": True},
            },
            "required": ["goal"],
        },
    },
    {
        "name": "fluxdag_swarm_status",
        "description": "Return the full live snapshot of the active or specified swarm run.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string"},
            },
        },
    },
]

RESOURCES: list[dict[str, str]] = [
    {
        "uri": "fluxdag://swarm/current",
        "name": "Current Swarm Snapshot",
        "description": "Live DAG, workers, leases, metrics, and recent events.",
        "mimeType": "application/json",
    },
    {
        "uri": "fluxdag://board/messages",
        "name": "Swarm Message Board",
        "description": "Public @mention message board feed for the active swarm.",
        "mimeType": "application/json",
    },
    {
        "uri": "fluxdag://blackboard/artifacts",
        "name": "Blackboard Artifacts & Leases",
        "description": "Latest versioned artifacts and active TTL leases.",
        "mimeType": "application/json",
    },
]

PROMPTS: list[dict[str, Any]] = [
    {
        "name": "swarm-coordinator",
        "description": "Operational protocol for coordinating a FluxDAG swarm from Antigravity, Claude Code, or Codex.",
        "arguments": [{"name": "goal", "description": "Overall task goal", "required": True}],
    },
    {
        "name": "swarm-worker",
        "description": "Operational protocol for executing a single assigned FluxDAG worker node.",
        "arguments": [
            {"name": "node_id", "description": "Assigned DAG node ID", "required": True},
            {"name": "run_id", "description": "Swarm run ID", "required": False},
        ],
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


def _call_tool(engine: SwarmEngine, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    try:
        # Backwards-compatible aliases
        if name == "fluxdag_decompose":
            name = "fluxdag_create_swarm"
        elif name == "fluxdag_plan_and_run":
            name = "fluxdag_run_autonomous"
        elif name == "fluxdag_board_status":
            name = "fluxdag_swarm_status"

        if name == "fluxdag_create_swarm":
            goal = str(arguments.get("goal", "")).strip()
            if not goal:
                return _err_tool_result("Missing required argument: goal")
            raw_edges = arguments.get("edges")
            edges = [(str(e[0]), str(e[1])) for e in raw_edges] if raw_edges else None
            return _ok_tool_result(
                engine.create_swarm(
                    goal=goal,
                    title=arguments.get("title"),
                    nodes=arguments.get("nodes"),
                    edges=edges,
                    workspace_root=arguments.get("workspace_root"),
                    isolation=str(arguments.get("isolation", "inherit")),
                    default_adapter=str(arguments.get("default_adapter", "host")),
                )
            )

        if name == "fluxdag_shard_task":
            base_name = str(arguments.get("base_name", "")).strip()
            tasks = list(arguments.get("tasks") or [])
            if not base_name or not tasks:
                return _err_tool_result("Arguments 'base_name' and non-empty 'tasks' are required")
            return _ok_tool_result(
                engine.shard_task(
                    base_name=base_name,
                    tasks=[str(t) for t in tasks],
                    role=str(arguments.get("role", "Shard Worker")),
                    operator=str(arguments.get("operator", "execute")),
                    model_tier=str(arguments.get("model_tier", "balanced")),
                    model=arguments.get("model"),
                    adapter=str(arguments.get("adapter", "host")),
                    workspace_mode=str(arguments.get("workspace_mode", "worktree")),
                    dependencies=arguments.get("dependencies"),
                    downstream_node_id=arguments.get("downstream_node_id"),
                    run_id=arguments.get("run_id"),
                )
            )

        if name == "fluxdag_next_ready":
            return _ok_tool_result(
                engine.get_next_ready(
                    run_id=arguments.get("run_id"),
                    worker_name=arguments.get("worker_name"),
                    since_message_id=int(arguments.get("since_message_id", 0)),
                )
            )

        if name == "fluxdag_start_node":
            node_id = str(arguments.get("node_id", "")).strip()
            if not node_id:
                return _err_tool_result("Missing required argument: node_id")
            return _ok_tool_result(
                engine.start_node(
                    node_id=node_id,
                    agent_name=arguments.get("agent_name"),
                    model=arguments.get("model"),
                    workspace_mode=arguments.get("workspace_mode"),
                    lease_keys=arguments.get("lease_keys"),
                    acquire_lease=bool(arguments.get("acquire_lease", True)),
                    ttl_seconds=float(arguments.get("ttl_seconds", DEFAULT_LEASE_TTL_SECONDS)),
                    activity=arguments.get("activity"),
                    run_id=arguments.get("run_id"),
                )
            )

        if name == "fluxdag_complete_node":
            node_id = str(arguments.get("node_id", "")).strip()
            summary = str(arguments.get("summary", "")).strip()
            if not node_id or not summary:
                return _err_tool_result("Arguments 'node_id' and 'summary' are required")
            return _ok_tool_result(
                engine.complete_node(
                    node_id=node_id,
                    summary=summary,
                    artifact_content=arguments.get("artifact_content"),
                    files_changed=arguments.get("files_changed"),
                    verification_passed=arguments.get("verification_passed"),
                    open_questions=arguments.get("open_questions"),
                    confidence=float(arguments.get("confidence", 0.95)),
                    tokens_in=int(arguments.get("tokens_in", 0)),
                    tokens_out=int(arguments.get("tokens_out", 0)),
                    consensus_vote=bool(arguments.get("consensus_vote", False)),
                    auto_land=bool(arguments.get("auto_land", False)),
                    run_id=arguments.get("run_id"),
                )
            )

        if name == "fluxdag_fail_node":
            node_id = str(arguments.get("node_id", "")).strip()
            error = str(arguments.get("error", "")).strip()
            if not node_id or not error:
                return _err_tool_result("Arguments 'node_id' and 'error' are required")
            return _ok_tool_result(
                engine.fail_node(
                    node_id=node_id,
                    error=error,
                    auto_split=bool(arguments.get("auto_split", True)),
                    run_id=arguments.get("run_id"),
                )
            )

        if name == "fluxdag_board_post":
            sender = str(arguments.get("sender", "")).strip()
            body = str(arguments.get("body", "")).strip()
            if not sender or not body:
                return _err_tool_result("Arguments 'sender' and 'body' are required")
            msg = engine.post_message(
                sender=sender,
                body=body,
                kind=str(arguments.get("kind", "update")),
                recipients=arguments.get("recipients"),
                node_id=arguments.get("node_id"),
                run_id=arguments.get("run_id"),
            )
            return _ok_tool_result(msg.to_dict())

        if name == "fluxdag_board_read":
            msgs = engine.read_messages(
                since_id=int(arguments.get("since_id", 0)),
                mention=arguments.get("mention"),
                kind=arguments.get("kind"),
                limit=int(arguments.get("limit", 100)),
                run_id=arguments.get("run_id"),
            )
            return _ok_tool_result({"messages": [m.to_dict() for m in msgs], "count": len(msgs)})

        if name == "fluxdag_blackboard":
            action = str(arguments.get("action", "list")).lower()
            run_id = arguments.get("run_id")
            if action == "list":
                return _ok_tool_result({"artifacts": engine.list_artifacts(run_id=run_id)})
            key = str(arguments.get("key", "")).strip()
            if not key:
                return _err_tool_result("Argument 'key' is required for read/commit")
            if action == "read":
                art = engine.read_artifact(key, version=arguments.get("version"), run_id=run_id)
                if art is None:
                    return _err_tool_result(f"Artifact '{key}' not found")
                return _ok_tool_result(art)
            if action == "commit":
                node_id = str(arguments.get("node_id", "host_agent")).strip()
                if "content" not in arguments:
                    return _err_tool_result("Argument 'content' is required for commit")
                return _ok_tool_result(engine.commit_artifact(key, node_id, arguments["content"], run_id=run_id))
            return _err_tool_result(f"Unsupported blackboard action: {action}")

        if name == "fluxdag_lease":
            action = str(arguments.get("action", "list")).lower()
            run_id = arguments.get("run_id")
            if action == "list":
                return _ok_tool_result({"leases": engine.list_leases(run_id=run_id)})
            key = str(arguments.get("key", "")).strip()
            holder = str(arguments.get("holder", "")).strip()
            if not key or not holder:
                return _err_tool_result("Arguments 'key' and 'holder' are required")
            if action == "acquire":
                rec = engine.acquire_lease(
                    key,
                    holder,
                    ttl_seconds=float(arguments.get("ttl_seconds", DEFAULT_LEASE_TTL_SECONDS)),
                    run_id=run_id,
                )
                return _ok_tool_result({"acquired": True, "lease": rec})
            if action == "release":
                ok = engine.release_lease(key, holder, run_id=run_id)
                return _ok_tool_result({"released": ok, "key": key, "holder": holder})
            return _err_tool_result(f"Unsupported lease action: {action}")

        if name == "fluxdag_worktree":
            action = str(arguments.get("action", "")).lower()
            node_id = str(arguments.get("node_id", "")).strip()
            run_id = arguments.get("run_id")
            if not node_id:
                return _err_tool_result("Missing required argument: node_id")
            if action == "diff":
                return _ok_tool_result(engine.diff_worktree(node_id, run_id=run_id))
            if action == "land":
                return _ok_tool_result(engine.land_worktree(node_id, run_id=run_id))
            if action == "cleanup":
                ok = engine.cleanup_worktree(
                    node_id,
                    delete_branch=bool(arguments.get("delete_branch", True)),
                    run_id=run_id,
                )
                return _ok_tool_result({"removed": ok, "node_id": node_id})
            return _err_tool_result(f"Unsupported worktree action: {action}")

        if name == "fluxdag_worker_control":
            action = str(arguments.get("action", "")).lower()
            target = str(arguments.get("target", "")).strip()
            run_id = arguments.get("run_id")
            if not target:
                return _err_tool_result("Missing required argument: target")
            if action == "switch_model":
                model = str(arguments.get("model", "")).strip()
                if not model:
                    return _err_tool_result("Argument 'model' is required for switch_model")
                updated = engine.switch_model(target, model, run_id=run_id)
                return _ok_tool_result({"updated": updated, "model": model})
            if action == "heartbeat":
                activity = str(arguments.get("activity", "")).strip()
                if not activity:
                    return _err_tool_result("Argument 'activity' is required for heartbeat")
                return _ok_tool_result(engine.update_worker_activity(target, activity, run_id=run_id))
            if action == "kill":
                return _ok_tool_result(
                    engine.kill_worker(
                        target,
                        cleanup_worktree=bool(arguments.get("cleanup_worktree", True)),
                        run_id=run_id,
                    )
                )
            return _err_tool_result(f"Unsupported worker_control action: {action}")

        if name == "fluxdag_run_autonomous":
            goal = str(arguments.get("goal", "")).strip()
            if not goal:
                return _err_tool_result("Missing required argument: goal")
            res = engine.run_autonomous_sync(
                goal=goal,
                adapter=str(arguments.get("adapter", "mock")),
                workspace_root=arguments.get("workspace_root"),
                isolation=str(arguments.get("isolation", "inherit")),
                max_concurrency=int(arguments.get("max_concurrency", 3)),
                simulate_failure=bool(arguments.get("simulate_failure", False)),
                auto_land=bool(arguments.get("auto_land", True)),
            )
            return _ok_tool_result(res.to_dict())

        if name == "fluxdag_swarm_status":
            return _ok_tool_result(engine.snapshot(run_id=arguments.get("run_id")))

        return _err_tool_result(f"Unknown tool: {name}")
    except (KeyError, ValueError, LeaseError, WorktreeError) as exc:
        return _err_tool_result(f"{type(exc).__name__}: {exc}")


def _read_resource(engine: SwarmEngine, uri: str) -> dict[str, Any]:
    snap = engine.snapshot()
    if uri == "fluxdag://swarm/current":
        data = snap
    elif uri == "fluxdag://board/messages":
        data = {"messages": snap["messages"]}
    elif uri == "fluxdag://blackboard/artifacts":
        data = snap["blackboard"]
    else:
        raise KeyError(f"Unknown resource URI: {uri}")
    return {
        "contents": [
            {
                "uri": uri,
                "mimeType": "application/json",
                "text": json.dumps(data, indent=2, default=str),
            }
        ]
    }


def _get_prompt(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    if name == "swarm-coordinator":
        goal = arguments.get("goal", "<goal>")
        text = (
            f"You are coordinating a FluxDAG v2.0 swarm for: {goal}\n"
            "1. Call `fluxdag_create_swarm` (auto-routed or custom nodes/edges).\n"
            "2. Use `fluxdag_shard_task` for homogeneous parallel workstreams (with `workspace_mode='worktree'`).\n"
            "3. Poll `fluxdag_next_ready` and spawn native subagents for each ready node.\n"
            "4. Track blockers and handoffs on `fluxdag_board_post` / `fluxdag_board_read`.\n"
            "5. Land isolated branches via `fluxdag_worktree(action='land')` before final verification."
        )
        return {"description": "FluxDAG coordinator protocol", "messages": [{"role": "user", "content": {"type": "text", "text": text}}]}
    if name == "swarm-worker":
        node_id = arguments.get("node_id", "<node_id>")
        run_id = arguments.get("run_id", "")
        run_hint = f" (run_id={run_id})" if run_id else ""
        text = (
            f"You are executing FluxDAG worker node `{node_id}`{run_hint}.\n"
            "1. Call `fluxdag_start_node` to acquire leases and get your workspace path & CIB predecessor contracts.\n"
            "2. Read only your assigned files and @mentions via `fluxdag_board_read`.\n"
            "3. Implement and test inside your assigned workspace.\n"
            "4. Call `fluxdag_complete_node` with a concise <=300-token CIB summary, or `fluxdag_fail_node` with the exact error to trigger TDAG recovery."
        )
        return {"description": "FluxDAG worker protocol", "messages": [{"role": "user", "content": {"type": "text", "text": text}}]}
    raise KeyError(f"Unknown prompt: {name}")


def handle_rpc_request(engine: SwarmEngine, request: dict[str, Any]) -> dict[str, Any] | None:
    """Process a single JSON-RPC 2.0 MCP request."""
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
        requested = str(params.get("protocolVersion", DEFAULT_PROTOCOL_VERSION))
        version = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION
        return ok(
            {
                "protocolVersion": version,
                "capabilities": {"tools": {}, "resources": {}, "prompts": {}},
                "serverInfo": SERVER_INFO,
            }
        )

    if method == "ping":
        return ok({})

    if method == "tools/list":
        return ok({"tools": TOOL_DEFINITIONS})

    if method == "tools/call":
        tool_name = str(params.get("name", ""))
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            return err(-32602, "Tool arguments must be a JSON object")
        return ok(_call_tool(engine, tool_name, arguments))

    if method == "resources/list":
        return ok({"resources": RESOURCES})

    if method == "resources/read":
        uri = str(params.get("uri", ""))
        try:
            return ok(_read_resource(engine, uri))
        except KeyError as exc:
            return err(-32002, str(exc))

    if method == "prompts/list":
        return ok({"prompts": PROMPTS})

    if method == "prompts/get":
        p_name = str(params.get("name", ""))
        p_args = params.get("arguments") or {}
        try:
            return ok(_get_prompt(p_name, p_args))
        except KeyError as exc:
            return err(-32602, str(exc))

    return err(-32601, f"Method not found: {method}")


def handle_http_mcp_request(engine: SwarmEngine, raw_body: bytes) -> tuple[int, dict[str, Any] | list[dict[str, Any]] | None]:
    """Handle Streamable HTTP MCP JSON-RPC POST body (single request or batch array)."""
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return 400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}}

    if isinstance(payload, list):
        responses = []
        for item in payload:
            if isinstance(item, dict):
                resp = handle_rpc_request(engine, item)
                if resp is not None:
                    responses.append(resp)
        if not responses:
            return 202, None
        return 200, responses

    if not isinstance(payload, dict):
        return 400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}}

    resp = handle_rpc_request(engine, payload)
    if resp is None:
        return 202, None
    return 200, resp


class MCPServer:
    """Stateful MCP server wrapper around SwarmEngine."""

    def __init__(self, engine: SwarmEngine | None = None) -> None:
        self.engine = engine or SwarmEngine()

    def handle(self, request: dict[str, Any]) -> dict[str, Any] | None:
        return handle_rpc_request(self.engine, request)

    def serve_stdio(self, stdin: TextIO | None = None, stdout: TextIO | None = None) -> None:
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout

        while True:
            line = in_stream.readline()
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue

            if stripped.lower().startswith("content-length:"):
                length = int(stripped.split(":", 1)[1].strip())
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
                resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}}
                out_stream.write(json.dumps(resp) + "\n")
                out_stream.flush()
                continue

            response = self.handle(request)
            if response is not None:
                out_stream.write(json.dumps(response, default=str) + "\n")
                out_stream.flush()


def run_stdio_server(engine: SwarmEngine | None = None) -> None:
    MCPServer(engine=engine).serve_stdio()


if __name__ == "__main__":
    run_stdio_server()
