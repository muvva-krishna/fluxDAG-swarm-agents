"""End-to-end tests for complex multi-stage FluxDAG runs via Live Swarm Board HTTP API."""

from __future__ import annotations

import json
import threading
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from fluxdag.live_board import BoardStateStore, make_handler_class
from fluxdag.mcp_server import MCPServer


def _http_get(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=5) as resp:
        return resp.status, resp.read().decode("utf-8")


def _http_post_json(url: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


@pytest.fixture()
def live_board_url():
    store = BoardStateStore()
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler_class(store))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


def test_live_board_html_and_complex_multi_stage_runs(live_board_url: str) -> None:
    # 1. Verify Live Swarm Board HTML renders and unwraps versioned artifact arrays
    status, html = _http_get(f"{live_board_url}/")
    assert status == 200
    assert "FluxDAG Live Swarm Board" in html
    assert "Array.isArray(v) ? v[v.length - 1] : v" in html

    # 2. Complex Task 1: TDAG split_node failure recovery
    s1, r1 = _http_post_json(
        f"{live_board_url}/api/run",
        {
            "goal": (
                "Design, implement, and verify a distributed rate-limiter microservice "
                "with Redis token-bucket state, gRPC auth interceptor, PostgreSQL audit "
                "logging, and chaos failover verification"
            ),
            "simulate_failure": True,
        },
    )
    assert s1 == 200
    assert r1["status"] == "done"
    assert r1["splits_triggered"] >= 1
    assert r1["token_savings_pct"] > 90.0
    nodes1 = {n["node_id"]: n for n in r1["dag"]["nodes"]}
    assert nodes1["verify"]["status"] == "failed"
    assert nodes1["verify__diagnose"]["status"] == "done"
    assert nodes1["verify__patch"]["status"] == "done"
    assert nodes1["verify__retest"]["status"] == "done"

    # 3. Complex Task 2: Multi-constraint RAG pipeline
    s2, r2 = _http_post_json(
        f"{live_board_url}/api/run",
        {
            "goal": (
                "Architect and validate a zero-trust multi-tenant RAG pipeline with "
                "RBAC vector filtering, PII redaction, and latency SLA verification "
                "under concurrent load"
            ),
            "simulate_failure": False,
        },
    )
    assert s2 == 200
    assert r2["status"] == "done"
    assert r2["routing"]["topology"] == "pipeline"
    assert r2["token_savings_pct"] > 90.0

    # 4. Complex Task 3: Fast-path contrast + state/blackboard/CIB contract checks
    s3, r3 = _http_post_json(
        f"{live_board_url}/api/run",
        {
            "goal": "Implement JWT refresh rotation and verify Redis revocation list TTL",
            "simulate_failure": False,
        },
    )
    assert s3 == 200
    assert r3["status"] == "done"
    assert r3["routing"]["topology"] == "fast_path"
    assert r3["nodes_executed"] == 1
    assert r3["token_savings_pct"] > 95.0

    # 5. Hybrid Parallel DAG (d >= 0.7) with DyLAN short-circuit pruning
    s4, r4 = _http_post_json(
        f"{live_board_url}/api/run",
        {
            "goal": (
                "Design, implement, benchmark, and verify a distributed rate-limiter "
                "microservice; must ensure strict Redis token-bucket state, gRPC auth "
                "interceptor, PostgreSQL audit logging, and chaos failover verification "
                "without data loss under concurrent load"
            ),
            "simulate_failure": False,
        },
    )
    assert s4 == 200
    assert r4["status"] == "done"
    assert r4["routing"]["topology"] == "hybrid_dag"
    assert r4["routing"]["difficulty"] >= 0.7
    assert r4["short_circuits_triggered"] >= 1
    assert r4["nodes_pruned"] >= 1
    nodes4 = {n["node_id"]: n for n in r4["dag"]["nodes"]}
    assert nodes4["synthesize"]["status"] == "done"

    # Verify CIB HandoffContracts stay <= 300 tokens on all edges
    for edge in r4["dag"]["edges"]:
        contract = edge.get("contract")
        if contract:
            assert len(contract["summary"]) <= 1200

    # Verify /api/state and /api/events reflect the latest run and history
    st_code, state_raw = _http_get(f"{live_board_url}/api/state")
    assert st_code == 200
    state = json.loads(state_raw)
    assert len(state["history"]) == 4
    assert state["memloom_mode"] in {"memloom", "fallback"}
    assert "artifact:synthesize" in state["blackboard"]["artifacts"]

    ev_code, events_raw = _http_get(f"{live_board_url}/api/events")
    assert ev_code == 200
    events_payload = json.loads(events_raw)
    assert len(events_payload["events"]) > 0


def _call_mcp_tool(server: MCPServer, req_id: int, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    resp = server.handle(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
    )
    assert resp is not None
    assert "result" in resp
    result = resp["result"]
    assert not result.get("isError", False), result
    return json.loads(result["content"][0]["text"])


def test_multiprocess_board_state_store_persistence_across_mcp_instances(tmp_path: Path) -> None:
    state_path = tmp_path / "fluxdag_state.json"

    # Instance 1: decompose and complete "plan"
    store1 = BoardStateStore(state_path=state_path, persist=True)
    server1 = MCPServer(runtime=store1)

    decomposed = _call_mcp_tool(
        server1,
        1,
        "fluxdag_decompose",
        {
            "goal": (
                "Design, implement, benchmark, and verify a distributed rate-limiter "
                "microservice; must ensure strict Redis token-bucket state, gRPC auth "
                "interceptor, PostgreSQL audit logging, and chaos failover verification "
                "without data loss under concurrent load"
            )
        },
    )
    assert decomposed["routing"]["topology"] == "hybrid_dag"
    assert "plan" in {n["node_id"] for n in decomposed["dag"]["nodes"]}
    assert "exec_core" in {n["node_id"] for n in decomposed["dag"]["nodes"]}

    plan_res = _call_mcp_tool(
        server1,
        2,
        "fluxdag_complete_node",
        {
            "node_id": "plan",
            "summary": "Planned rate-limiter architecture and Redis/gRPC contracts.",
            "artifact_content": "architecture-spec-v1",
        },
    )
    assert plan_res["node"]["node_id"] == "plan"
    assert plan_res["node"]["status"] == "done"

    # Instance 2: fresh BoardStateStore + MCPServer hydrating from state_path
    store2 = BoardStateStore(state_path=state_path, persist=True)
    server2 = MCPServer(runtime=store2)

    exec_res = _call_mcp_tool(
        server2,
        3,
        "fluxdag_complete_node",
        {
            "node_id": "exec_core",
            "summary": "Implemented core Redis token-bucket limiter and gRPC interceptor.",
            "artifact_content": "core-impl-v1",
        },
    )
    assert exec_res["node"]["node_id"] == "exec_core"
    assert exec_res["node"]["status"] == "done"

    snap = store2.snapshot()
    nodes = {n["node_id"]: n for n in snap["dag"]["nodes"]}
    assert nodes["plan"]["status"] == "done"
    assert nodes["exec_core"]["status"] == "done"

    plan_to_core = next(
        (
            e
            for e in snap["dag"]["edges"]
            if e["source"] == "plan" and e["target"] == "exec_core"
        ),
        None,
    )
    assert plan_to_core is not None
    assert plan_to_core["contract"] is not None
    assert "Planned rate-limiter architecture" in plan_to_core["contract"]["summary"]
    assert "artifact:plan" in plan_to_core["contract"]["artifact_ids"]

    artifacts = snap["blackboard"]["artifacts"]
    assert "artifact:plan" in artifacts
    assert artifacts["artifact:plan"][-1]["content"] == "architecture-spec-v1"
    assert "artifact:exec_core" in artifacts
    assert artifacts["artifact:exec_core"][-1]["content"] == "core-impl-v1"
