"""Tests for stdio & Streamable HTTP MCP, resources, prompts, SSE board server, installer, and benchmark."""

from __future__ import annotations

import io
import json
from pathlib import Path
import threading
import urllib.request

from fluxdag.benchmark import run_benchmark
from fluxdag.engine import SwarmEngine
from fluxdag.installer import install_target
from fluxdag.live_board import create_server
from fluxdag.mcp_server import MCPServer


def test_mcp_stdio_tools_resources_prompts() -> None:
    engine = SwarmEngine(db_path=":memory:")
    server = MCPServer(engine=engine)
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "fluxdag_create_swarm", "arguments": {"goal": "What is HTTP 404?"}}},
        {"jsonrpc": "2.0", "id": 4, "method": "resources/list"},
        {"jsonrpc": "2.0", "id": 5, "method": "resources/read", "params": {"uri": "fluxdag://swarm/current"}},
        {"jsonrpc": "2.0", "id": 6, "method": "prompts/list"},
        {"jsonrpc": "2.0", "id": 7, "method": "prompts/get", "params": {"name": "swarm-worker", "arguments": {"node_id": "fast_exec"}}},
    ]
    stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
    stdout = io.StringIO()
    server.serve_stdio(stdin=stdin, stdout=stdout)
    resps = [json.loads(ln) for ln in stdout.getvalue().splitlines()]
    assert len(resps) == 7
    assert resps[0]["result"]["protocolVersion"] == "2025-03-26"
    assert len(resps[1]["result"]["tools"]) == 14
    assert resps[2]["result"]["isError"] is False
    assert len(resps[3]["result"]["resources"]) == 3
    assert "fast_exec" in resps[4]["result"]["contents"][0]["text"]
    assert len(resps[5]["result"]["prompts"]) == 2
    assert "fast_exec" in resps[6]["result"]["messages"][0]["content"]["text"]
    engine.close()


def test_http_board_streamable_mcp_and_sse() -> None:
    engine = SwarmEngine(db_path=":memory:")
    srv = create_server(host="127.0.0.1", port=0, engine=engine)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        # UI + Health
        html = urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5).read().decode("utf-8")
        assert "FluxDAG v2.0" in html
        health = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5).read().decode("utf-8"))
        assert health["version"] == "2.0.0"

        # Streamable HTTP MCP endpoint
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/mcp",
            data=json.dumps({"jsonrpc": "2.0", "id": 10, "method": "tools/list"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        mcp_resp = json.loads(urllib.request.urlopen(req, timeout=5).read().decode("utf-8"))
        assert len(mcp_resp["result"]["tools"]) == 14

        # SSE endpoint sends initial connected event cleanly
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/events", timeout=5) as sse:
            first_line = sse.readline().decode("utf-8").strip()
            assert first_line.startswith("data:")
            assert "connected" in first_line

        # Install snippets endpoint reflects live port for all 4 clients
        snips = json.loads(
            urllib.request.urlopen(f"http://127.0.0.1:{port}/api/install-snippets", timeout=5).read().decode("utf-8")
        )
        assert snips["http_url"] == f"http://127.0.0.1:{port}/mcp"
        assert set(snips["targets"]) == {"antigravity", "claude", "codex", "cursor"}
        assert f":{port}/mcp" in snips["targets"]["claude"]["http"]["content"]

        # Async swarm launch returns immediately with run_id and finishes cleanly
        import time

        launch_req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/swarms",
            data=json.dumps({
                "goal": "What is HTTP 404?",
                "adapter": "mock",
                "mode": "autonomous",
                "async_run": True,
                "step_delay_s": 0.02,
            }).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        launched = json.loads(urllib.request.urlopen(launch_req, timeout=5).read().decode("utf-8"))
        assert launched["run_id"]
        deadline = time.time() + 3.0
        final_status = None
        while time.time() < deadline:
            st = json.loads(
                urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/api/state?run_id={launched['run_id']}", timeout=5
                ).read().decode("utf-8")
            )
            final_status = st["run"]["status"]
            if final_status in ("done", "failed"):
                break
            time.sleep(0.05)
        assert final_status == "done"

        # Reset endpoint clears all runs cleanly
        reset_req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/reset",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        reset_resp = json.loads(urllib.request.urlopen(reset_req, timeout=5).read().decode("utf-8"))
        assert reset_resp["ok"] is True
        assert reset_resp["deleted_runs"] >= 1
        st_after = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=5).read().decode("utf-8"))
        assert st_after["runs"] == []
    finally:
        srv.shutdown()
        srv.server_close()
        engine.close()


def test_installer_apply_all(tmp_path: Path) -> None:
    items = install_target("all", project_dir=tmp_path, apply=True)
    assert len(items) == 4
    for item in items:
        assert item["written_path"] is not None
        assert Path(item["written_path"]).exists()


def test_real_benchmark_harness() -> None:
    rows = run_benchmark()
    assert len(rows) == 4
    # Scenario 1 passed with 2 real worktrees landed
    s1 = rows[0]
    assert s1["recovered"] is True
    assert s1["worktrees_landed"] == 2
    assert s1["cib_bytes"] < s1["broadcast_bytes"]
    # Scenario 2 recovered via real ShellAdapter fail -> TDAG split -> patch -> pass
    s2_flux = rows[2]
    assert s2_flux["recovered"] is True
    assert s2_flux["splits"] == 1
    # Scenario 3 fast-path
    assert rows[3]["nodes_executed"] == 1
