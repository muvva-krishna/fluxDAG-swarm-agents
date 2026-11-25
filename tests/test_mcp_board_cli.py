"""Tests for fluxdag.mcp_server, fluxdag.live_board, and fluxdag.cli."""

import json

import pytest

from fluxdag.cli import main as cli_main
from fluxdag.live_board import BoardStateStore, handle_http_request
from fluxdag.mcp_server import handle_rpc_request


def test_mcp_server_initialize_tools_list_and_tools_call() -> None:
    runtime = BoardStateStore()

    init_resp = handle_rpc_request(
        runtime,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
    )
    assert init_resp is not None
    assert init_resp["id"] == 1
    assert init_resp["result"]["serverInfo"]["name"] == "fluxdag"

    list_resp = handle_rpc_request(
        runtime,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    )
    assert list_resp is not None
    tool_names = {t["name"] for t in list_resp["result"]["tools"]}
    assert {
        "fluxdag_plan_and_run",
        "fluxdag_decompose",
        "fluxdag_blackboard_read",
        "fluxdag_blackboard_commit",
        "fluxdag_acquire_lease",
        "fluxdag_board_status",
    }.issubset(tool_names)

    decomp_resp = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_decompose",
                "arguments": {"goal": "Summarize README"},
            },
        },
    )
    assert decomp_resp is not None
    assert decomp_resp["result"]["isError"] is False
    decomp_payload = json.loads(decomp_resp["result"]["content"][0]["text"])
    assert decomp_payload["routing"]["topology"] == "fast_path"

    lease_resp = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_acquire_lease",
                "arguments": {"key": "design_doc", "node_id": "node_1", "action": "acquire"},
            },
        },
    )
    assert lease_resp is not None
    assert lease_resp["result"]["isError"] is False

    conflict_commit = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_blackboard_commit",
                "arguments": {
                    "key": "design_doc",
                    "node_id": "node_2",
                    "content": {"draft": 1},
                },
            },
        },
    )
    assert conflict_commit is not None
    assert conflict_commit["result"]["isError"] is True

    ok_commit = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_blackboard_commit",
                "arguments": {
                    "key": "design_doc",
                    "node_id": "node_1",
                    "content": {"draft": 1},
                },
            },
        },
    )
    assert ok_commit is not None
    assert ok_commit["result"]["isError"] is False

    read_resp = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_blackboard_read",
                "arguments": {"key": "design_doc"},
            },
        },
    )
    assert read_resp is not None
    assert read_resp["result"]["isError"] is False
    read_payload = json.loads(read_resp["result"]["content"][0]["text"])
    assert read_payload["version"] == 1
    assert read_payload["content"] == {"draft": 1}

    run_resp = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_plan_and_run",
                "arguments": {
                    "goal": "Implement and test an API cache module, then verify performance constraints before release",
                    "simulate_failure": True,
                },
            },
        },
    )
    assert run_resp is not None
    assert run_resp["result"]["isError"] is False
    run_payload = json.loads(run_resp["result"]["content"][0]["text"])
    assert run_payload["status"] == "done"
    assert run_payload["splits_triggered"] >= 1

    status_resp = handle_rpc_request(
        runtime,
        {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {"name": "fluxdag_board_status", "arguments": {}},
        },
    )
    assert status_resp is not None
    assert status_resp["result"]["isError"] is False
    status_payload = json.loads(status_resp["result"]["content"][0]["text"])
    assert status_payload["metrics"]["status"] == "done"


def test_live_board_http_handlers() -> None:
    store = BoardStateStore()

    code, ctype, body = handle_http_request(store, "GET", "/")
    assert code == 200
    assert "text/html" in ctype
    assert b"FluxDAG" in body

    code, ctype, body = handle_http_request(store, "GET", "/api/state")
    assert code == 200
    assert "application/json" in ctype
    state = json.loads(body.decode("utf-8"))
    assert "dag" in state
    assert "blackboard" in state

    bad_code, _, _ = handle_http_request(store, "POST", "/api/run", json.dumps({"goal": ""}))
    assert bad_code == 400

    run_code, run_ctype, run_body = handle_http_request(
        store,
        "POST",
        "/api/run",
        json.dumps({"goal": "Summarize changelog", "simulate_failure": False}),
    )
    assert run_code == 200
    assert "application/json" in run_ctype
    run_data = json.loads(run_body.decode("utf-8"))
    assert run_data["status"] == "done"
    assert run_data["tokens_used"] < run_data["group_chat_baseline_tokens"]

    ev_code, _, ev_body = handle_http_request(store, "GET", "/api/events")
    assert ev_code == 200
    ev_data = json.loads(ev_body.decode("utf-8"))
    assert len(ev_data["events"]) > 0


def test_cli_benchmark_and_demo(capsys: pytest.CaptureFixture[str]) -> None:
    rc_bench = cli_main(["benchmark"])
    assert rc_bench == 0
    bench_out = capsys.readouterr().out
    assert "FluxDAG" in bench_out
    assert "Flat Group-Chat" in bench_out

    rc_demo = cli_main(["demo"])
    assert rc_demo == 0
    demo_out = capsys.readouterr().out
    assert "Demo 1" in demo_out
    assert "Demo 2" in demo_out
