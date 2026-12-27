"""Tests for SwarmEngine, ShellAdapter TDAG recovery, OpenAICompatAdapter, CLI adapters, and worker control."""

from __future__ import annotations

import asyncio
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import threading

from fluxdag.adapters import (
    AdapterRegistry,
    AdapterResult,
    ClaudeCLIAdapter,
    CodexCLIAdapter,
    MockAdapter,
    OpenAICompatAdapter,
    parse_codex_jsonl_event,
)
from fluxdag.engine import SwarmEngine
from fluxdag.models import DAGNode, HandoffContract, OperatorType


def test_shell_adapter_failure_triggers_tdag_recovery(tmp_path: Path) -> None:
    target = tmp_path / "mod.py"
    target.write_text("VALUE = 0\n", encoding="utf-8")

    def _handler(node: DAGNode, prompt: str, workspace: Path, preds: list[HandoffContract]) -> AdapterResult:
        if node.operator == OperatorType.DIAGNOSE:
            return AdapterResult(content="VALUE is 0 instead of 42", summary="VALUE should be 42")
        if node.operator == OperatorType.PATCH:
            (workspace / "mod.py").write_text("VALUE = 42\n", encoding="utf-8")
            return AdapterResult(content="patched mod.py", summary="Set VALUE = 42", files_changed=["mod.py"])
        return AdapterResult(content="ok", summary="ok")

    engine = SwarmEngine(db_path=":memory:", adapters=AdapterRegistry({"mock": MockAdapter(handler=_handler)}))
    res = engine.run_autonomous_sync(
        goal="Verify mod.py VALUE == 42",
        nodes=[
            {
                "node_id": "verify",
                "goal": "Check mod.VALUE == 42",
                "operator": "verify",
                "adapter": "shell",
                "command": "python3 -c \"import mod; assert mod.VALUE == 42\"",
                "metadata": {"diagnose_adapter": "mock", "patch_adapter": "mock"},
            }
        ],
        workspace_root=tmp_path,
    )
    engine.close()
    assert res.status == "done"
    assert res.splits_triggered == 1
    assert res.nodes_executed == 4  # verify(fail) -> diagnose -> patch -> retest(pass)


def test_openai_compat_adapter_against_local_stub() -> None:
    class _Stub(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def do_POST(self) -> None:  # noqa: N802
            ln = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(ln).decode("utf-8"))
            resp = json.dumps(
                {
                    "choices": [{"message": {"content": f"reply:{body['model']}"}}],
                    "usage": {"prompt_tokens": 11, "completion_tokens": 7},
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    srv = HTTPServer(("127.0.0.1", 0), _Stub)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        adapter = OpenAICompatAdapter(base_url=f"http://127.0.0.1:{port}/v1", api_key="test-key", default_model="stub-m")
        node = DAGNode(node_id="n1", goal="hi", operator=OperatorType.EXECUTE)
        res = asyncio.run(adapter.execute(node, "hello", Path("."), []))
        assert res.status == "ok"
        assert res.content == "reply:stub-m"
        assert res.tokens_in == 11 and res.tokens_out == 7
    finally:
        srv.shutdown()
        srv.server_close()


def test_cli_adapters_build_args() -> None:
    node = DAGNode(node_id="n1", goal="fix", operator=OperatorType.EXECUTE, model="gpt-test")
    codex_args = CodexCLIAdapter().build_args(node, Path("/tmp/ws"))
    assert codex_args[0] == "codex"
    assert "--full-auto" not in codex_args
    assert "-s" in codex_args and "workspace-write" in codex_args
    assert "--json" in codex_args
    assert "--skip-git-repo-check" in codex_args
    assert "-m" in codex_args and "gpt-test" in codex_args
    assert codex_args[-1] == "-"

    resume_node = DAGNode(node_id="n2", goal="continue", operator=OperatorType.EXECUTE, adapter="codex_resume")
    resume_args = CodexCLIAdapter().build_args(resume_node, Path("/tmp/ws"))
    assert resume_args == ["codex", "exec", "resume", "--last", "--skip-git-repo-check", "--json", "-"]
    assert "codex_resume" in AdapterRegistry().list_names()

    claude_args = ClaudeCLIAdapter().build_args(node, "do it")
    assert "claude" in claude_args[0] and "--model" in claude_args and "gpt-test" in claude_args


def test_parse_codex_jsonl_event_and_activity_tracking() -> None:
    act1, _, _, _ = parse_codex_jsonl_event(
        {"type": "item.started", "item": {"type": "command_execution", "command": "pytest -q"}}
    )
    assert act1 == "Running: pytest -q"

    act2, final_txt, _, _ = parse_codex_jsonl_event(
        {"type": "item.completed", "item": {"type": "agent_message", "text": "Patched bug in wal.py"}}
    )
    assert final_txt == "Patched bug in wal.py"
    assert act2 and "Drafting:" in act2

    _, _, tok_in, tok_out = parse_codex_jsonl_event(
        {"type": "turn.completed", "usage": {"input_tokens": 120, "output_tokens": 45}}
    )
    assert tok_in == 120 and tok_out == 45

    engine = SwarmEngine(db_path=":memory:")
    created = engine.create_swarm("What is HTTP 404?")
    run_id = created["run_id"]
    engine.update_worker_activity("fast_exec", "Editing wal.py", run_id=run_id)
    snap = engine.snapshot(run_id=run_id)
    assert snap["workers"][0]["current_activity"] == "Editing wal.py"
    assert any(ev["type"] == "worker_activity" for ev in snap["events"])
    engine.close()


def test_worker_control_switch_model_and_kill() -> None:
    engine = SwarmEngine(db_path=":memory:")
    created = engine.create_swarm("Design and verify parallel distributed cache with recovery")
    run_id = created["run_id"]
    updated = engine.switch_model("all", "claude-sonnet-4", run_id=run_id)
    assert len(updated) >= 1
    snap = engine.snapshot(run_id=run_id)
    assert all(w["model"] == "claude-sonnet-4" for w in snap["workers"])

    victim = updated[0]
    killed = engine.kill_worker(victim, run_id=run_id)
    assert killed["worker"]["state"] == "killed"
    engine.close()
