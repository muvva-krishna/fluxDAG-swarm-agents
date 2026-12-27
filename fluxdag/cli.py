"""Unified CLI for FluxDAG v2.0 (`fluxdag` entrypoint)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Sequence

from fluxdag.benchmark import print_benchmark
from fluxdag.engine import SwarmEngine
from fluxdag.installer import install_target
from fluxdag.live_board import serve_live_board
from fluxdag.mcp_server import run_stdio_server


def _cmd_init(workspace: str | None) -> int:
    root = Path(workspace or Path.cwd()).resolve()
    db_dir = root / ".fluxdag"
    db_dir.mkdir(parents=True, exist_ok=True)
    db_path = db_dir / "fluxdag.db"
    engine = SwarmEngine(db_path=db_path)
    engine.close()
    print(f"Initialized FluxDAG v2.0 workspace store at {db_path}")
    return 0


def _cmd_demo() -> int:
    engine = SwarmEngine(db_path=":memory:")
    print("=== FluxDAG v2.0 Demo 1: Simple Fast-Path ===")
    r1 = engine.run_autonomous_sync(goal="What is the HTTP status code for Not Found?", adapter="mock")
    print(
        f"run={r1.run_id} topology={r1.routing.topology.value if r1.routing else 'custom'} "
        f"nodes={r1.nodes_executed} tokens={r1.tokens_used} status={r1.status}"
    )
    print(f"Output: {r1.final_output}\n")

    print("=== FluxDAG v2.0 Demo 2: Complex Hybrid DAG + TDAG Recovery ===")
    r2 = engine.run_autonomous_sync(
        goal="Design, implement, benchmark, and verify a parallel lease-locked cache with fault recovery",
        adapter="mock",
        simulate_failure=True,
    )
    print(
        f"run={r2.run_id} topology={r2.routing.topology.value if r2.routing else 'custom'} "
        f"nodes={r2.nodes_executed} splits={r2.splits_triggered} pruned={r2.nodes_pruned} "
        f"cib={r2.cib_handoff_bytes}B vs bcast={r2.broadcast_handoff_bytes}B status={r2.status}"
    )
    print(f"Output: {r2.final_output}")
    engine.close()
    return 0


def _cmd_run(
    goal: str,
    adapter: str,
    worktree: bool,
    workspace: str | None,
    simulate_failure: bool,
    as_json: bool,
    db_path: str | None,
) -> int:
    engine = SwarmEngine(db_path=db_path)
    res = engine.run_autonomous_sync(
        goal=goal,
        adapter=adapter,
        workspace_root=workspace or Path.cwd(),
        isolation="worktree" if worktree else "inherit",
        simulate_failure=simulate_failure,
    )
    engine.close()
    if as_json:
        print(json.dumps(res.to_dict(), indent=2, default=str))
    else:
        print(
            f"[{res.status}] run={res.run_id} adapter={adapter} "
            f"nodes={res.nodes_executed} splits={res.splits_triggered} "
            f"wt_landed={res.worktrees_landed} tokens={res.tokens_used} "
            f"cib={res.cib_handoff_bytes}B/bcast={res.broadcast_handoff_bytes}B"
        )
        print(res.final_output)
    return 0 if res.status == "done" else 1


def _cmd_status(run_id: str | None, db_path: str | None) -> int:
    engine = SwarmEngine(db_path=db_path)
    snap = engine.snapshot(run_id=run_id)
    engine.close()
    print(json.dumps(snap, indent=2, default=str))
    return 0


def _cmd_install(
    target: str,
    http_url: str | None,
    project_dir: str | None,
    apply: bool,
) -> int:
    items = install_target(target=target, http_url=http_url, project_dir=project_dir, apply=apply)
    for item in items:
        print(f"=== {item['target']} ({item['format']}) ===")
        if item["written_path"]:
            print(f"Wrote: {item['written_path']}")
        else:
            print(f"Project path: {item['project_path']} | Global hint: {item['global_hint']}")
        print(item["content"].rstrip())
        print(item["instructions"])
        print()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fluxdag",
        description="FluxDAG v2.0 — Antigravity-Swarm-Grade Universal DAG Swarm Engine & MCP Control Plane",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    init_p = sub.add_parser("init", help="Initialize a local .fluxdag/fluxdag.db workspace store")
    init_p.add_argument("--workspace", default=None, help="Workspace directory (default: cwd)")

    sub.add_parser("demo", help="Run offline fast-path and TDAG recovery demos")
    sub.add_parser("benchmark", help="Run real local git-worktree and ShellAdapter benchmark suite")

    serve_p = sub.add_parser("serve", help="Start Live Mission Control UI + SSE + Streamable HTTP /mcp")
    serve_p.add_argument("--host", default="127.0.0.1")
    serve_p.add_argument("--port", type=int, default=8765)
    serve_p.add_argument("--db", default=None, help="SQLite DB path")

    sub.add_parser("mcp", help="Start stdio JSON-RPC 2.0 MCP server")

    run_p = sub.add_parser("run", help="Run a goal autonomously via pluggable worker adapter")
    run_p.add_argument("goal", help="Goal prompt to execute")
    run_p.add_argument("--adapter", default="mock", choices=["mock", "shell", "codex", "claude", "openai"])
    run_p.add_argument("--worktree", action="store_true", help="Isolate parallel workers in git worktrees")
    run_p.add_argument("--workspace", default=None, help="Workspace root directory")
    run_p.add_argument("--simulate-failure", action="store_true")
    run_p.add_argument("--json", action="store_true")
    run_p.add_argument("--db", default=None, help="SQLite DB path")

    status_p = sub.add_parser("status", help="Print JSON snapshot of current or specified swarm run")
    status_p.add_argument("--run-id", default=None)
    status_p.add_argument("--db", default=None)

    inst_p = sub.add_parser("install", help="Generate/apply MCP configs for Antigravity, Claude, Codex, or Cursor")
    inst_p.add_argument("target", choices=["antigravity", "claude", "codex", "cursor", "all"])
    inst_p.add_argument("--http", dest="http_url", default=None, help="Use Streamable HTTP URL (e.g. http://127.0.0.1:8765/mcp)")
    inst_p.add_argument("--project", dest="project_dir", default=None, help="Project directory for --apply")
    inst_p.add_argument("--apply", action="store_true", help="Merge/write project-local config file")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init":
        return _cmd_init(args.workspace)
    if args.command == "demo":
        return _cmd_demo()
    if args.command == "benchmark":
        print_benchmark()
        return 0
    if args.command == "serve":
        serve_live_board(host=args.host, port=args.port, db_path=args.db)
        return 0
    if args.command == "mcp":
        run_stdio_server()
        return 0
    if args.command == "run":
        return _cmd_run(
            goal=args.goal,
            adapter=args.adapter,
            worktree=args.worktree,
            workspace=args.workspace,
            simulate_failure=args.simulate_failure,
            as_json=args.json,
            db_path=args.db,
        )
    if args.command == "status":
        return _cmd_status(run_id=args.run_id, db_path=args.db)
    if args.command == "install":
        return _cmd_install(
            target=args.target,
            http_url=args.http_url,
            project_dir=args.project_dir,
            apply=args.apply,
        )

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
