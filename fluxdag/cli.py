"""Unified CLI for FluxDAG (`fluxdag` entrypoint)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Sequence

from fluxdag.benchmark import print_benchmark
from fluxdag.live_board import serve_live_board
from fluxdag.mcp_server import run_stdio_server
from fluxdag.scheduler import FluxScheduler


def _repo_root() -> str:
    return str(Path(__file__).resolve().parent.parent)


def _cmd_demo() -> int:
    scheduler = FluxScheduler()

    print("=== FluxDAG Demo 1: Simple Fast-Path (DAAO d < 0.3) ===")
    simple_res = scheduler.run_sync("What is the HTTP status code for Not Found?")
    print(
        f"Topology: {simple_res.routing.topology.value} | "
        f"Difficulty: {simple_res.routing.difficulty:.2f} | "
        f"Nodes: {simple_res.nodes_executed} | "
        f"Tokens: {simple_res.tokens_used} (vs {simple_res.group_chat_baseline_tokens} group-chat, "
        f"{simple_res.token_savings_pct:.1f}% saved)"
    )
    print(f"Output: {simple_res.final_output}\n")

    print("=== FluxDAG Demo 2: Complex Hybrid DAG + Injected Failure Recovery (TDAG split_node) ===")
    complex_res = scheduler.run_sync(
        "Design, implement, benchmark, and verify a lease-locked distributed cache with fault recovery",
        simulate_failure=True,
    )
    print(
        f"Topology: {complex_res.routing.topology.value} | "
        f"Difficulty: {complex_res.routing.difficulty:.2f} | "
        f"Status: {complex_res.status} | "
        f"Splits: {complex_res.splits_triggered} | "
        f"Pruned: {complex_res.nodes_pruned} | "
        f"Tokens: {complex_res.tokens_used} (vs {complex_res.group_chat_baseline_tokens}, "
        f"{complex_res.token_savings_pct:.1f}% saved)"
    )
    print(f"Output: {complex_res.final_output}")
    return 0


def _cmd_run(goal: str, simulate_failure: bool, as_json: bool) -> int:
    scheduler = FluxScheduler()
    res = scheduler.run_sync(goal, simulate_failure=simulate_failure)
    if as_json:
        print(json.dumps(res.to_dict(), indent=2, default=str))
    else:
        print(
            f"[{res.status}] topology={res.routing.topology.value} "
            f"difficulty={res.routing.difficulty:.2f} "
            f"tokens={res.tokens_used}/{res.group_chat_baseline_tokens} "
            f"savings={res.token_savings_pct:.1f}% "
            f"splits={res.splits_triggered} pruned={res.nodes_pruned}"
        )
        print(res.final_output)
    return 0


def _cmd_print_config(target: str) -> int:
    root = _repo_root()
    if target == "antigravity":
        cfg = {
            "mcpServers": {
                "fluxdag": {
                    "command": "python3",
                    "args": ["-m", "fluxdag.mcp_server"],
                    "env": {"PYTHONPATH": root},
                }
            }
        }
        print(json.dumps(cfg, indent=2))
        return 0

    if target == "codex":
        print(
            "[mcp_servers.fluxdag]\n"
            'command = "python3"\n'
            'args = ["-m", "fluxdag.mcp_server"]\n\n'
            "[mcp_servers.fluxdag.env]\n"
            f'PYTHONPATH = "{root}"'
        )
        return 0

    raise ValueError(f"Unsupported config target: {target}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="fluxdag",
        description="FluxDAG — Dynamic DAG Swarm Coordinator CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run offline fast-path and failure-recovery demos")
    sub.add_parser("benchmark", help="Compare Flat Group-Chat vs Static DAG vs FluxDAG")

    serve_p = sub.add_parser("serve", help="Start the Live Swarm Board HTTP UI")
    serve_p.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    serve_p.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")

    sub.add_parser("mcp", help="Start the stdio JSON-RPC 2.0 MCP server")

    run_p = sub.add_parser("run", help="Execute a goal through FluxScheduler")
    run_p.add_argument("goal", help="Goal prompt to execute")
    run_p.add_argument(
        "--simulate-failure",
        action="store_true",
        help="Inject a first-attempt VERIFY failure to trigger TDAG split_node recovery",
    )
    run_p.add_argument("--json", action="store_true", help="Print full RunResult as JSON")

    cfg_p = sub.add_parser("print-config", help="Print Antigravity or Codex MCP config")
    cfg_p.add_argument("target", choices=["antigravity", "codex"], help="Target client config")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        return _cmd_demo()
    if args.command == "benchmark":
        print_benchmark()
        return 0
    if args.command == "serve":
        serve_live_board(host=args.host, port=args.port)
        return 0
    if args.command == "mcp":
        run_stdio_server()
        return 0
    if args.command == "run":
        return _cmd_run(args.goal, simulate_failure=args.simulate_failure, as_json=args.json)
    if args.command == "print-config":
        return _cmd_print_config(args.target)

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
