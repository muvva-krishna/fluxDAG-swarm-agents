"""Universal MCP & instruction installer for Antigravity, Claude Code, Codex CLI, and Cursor."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

TARGETS = ("antigravity", "claude", "codex", "cursor")


def _repo_root() -> str:
    return str(Path(__file__).resolve().parent.parent)


def _mcp_server_entry(http_url: str | None = None, repo_root: str | None = None) -> dict[str, Any]:
    if http_url:
        return {"url": http_url}
    root = repo_root or _repo_root()
    return {
        "command": "python3",
        "args": ["-m", "fluxdag.mcp_server"],
        "env": {"PYTHONPATH": root},
    }


def _codex_toml(http_url: str | None = None, repo_root: str | None = None) -> str:
    if http_url:
        return f'[mcp_servers.fluxdag]\nurl = "{http_url}"\n'
    root = repo_root or _repo_root()
    return (
        "[mcp_servers.fluxdag]\n"
        'command = "python3"\n'
        'args = ["-m", "fluxdag.mcp_server"]\n\n'
        "[mcp_servers.fluxdag.env]\n"
        f'PYTHONPATH = "{root}"\n'
    )


def render_config(target: str, http_url: str | None = None, repo_root: str | None = None) -> dict[str, Any]:
    """Return config text, suggested path, and instructions for a supported AI client."""
    t = target.lower()
    if t not in TARGETS:
        raise ValueError(f"Unsupported target '{target}'. Choose from: {', '.join(TARGETS)}, all")

    entry = _mcp_server_entry(http_url=http_url, repo_root=repo_root)
    if t == "antigravity":
        content = json.dumps({"mcpServers": {"fluxdag": entry}}, indent=2) + "\n"
        return {
            "target": t,
            "format": "json",
            "project_path": ".antigravity/mcp.json",
            "global_hint": "~/.gemini/antigravity/mcp_config.json",
            "content": content,
            "instructions": (
                "Add the JSON under `mcpServers` in your Antigravity MCP config. "
                "Optionally copy `integrations/skill/SKILL.md` into your skills directory."
            ),
        }

    if t == "claude":
        content = json.dumps({"mcpServers": {"fluxdag": entry}}, indent=2) + "\n"
        cmd = (
            f"claude mcp add --transport http fluxdag {http_url}"
            if http_url
            else f'claude mcp add fluxdag --env PYTHONPATH={repo_root or _repo_root()} -- python3 -m fluxdag.mcp_server'
        )
        return {
            "target": t,
            "format": "json",
            "project_path": ".mcp.json",
            "global_hint": "~/.claude.json",
            "content": content,
            "instructions": f"Or run:\n  {cmd}\nAnd append `integrations/CLAUDE_SNIPPET.md` to your CLAUDE.md.",
        }

    if t == "codex":
        content = _codex_toml(http_url=http_url, repo_root=repo_root)
        return {
            "target": t,
            "format": "toml",
            "project_path": ".codex/config.toml",
            "global_hint": "~/.codex/config.toml",
            "content": content,
            "instructions": "Append to `~/.codex/config.toml` and reference `integrations/AGENTS_SNIPPET.md` in AGENTS.md.",
        }

    # cursor
    content = json.dumps({"mcpServers": {"fluxdag": entry}}, indent=2) + "\n"
    return {
        "target": t,
        "format": "json",
        "project_path": ".cursor/mcp.json",
        "global_hint": "~/.cursor/mcp.json",
        "content": content,
        "instructions": "Write `.cursor/mcp.json` (merge if existing). Optionally add `.cursor/rules/fluxdag.mdc`.",
    }


def _merge_json_file(path: Path, new_data: dict[str, Any]) -> None:
    if path.exists():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            existing = {}
    else:
        existing = {}
    if not isinstance(existing, dict):
        existing = {}
    mcp = existing.setdefault("mcpServers", {})
    if isinstance(mcp, dict):
        mcp.update(new_data.get("mcpServers", {}))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(existing, indent=2) + "\n", encoding="utf-8")


def _merge_toml_file(path: Path, block: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        existing = path.read_text(encoding="utf-8")
        if "[mcp_servers.fluxdag]" in existing:
            return
        sep = "" if existing.endswith("\n") else "\n"
        path.write_text(existing + sep + "\n" + block, encoding="utf-8")
    else:
        path.write_text(block, encoding="utf-8")


def install_target(
    target: str,
    http_url: str | None = None,
    project_dir: str | Path | None = None,
    apply: bool = False,
    repo_root: str | None = None,
) -> list[dict[str, Any]]:
    """Render (and optionally merge/write project-local) configs for one target or 'all'."""
    selected = list(TARGETS) if target.lower() == "all" else [target.lower()]
    results: list[dict[str, Any]] = []
    for t in selected:
        info = render_config(t, http_url=http_url, repo_root=repo_root)
        written_path: str | None = None
        if apply:
            base = Path(project_dir or Path.cwd()).resolve()
            dest = base / info["project_path"]
            if info["format"] == "json":
                _merge_json_file(dest, json.loads(info["content"]))
            else:
                _merge_toml_file(dest, info["content"])
            written_path = str(dest)
        info["written_path"] = written_path
        results.append(info)
    return results
