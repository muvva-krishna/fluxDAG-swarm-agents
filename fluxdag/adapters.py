"""Pluggable real worker adapters for FluxDAG v2.0 with live activity streaming."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import shutil
from typing import Any, Callable, Protocol, runtime_checkable
import urllib.error
import urllib.request

from fluxdag.models import BoardMessage, DAGNode, HandoffContract, OperatorType, truncate_summary

ActivityCallback = Callable[[str], None]


def _notify(cb: ActivityCallback | None, text: str) -> None:
    if cb is None:
        return
    cleaned = " ".join(str(text).split()).strip()
    if not cleaned:
        return
    try:
        cb(truncate_summary(cleaned, 120))
    except Exception:
        pass


@dataclass
class AdapterResult:
    """Structured result returned by any FluxDAG worker adapter."""

    content: str
    summary: str
    status: str = "ok"
    tokens_in: int = 0
    tokens_out: int = 0
    confidence: float = 0.9
    error: str | None = None
    files_changed: list[str] = field(default_factory=list)
    exit_code: int | None = None
    consensus_vote: bool = False
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def total_tokens(self) -> int:
        return self.tokens_in + self.tokens_out

    def to_dict(self) -> dict[str, Any]:
        return {
            "content": self.content,
            "summary": self.summary,
            "status": self.status,
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "confidence": self.confidence,
            "error": self.error,
            "files_changed": list(self.files_changed),
            "exit_code": self.exit_code,
            "consensus_vote": self.consensus_vote,
            "raw": dict(self.raw),
        }


@runtime_checkable
class WorkerAdapter(Protocol):
    """Protocol implemented by all real and offline FluxDAG worker adapters."""

    name: str

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        ...


def build_worker_prompt(
    node: DAGNode,
    predecessor_contracts: list[HandoffContract],
    board_mentions: list[BoardMessage] | None = None,
) -> str:
    """Build a compact CIB-bounded worker prompt (never dumps full swarm history)."""
    parts: list[str] = [
        f"ROLE: {node.metadata.get('role', node.operator.value)}",
        f"NODE: {node.node_id} (operator={node.operator.value})",
        f"GOAL: {node.goal}",
    ]
    if node.metadata.get("error_context"):
        parts.append(f"ERROR CONTEXT:\n{truncate_summary(str(node.metadata['error_context']), 800)}")
    if predecessor_contracts:
        lines = ["UPSTREAM CIB HANDOFFS:"]
        for c in predecessor_contracts:
            files = f" | files={','.join(c.files_changed)}" if c.files_changed else ""
            lines.append(f"- [{c.source_node}] ({c.status}{files}): {c.summary}")
        parts.append("\n".join(lines))
    if board_mentions:
        lines = ["RELEVANT @MENTIONS:"]
        for m in board_mentions[-5:]:
            lines.append(f"- {m.sender} ({m.kind}): {truncate_summary(m.body, 400)}")
        parts.append("\n".join(lines))
    return "\n\n".join(parts)


class ShellAdapter:
    """Runs a real shell command inside the node's workspace (ideal for VERIFY/test nodes)."""

    name = "shell"

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        command = node.command or node.metadata.get("command")
        if not command:
            return AdapterResult(
                content="",
                summary=f"ShellAdapter node '{node.node_id}' is missing 'command'.",
                status="failed",
                confidence=0.0,
                error="Missing shell command on node",
                exit_code=2,
            )

        _notify(on_activity, f"Running: {command}")
        timeout_s = float(node.metadata.get("timeout_s", 120.0))
        proc_env = dict(os.environ)
        if env:
            proc_env.update(env)

        proc = await asyncio.create_subprocess_shell(
            str(command),
            cwd=str(workspace),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
        )
        try:
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return AdapterResult(
                content="",
                summary=f"Command timed out after {timeout_s}s: {command}",
                status="failed",
                confidence=0.0,
                error=f"Timeout after {timeout_s}s",
                exit_code=124,
            )

        stdout = stdout_b.decode("utf-8", errors="replace").strip()
        stderr = stderr_b.decode("utf-8", errors="replace").strip()
        combined = "\n".join(part for part in (stdout, stderr) if part).strip()
        tail = combined[-1000:] if len(combined) > 1000 else combined
        rc = proc.returncode or 0

        if rc == 0:
            summary = truncate_summary(
                f"Command passed (exit 0): {command}" + (f"\n{tail}" if tail else "")
            )
            return AdapterResult(
                content=combined,
                summary=summary,
                status="ok",
                confidence=0.98,
                exit_code=0,
                raw={"command": command, "adapter": self.name},
            )

        err_msg = tail or f"Command exited with code {rc}"
        return AdapterResult(
            content=combined,
            summary=truncate_summary(f"Command failed (exit {rc}): {command}\n{err_msg}"),
            status="failed",
            confidence=0.1,
            error=err_msg,
            exit_code=rc,
            raw={"command": command, "adapter": self.name},
        )


def parse_codex_jsonl_event(event: dict[str, Any]) -> tuple[str | None, str | None, int, int]:
    """Extract (activity, final_text, tokens_in, tokens_out) from a Codex CLI --json line."""
    etype = str(event.get("type", ""))
    activity: str | None = None
    final_text: str | None = None
    tok_in = 0
    tok_out = 0

    item = event.get("item") if isinstance(event.get("item"), dict) else {}
    itype = str(item.get("type", ""))

    if etype in ("item.started", "item.updated", "item.completed"):
        if itype == "command_execution":
            cmd = str(item.get("command", "")).strip()
            if cmd:
                activity = f"Running: {cmd}"
        elif itype == "file_change":
            changes = item.get("changes") or []
            if changes and isinstance(changes[0], dict):
                activity = f"Editing: {changes[0].get('path', 'file')}"
            else:
                activity = "Applying file edits..."
        elif itype == "reasoning":
            txt = str(item.get("text", "")).strip()
            if txt:
                activity = f"Thinking: {txt}"
        elif itype == "agent_message":
            txt = str(item.get("text", "")).strip()
            if txt:
                activity = f"Drafting: {txt}"
                if etype == "item.completed":
                    final_text = txt
        elif itype == "mcp_tool_call":
            tool = str(item.get("tool", item.get("name", "tool")))
            activity = f"Calling tool: {tool}"
    elif etype == "turn.completed":
        usage = event.get("usage") or {}
        tok_in = int(usage.get("input_tokens", 0) or 0)
        tok_out = int(usage.get("output_tokens", 0) or 0)
    elif etype == "thread.started":
        activity = "Codex session started"
    elif etype == "turn.started":
        activity = "Codex turn started"
    elif etype == "error":
        msg = str(event.get("message", "")).strip()
        if msg:
            activity = f"Error: {msg}"

    return activity, final_text, tok_in, tok_out


def _resolve_codex_home(env: dict[str, str]) -> str | None:
    """Locate the user's authenticated ~/.codex directory even under sandboxed HOME."""
    explicit = env.get("CODEX_HOME")
    if explicit and Path(explicit).is_dir():
        return explicit
    home_codex = Path.home() / ".codex"
    if (home_codex / "auth.json").exists():
        return str(home_codex)
    user = env.get("USER") or ""
    if user:
        candidate = Path("/home") / user / ".codex"
        if (candidate / "auth.json").exists():
            return str(candidate)
    return None


class CodexCLIAdapter:
    """Runs OpenAI Codex CLI (`codex exec --json`) streaming live activity via stdin prompt."""

    name = "codex"

    def build_args(self, node: DAGNode, workspace: Path) -> list[str]:
        if node.adapter == "codex_resume" or node.metadata.get("resume_last"):
            args = [
                "codex",
                "exec",
                "resume",
                "--last",
                "--skip-git-repo-check",
                "--json",
            ]
            if node.model:
                args.extend(["-m", node.model])
            args.append("-")
            return args

        args = [
            "codex",
            "exec",
            "-s",
            "workspace-write",
            "--skip-git-repo-check",
            "--json",
            "-C",
            str(workspace),
        ]
        if node.model:
            args.extend(["-m", node.model])
        # Read prompt safely from stdin so prompts with `-`, quotes, or backticks never break parsing.
        args.append("-")
        return args

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        if shutil.which("codex") is None:
            return AdapterResult(
                content="",
                summary="Codex CLI binary ('codex') not found in PATH.",
                status="failed",
                confidence=0.0,
                error="codex CLI not installed or not in PATH",
                exit_code=127,
            )

        args = self.build_args(node, workspace)
        timeout_s = float(node.metadata.get("timeout_s", 300.0))
        proc_env = dict(os.environ)
        if env:
            proc_env.update(env)
        codex_home = _resolve_codex_home(proc_env)
        if codex_home:
            proc_env["CODEX_HOME"] = codex_home

        _notify(on_activity, "Launching Codex CLI...")
        proc = await asyncio.create_subprocess_exec(
            *args,
            cwd=str(workspace),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
        )

        if proc.stdin is not None:
            proc.stdin.write(prompt.encode("utf-8"))
            await proc.stdin.drain()
            proc.stdin.close()

        messages: list[str] = []
        raw_lines: list[str] = []
        tok_in = 0
        tok_out = 0

        async def _consume_stdout() -> None:
            nonlocal tok_in, tok_out
            assert proc.stdout is not None
            while True:
                line_b = await proc.stdout.readline()
                if not line_b:
                    break
                line = line_b.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                raw_lines.append(line)
                if line.startswith("{"):
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(event, dict):
                        act, final_txt, ti, to = parse_codex_jsonl_event(event)
                        if act:
                            _notify(on_activity, act)
                        if final_txt:
                            messages.append(final_txt)
                        if ti:
                            tok_in = max(tok_in, ti)
                        if to:
                            tok_out = max(tok_out, to)

        async def _wait_all() -> bytes:
            await _consume_stdout()
            stderr_data = await proc.stderr.read() if proc.stderr is not None else b""
            await proc.wait()
            return stderr_data

        try:
            stderr_b = await asyncio.wait_for(_wait_all(), timeout=timeout_s)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return AdapterResult(
                content="",
                summary=f"Codex CLI timed out after {timeout_s}s.",
                status="failed",
                confidence=0.0,
                error=f"Timeout after {timeout_s}s",
                exit_code=124,
            )

        stderr = stderr_b.decode("utf-8", errors="replace").strip()
        final_output = messages[-1] if messages else "\n".join(raw_lines[-10:]).strip()
        rc = proc.returncode or 0
        if tok_in == 0:
            tok_in = (len(prompt) + 3) // 4
        if tok_out == 0:
            tok_out = (len(final_output) + 3) // 4

        if rc == 0:
            return AdapterResult(
                content=final_output,
                summary=truncate_summary(final_output or f"Codex completed {node.node_id}"),
                status="ok",
                tokens_in=tok_in,
                tokens_out=tok_out,
                confidence=0.92,
                exit_code=0,
                raw={"adapter": self.name, "args": args},
            )

        err = (stderr or final_output or f"codex exited with code {rc}")[-1000:]
        return AdapterResult(
            content=final_output,
            summary=truncate_summary(f"Codex failed (exit {rc}): {err}"),
            status="failed",
            tokens_in=tok_in,
            tokens_out=tok_out,
            confidence=0.1,
            error=err,
            exit_code=rc,
            raw={"adapter": self.name},
        )


class ClaudeCLIAdapter:
    """Runs Anthropic Claude Code CLI (`claude -p`) inside the node's workspace."""

    name = "claude"

    def build_args(self, node: DAGNode, prompt: str) -> list[str]:
        args = ["claude", "-p", "--output-format", "json", "--permission-mode", "acceptEdits"]
        if node.model:
            args.extend(["--model", node.model])
        args.extend(["--", prompt])
        return args

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        if shutil.which("claude") is None:
            return AdapterResult(
                content="",
                summary="Claude Code CLI binary ('claude') not found in PATH.",
                status="failed",
                confidence=0.0,
                error="claude CLI not installed or not in PATH",
                exit_code=127,
            )

        _notify(on_activity, "Running Claude Code CLI...")
        args = self.build_args(node, prompt)
        timeout_s = float(node.metadata.get("timeout_s", 300.0))
        proc_env = dict(os.environ)
        if env:
            proc_env.update(env)

        proc = await asyncio.create_subprocess_exec(
            *args,
            cwd=str(workspace),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=proc_env,
        )
        try:
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return AdapterResult(
                content="",
                summary=f"Claude CLI timed out after {timeout_s}s.",
                status="failed",
                confidence=0.0,
                error=f"Timeout after {timeout_s}s",
                exit_code=124,
            )

        stdout = stdout_b.decode("utf-8", errors="replace").strip()
        stderr = stderr_b.decode("utf-8", errors="replace").strip()
        rc = proc.returncode or 0

        text = stdout
        tok_in = (len(prompt) + 3) // 4
        tok_out = (len(stdout) + 3) // 4
        if stdout.startswith("{"):
            try:
                parsed = json.loads(stdout)
                if isinstance(parsed, dict):
                    text = str(parsed.get("result", stdout))
                    usage = parsed.get("usage") or {}
                    tok_in = int(usage.get("input_tokens", tok_in))
                    tok_out = int(usage.get("output_tokens", tok_out))
            except json.JSONDecodeError:
                pass

        if rc == 0:
            return AdapterResult(
                content=text,
                summary=truncate_summary(text or f"Claude completed {node.node_id}"),
                status="ok",
                tokens_in=tok_in,
                tokens_out=tok_out,
                confidence=0.9,
                exit_code=0,
                raw={"adapter": self.name},
            )
        err = (stderr or text or f"claude exited with code {rc}")[-1000:]
        return AdapterResult(
            content=text,
            summary=truncate_summary(f"Claude failed (exit {rc}): {err}"),
            status="failed",
            tokens_in=tok_in,
            tokens_out=tok_out,
            confidence=0.1,
            error=err,
            exit_code=rc,
            raw={"adapter": self.name},
        )


class OpenAICompatAdapter:
    """Stdlib OpenAI-compatible HTTP chat-completions adapter (OpenAI, Gemini, Ollama, vLLM)."""

    name = "openai"

    def __init__(
        self,
        base_url: str | None = None,
        api_key: str | None = None,
        default_model: str | None = None,
        timeout_s: float = 60.0,
    ) -> None:
        self.base_url = base_url
        self.api_key = api_key
        self.default_model = default_model
        self.timeout_s = timeout_s

    def _resolve_model(self, node: DAGNode) -> str:
        if node.model:
            return node.model
        if self.default_model:
            return self.default_model
        tier_env = {
            "fast": "FLUXDAG_MODEL_FAST",
            "balanced": "FLUXDAG_MODEL_BALANCED",
            "reasoning": "FLUXDAG_MODEL_REASONING",
        }.get(node.model_tier, "FLUXDAG_MODEL_BALANCED")
        return os.environ.get(tier_env) or os.environ.get("FLUXDAG_MODEL") or "gpt-4o-mini"

    def _call_sync(self, node: DAGNode, prompt: str, on_activity: ActivityCallback | None) -> AdapterResult:
        base = (self.base_url or os.environ.get("FLUXDAG_BASE_URL") or "https://api.openai.com/v1").rstrip("/")
        api_key = self.api_key if self.api_key is not None else (
            os.environ.get("FLUXDAG_API_KEY") or os.environ.get("OPENAI_API_KEY") or ""
        )
        model = self._resolve_model(node)
        url = f"{base}/chat/completions"
        _notify(on_activity, f"Calling {model}...")

        payload = json.dumps(
            {
                "model": model,
                "messages": [
                    {
                        "role": "system",
                        "content": "You are a focused FluxDAG worker node. Respond concisely with your concrete output.",
                    },
                    {"role": "user", "content": prompt},
                ],
                "temperature": 0.2,
            }
        ).encode("utf-8")

        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:600]
            return AdapterResult(
                content="",
                summary=f"OpenAI-compatible HTTP {exc.code} error for {model}",
                status="failed",
                confidence=0.0,
                error=f"HTTP {exc.code}: {detail}",
                exit_code=2,
                raw={"adapter": self.name, "model": model, "url": url},
            )
        except Exception as exc:
            return AdapterResult(
                content="",
                summary=f"OpenAI-compatible request error: {exc}",
                status="failed",
                confidence=0.0,
                error=str(exc),
                raw={"adapter": self.name, "model": model, "url": url},
            )

        choices = body.get("choices") or []
        content = ""
        if choices:
            message = choices[0].get("message") or {}
            content = str(message.get("content", "")).strip()
        usage = body.get("usage") or {}
        tok_in = int(usage.get("prompt_tokens", (len(prompt) + 3) // 4))
        tok_out = int(usage.get("completion_tokens", (len(content) + 3) // 4))

        return AdapterResult(
            content=content,
            summary=truncate_summary(content or f"Completed {node.node_id} via {model}"),
            status="ok",
            tokens_in=tok_in,
            tokens_out=tok_out,
            confidence=0.9,
            raw={"adapter": self.name, "model": model},
        )

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        return await asyncio.to_thread(self._call_sync, node, prompt, on_activity)


class MockAdapter:
    """Deterministic offline adapter for unit tests and animated demos (tagged simulated=True)."""

    name = "mock"

    def __init__(
        self,
        simulate_failure: bool = False,
        handler: Callable[[DAGNode, str, Path, list[HandoffContract]], AdapterResult] | None = None,
        delay_s: float = 0.002,
    ) -> None:
        self.simulate_failure = simulate_failure
        self.handler = handler
        self.delay_s = delay_s
        self._failed_once: set[str] = set()

    def reset(self) -> None:
        self._failed_once.clear()

    async def execute(
        self,
        node: DAGNode,
        prompt: str,
        workspace: Path,
        predecessor_contracts: list[HandoffContract],
        env: dict[str, str] | None = None,
        on_activity: ActivityCallback | None = None,
    ) -> AdapterResult:
        if self.handler is not None:
            return self.handler(node, prompt, workspace, predecessor_contracts)

        _notify(on_activity, f"Reading upstream CIB contracts ({len(predecessor_contracts)})...")
        await asyncio.sleep(max(0.0, self.delay_s))
        _notify(on_activity, f"Running {node.operator.value} step for {node.node_id}...")

        if (
            self.simulate_failure
            and node.operator == OperatorType.VERIFY
            and node.metadata.get("stage") != "retest"
            and node.node_id not in self._failed_once
        ):
            self._failed_once.add(node.node_id)
            return AdapterResult(
                content="",
                summary=f"[simulated] Verification failed at {node.node_id}: assertion mismatch.",
                status="failed",
                tokens_in=(len(prompt) + 3) // 4,
                tokens_out=24,
                confidence=0.2,
                error=f"Simulated verification failure on {node.node_id}",
                exit_code=1,
                raw={"simulated": True},
            )

        pred_refs = ", ".join(c.source_node for c in predecessor_contracts) or "root"
        content = f"[simulated:{node.operator.value}] {node.node_id} processed ({pred_refs}): {node.goal}"
        summary = truncate_summary(f"[simulated] {node.node_id} completed from {pred_refs}.")
        return AdapterResult(
            content=content,
            summary=summary,
            status="ok",
            tokens_in=(len(prompt) + 3) // 4,
            tokens_out=(len(content) + 3) // 4,
            confidence=0.92,
            exit_code=0,
            consensus_vote=bool(node.metadata.get("consensus_group")),
            raw={"simulated": True},
        )


class AdapterRegistry:
    """Registry mapping adapter names to WorkerAdapter instances."""

    def __init__(self, adapters: dict[str, WorkerAdapter] | None = None) -> None:
        self._adapters: dict[str, WorkerAdapter] = {
            "shell": ShellAdapter(),
            "codex": CodexCLIAdapter(),
            "codex_resume": CodexCLIAdapter(),
            "claude": ClaudeCLIAdapter(),
            "openai": OpenAICompatAdapter(),
            "mock": MockAdapter(),
        }
        if adapters:
            self._adapters.update(adapters)

    def register(self, name: str, adapter: WorkerAdapter) -> None:
        self._adapters[name] = adapter

    def get(self, name: str) -> WorkerAdapter:
        key = name.strip().lower()
        if key not in self._adapters:
            raise KeyError(f"Unknown adapter '{name}'. Available: {sorted(self._adapters)}")
        return self._adapters[key]

    def list_names(self) -> list[str]:
        return sorted(self._adapters)
