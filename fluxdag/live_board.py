"""Stdlib HTTP Live Swarm Board UI and API for FluxDAG."""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from fluxdag.blackboard import ArtifactVersion, VersionedBlackboard
from fluxdag.graph import DAGEdge, DAGNode, DynamicDAG, HandoffContract, NodeStatus, OperatorType
from fluxdag.memloom_bridge import MemLoomBridge
from fluxdag.router import ComplexityRouter
from fluxdag.scheduler import FluxScheduler, RunResult


def _default_state_path() -> Path:
    env = os.environ.get("FLUXDAG_STATE_PATH")
    if env:
        return Path(env)
    return Path.home() / ".fluxdag" / "state.json"


class BoardStateStore:
    """Thread-safe state store backing the Live Swarm Board and Antigravity/Codex MCP server."""

    def __init__(
        self,
        scheduler: FluxScheduler | None = None,
        router: ComplexityRouter | None = None,
        blackboard: VersionedBlackboard | None = None,
        state_path: str | Path | None = None,
        persist: bool = False,
    ) -> None:
        self._lock = threading.RLock()
        self.router = router or ComplexityRouter()
        self.memloom = MemLoomBridge()
        self.scheduler = scheduler or FluxScheduler(router=self.router, memloom_bridge=self.memloom)
        self.blackboard = blackboard or VersionedBlackboard()
        self.persist = persist or (state_path is not None) or bool(os.environ.get("FLUXDAG_STATE_PATH"))
        self.state_path = Path(state_path) if state_path is not None else _default_state_path()
        self._last_loaded_mtime_ns: int = 0

        self.live_dag: DynamicDAG = DynamicDAG()
        self.dag: dict[str, Any] = self.live_dag.to_dict()
        self.routing: dict[str, Any] | None = None
        self.last_run: dict[str, Any] | None = None
        self.execution_mode: str = "idle"
        self.events: list[dict[str, Any]] = []
        self.run_history: list[dict[str, Any]] = []
        self._persisted_snapshot: dict[str, Any] | None = None

        if self.persist and self.state_path.exists():
            self._load_from_disk()

    def _save_to_disk(self) -> None:
        if not self.persist:
            return
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            payload = self._build_snapshot_unlocked()
            tmp = self.state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
            tmp.replace(self.state_path)
            self._last_loaded_mtime_ns = self.state_path.stat().st_mtime_ns
        except OSError:
            pass

    def _load_from_disk(self) -> None:
        if not self.persist or not self.state_path.exists():
            return
        try:
            mtime_ns = self.state_path.stat().st_mtime_ns
            if mtime_ns <= self._last_loaded_mtime_ns:
                return
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            self._persisted_snapshot = data
            self.dag = data.get("dag", self.dag)
            self.routing = data.get("routing")
            self.execution_mode = data.get("execution_mode", self.execution_mode)
            self.events = data.get("events", self.events)
            self.run_history = data.get("history", self.run_history)
            if isinstance(self.dag, dict) and "nodes" in self.dag:
                rebuilt = DynamicDAG()
                raw_nodes = self.dag.get("nodes", [])
                node_iter = raw_nodes.values() if isinstance(raw_nodes, dict) else raw_nodes
                for nd in node_iter:
                    oc_raw = nd.get("output_contract")
                    oc = (
                        HandoffContract(
                            source_node=oc_raw["source_node"],
                            target_node=oc_raw["target_node"],
                            summary=oc_raw["summary"],
                            status=oc_raw.get("status", "ok"),
                            artifact_ids=list(oc_raw.get("artifact_ids", [])),
                            confidence=float(oc_raw.get("confidence", 1.0)),
                        )
                        if isinstance(oc_raw, dict)
                        else None
                    )
                    rebuilt.nodes[nd["node_id"]] = DAGNode(
                        node_id=nd["node_id"],
                        goal=nd.get("goal", ""),
                        operator=OperatorType(nd.get("operator", "execute")),
                        model_tier=nd.get("model_tier", "argon"),
                        tools=list(nd.get("tools", [])),
                        status=NodeStatus(nd.get("status", "pending")),
                        dependencies=list(nd.get("dependencies", [])),
                        output_contract=oc,
                        importance_score=float(nd.get("importance_score", 1.0)),
                        error=nd.get("error"),
                        metadata=dict(nd.get("metadata", {})),
                    )
                for ed in self.dag.get("edges", []):
                    ec_raw = ed.get("contract")
                    ec = (
                        HandoffContract(
                            source_node=ec_raw["source_node"],
                            target_node=ec_raw["target_node"],
                            summary=ec_raw["summary"],
                            status=ec_raw.get("status", "ok"),
                            artifact_ids=list(ec_raw.get("artifact_ids", [])),
                            confidence=float(ec_raw.get("confidence", 1.0)),
                        )
                        if isinstance(ec_raw, dict)
                        else None
                    )
                    rebuilt.edges.append(DAGEdge(source=ed["source"], target=ed["target"], contract=ec))
                self.live_dag = rebuilt
            bb_data = data.get("blackboard")
            if isinstance(bb_data, dict):
                rebuilt_bb = VersionedBlackboard()
                for k, vers in bb_data.get("artifacts", {}).items():
                    ver_list = vers if isinstance(vers, list) else [vers]
                    rebuilt_bb._artifacts[k] = [
                        ArtifactVersion(
                            artifact_id=v.get("artifact_id", k),
                            version=int(v.get("version", idx + 1)),
                            author_node=v.get("author_node", ""),
                            content=v.get("content"),
                            checksum=v.get("checksum", ""),
                            timestamp=v.get("timestamp", ""),
                        )
                        for idx, v in enumerate(ver_list)
                        if isinstance(v, dict)
                    ]
                rebuilt_bb._leases = {str(k): str(v) for k, v in bb_data.get("leases", {}).items()}
                rebuilt_bb._events = list(bb_data.get("events", []))
                self.blackboard = rebuilt_bb
            self._last_loaded_mtime_ns = mtime_ns
        except (OSError, json.JSONDecodeError):
            pass

    def _append_event(self, event_type: str, detail: dict[str, Any]) -> None:
        self.events.append({"type": event_type, "ts": time.time(), **detail})

    def decompose_goal(self, goal: str) -> dict[str, Any]:
        """Decompose a goal into distinct subtasks and Swarm Agent specs for Antigravity/Codex."""
        decision = self.router.route(goal)
        dag = self.router.build_initial_dag(goal, decision)
        with self._lock:
            self.live_dag = dag
            self.dag = dag.to_dict()
            self.routing = decision.to_dict()
            self.last_run = None
            self._persisted_snapshot = None
            self.blackboard = VersionedBlackboard()
            self.execution_mode = "host_swarm"
            self.events = []
            self._append_event("decompose", {"goal": goal, "topology": decision.topology.value, "difficulty": decision.difficulty})
            assignments = [
                {
                    "node_id": n.node_id,
                    "agent_name": n.metadata.get("agent_name", n.node_id),
                    "role": n.metadata.get("role", n.operator.value),
                    "model_tier": n.model_tier,
                    "subtask": n.goal,
                    "dependencies": list(n.dependencies),
                    "lease_key": n.metadata.get("lease_key", f"artifact:{n.node_id}"),
                    "tools": list(n.tools),
                    "ready_now": len(n.dependencies) == 0,
                }
                for n in dag.nodes.values()
            ]
            self._save_to_disk()
            return {"routing": self.routing, "dag": self.dag, "swarm_assignments": assignments}

    def start_node(
        self,
        node_id: str,
        agent_name: str | None = None,
        acquire_lease: bool = True,
    ) -> dict[str, Any]:
        """Mark a DAG node as RUNNING and optionally acquire its Blackboard write lease."""
        with self._lock:
            self._load_from_disk()
            node = self.live_dag.nodes.get(node_id)
            if node is None:
                raise KeyError(f"Unknown node_id: {node_id}")
            node.status = NodeStatus.RUNNING
            if agent_name:
                node.metadata["agent_name"] = agent_name
            lease_key = node.metadata.get("lease_key", f"artifact:{node_id}")
            if acquire_lease:
                self.blackboard.acquire_lease(lease_key, node_id)
            self.execution_mode = "host_swarm"
            self.dag = self.live_dag.to_dict()
            self._append_event("node_started", {"node_id": node_id, "agent": node.metadata.get("agent_name", node_id), "lease_key": lease_key})
            self._save_to_disk()
            return {"node": node.to_dict(), "lease_key": lease_key, "ready_nodes": [n.node_id for n in self.live_dag.ready_nodes()]}

    def complete_node(
        self,
        node_id: str,
        summary: str,
        artifact_content: Any = None,
        confidence: float = 0.95,
    ) -> dict[str, Any]:
        """Complete a node, commit its Blackboard artifact, release lease, and emit CIB edge contracts."""
        with self._lock:
            self._load_from_disk()
            node = self.live_dag.nodes.get(node_id)
            if node is None:
                raise KeyError(f"Unknown node_id: {node_id}")
            lease_key = node.metadata.get("lease_key", f"artifact:{node_id}")
            content = artifact_content if artifact_content is not None else {"summary": summary, "node_id": node_id}
            art = self.blackboard.commit_artifact(lease_key, node_id, content)
            self.blackboard.release_lease(lease_key, node_id)

            node.status = NodeStatus.DONE
            node.output_contract = HandoffContract(
                source_node=node_id,
                target_node="*",
                summary=summary,
                status="ok",
                artifact_ids=[art.artifact_id],
                confidence=confidence,
            )
            for edge in self.live_dag.edges:
                if edge.source == node_id:
                    edge.contract = HandoffContract(
                        source_node=node_id,
                        target_node=edge.target,
                        summary=summary,
                        status="ok",
                        artifact_ids=[art.artifact_id],
                        confidence=confidence,
                    )

            self.dag = self.live_dag.to_dict()
            self._append_event("node_completed", {"node_id": node_id, "artifact_id": art.artifact_id, "version": art.version})
            self._save_to_disk()
            return {
                "node": node.to_dict(),
                "artifact": art.to_dict(),
                "ready_nodes": [n.to_dict() for n in self.live_dag.ready_nodes()],
            }

    def fail_node(self, node_id: str, error: str) -> dict[str, Any]:
        """Mark a node FAILED and trigger TDAG split_node (Diagnose -> Patch -> Retest) recovery."""
        with self._lock:
            self._load_from_disk()
            node = self.live_dag.nodes.get(node_id)
            if node is None:
                raise KeyError(f"Unknown node_id: {node_id}")
            lease_key = node.metadata.get("lease_key", f"artifact:{node_id}")
            self.blackboard.release_lease(lease_key, node_id)
            node.status = NodeStatus.FAILED
            node.error = error
            node.importance_score = 0.25

            diag, patch, retest = self.live_dag.split_node(
                failed_node_id=node_id,
                diagnose_goal=f"Diagnose root cause of failure on {node_id}: {error}",
                patch_goal=f"Apply targeted fix for {node_id}",
                retest_goal=f"Re-verify {node_id} after patch",
            )
            diag.metadata.update({"agent_name": "diagnostician-hydrogen", "role": "Root-Cause Diagnostician", "lease_key": f"artifact:{diag.node_id}", "subtask_title": f"Diagnose: {node_id}"})
            patch.metadata.update({"agent_name": "patcher-hydrogen", "role": "Targeted Patcher", "lease_key": f"artifact:{patch.node_id}", "subtask_title": f"Patch: {node_id}"})
            retest.metadata.update({"agent_name": "verifier-retest-hydrogen", "role": "Retest Verifier", "lease_key": f"artifact:{retest.node_id}", "subtask_title": f"Retest: {node_id}"})

            self.dag = self.live_dag.to_dict()
            self._append_event("tdag_split_node", {"failed_node": node_id, "injected": [diag.node_id, patch.node_id, retest.node_id]})
            self._save_to_disk()
            return {
                "failed_node": node_id,
                "recovery_nodes": [diag.to_dict(), patch.to_dict(), retest.to_dict()],
                "ready_nodes": [n.to_dict() for n in self.live_dag.ready_nodes()],
            }

    def run_goal(self, goal: str, simulate_failure: bool = False) -> RunResult:
        """Execute a goal through the offline FluxScheduler simulator and update board state."""
        result = self.scheduler.run_sync(goal, simulate_failure=simulate_failure)
        with self._lock:
            self.dag = result.dag
            self.routing = result.routing.to_dict()
            self.last_run = result.to_dict()
            self._persisted_snapshot = None
            self.execution_mode = "offline_simulator"
            self.events = list(result.events)
            self.run_history.append(
                {
                    "goal": result.goal,
                    "topology": result.routing.topology.value,
                    "difficulty": result.routing.difficulty,
                    "status": result.status,
                    "tokens_used": result.tokens_used,
                    "group_chat_baseline_tokens": result.group_chat_baseline_tokens,
                    "token_savings_pct": result.token_savings_pct,
                    "splits_triggered": result.splits_triggered,
                    "short_circuits_triggered": result.short_circuits_triggered,
                    "duration_ms": result.duration_ms,
                }
            )
            self._save_to_disk()
        return result

    def record_blackboard_read(self, key: str, reader_node: str = "host_agent") -> None:
        """Record a Blackboard read access by a swarm node/agent and persist to disk."""
        with self._lock:
            self._load_from_disk()
            reader = (reader_node or "host_agent").strip() or "host_agent"
            self.blackboard._log_event("artifact_read", key=key, node_id=reader)
            self._append_event("blackboard_read", {"key": key, "node_id": reader})
            self._save_to_disk()

    def _build_snapshot_unlocked(self) -> dict[str, Any]:
        manual_bb = self.blackboard.to_dict()
        if self.last_run and "blackboard" in self.last_run:
            bb_dict = self.last_run["blackboard"]
            merged_artifacts = dict(bb_dict.get("artifacts", {}))
            merged_artifacts.update(manual_bb.get("artifacts", {}))
            merged_leases = dict(bb_dict.get("leases", {}))
            merged_leases.update(manual_bb.get("leases", {}))
            merged_events = list(bb_dict.get("events", [])) + list(manual_bb.get("events", []))
        else:
            merged_artifacts = dict(manual_bb.get("artifacts", {}))
            merged_leases = dict(manual_bb.get("leases", {}))
            merged_events = list(manual_bb.get("events", []))
        merged_bb = {
            "artifacts": merged_artifacts,
            "leases": merged_leases,
            "events": merged_events,
        }

        metrics = None
        if self.last_run:
            metrics = {
                "goal": self.last_run["goal"],
                "status": self.last_run["status"],
                "tokens_used": self.last_run["tokens_used"],
                "group_chat_baseline_tokens": self.last_run["group_chat_baseline_tokens"],
                "token_savings_pct": self.last_run["token_savings_pct"],
                "duration_ms": self.last_run["duration_ms"],
                "nodes_executed": self.last_run["nodes_executed"],
                "nodes_pruned": self.last_run["nodes_pruned"],
                "splits_triggered": self.last_run["splits_triggered"],
                "short_circuits_triggered": self.last_run["short_circuits_triggered"],
                "final_output": self.last_run["final_output"],
            }
        elif self._persisted_snapshot and self._persisted_snapshot.get("metrics") and self.execution_mode == "offline_simulator":
            metrics = dict(self._persisted_snapshot["metrics"])
        elif self.dag and self.dag.get("nodes"):
            raw_nodes = self.dag["nodes"]
            nodes_list = list(raw_nodes.values()) if isinstance(raw_nodes, dict) else list(raw_nodes)
            nodes_dict = {n.get("node_id", ""): n for n in nodes_list} if isinstance(raw_nodes, list) else raw_nodes
            done_n = sum(1 for n in nodes_list if n.get("status") == "done")
            running_n = sum(1 for n in nodes_list if n.get("status") == "running")
            pruned_n = sum(1 for n in nodes_list if n.get("status") == "pruned")
            splits_n = sum(1 for e in self.events if e.get("type") == "tdag_split_node")
            cib_tokens = sum(
                max(1, len(str((e.get("contract") or {}).get("summary", ""))) // 4)
                for e in (self.dag.get("edges") or [])
                if e.get("contract")
            )
            est_tokens = max(cib_tokens, done_n * 110 + running_n * 45)
            baseline = max(est_tokens + 1, len(nodes_list) * 2600)
            savings_pct = round((1.0 - est_tokens / baseline) * 100.0, 1)
            synth = nodes_dict.get("synthesize") or {}
            synth_art = merged_artifacts.get("artifact:synthesize")
            final_out = ""
            if isinstance(synth_art, list) and synth_art:
                final_out = str(synth_art[-1].get("content", ""))
            elif synth.get("output_contract"):
                final_out = str(synth["output_contract"].get("summary", ""))
            metrics = {
                "goal": (self.events[0].get("goal") if self.events else ""),
                "status": "running" if running_n > 0 else ("done" if done_n == len(nodes_list) else "active"),
                "tokens_used": est_tokens,
                "group_chat_baseline_tokens": baseline,
                "token_savings_pct": savings_pct,
                "duration_ms": 0.0,
                "nodes_executed": done_n,
                "nodes_running": running_n,
                "nodes_total": len(nodes_list),
                "nodes_pruned": pruned_n,
                "splits_triggered": splits_n,
                "short_circuits_triggered": 0,
                "final_output": final_out,
            }

        return {
            "dag": self.dag,
            "routing": self.routing,
            "blackboard": merged_bb,
            "metrics": metrics,
            "execution_mode": self.execution_mode,
            "events": list(self.events),
            "history": list(self.run_history[-10:]),
            "memloom_mode": self.memloom.mode,
        }

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of the live swarm state."""
        with self._lock:
            self._load_from_disk()
            if self._persisted_snapshot is not None and self.execution_mode == "host_swarm" and not self.live_dag.nodes:
                return dict(self._persisted_snapshot)
            return self._build_snapshot_unlocked()

    def get_events(self) -> list[dict[str, Any]]:
        """Return combined scheduler and blackboard events."""
        with self._lock:
            self._load_from_disk()
            return list(self.events) + list(self.blackboard.get_events())


LIVE_BOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>FluxDAG — Live Swarm Board</title>
  <style>
    :root {
      --bg: #060913;
      --panel: rgba(11, 17, 33, 0.78);
      --panel-solid: #0b1121;
      --border: rgba(0, 240, 255, 0.16);
      --border-soft: rgba(148, 163, 184, 0.16);
      --text: #e6f1ff;
      --muted: #8ea4c8;
      --cyan: #00f0ff;
      --emerald: #00e676;
      --violet: #a855f7;
      --amber: #ffb300;
      --crimson: #ff3b5c;
      --pruned: #64748b;
      --accent: var(--cyan);
      --ok: var(--emerald);
      --warn: var(--amber);
      --err: var(--crimson);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background-color: var(--bg);
      background-image:
        radial-gradient(circle at 18% 12%, rgba(0, 240, 255, 0.10), transparent 42%),
        radial-gradient(circle at 82% 18%, rgba(168, 85, 247, 0.10), transparent 40%),
        radial-gradient(circle at 50% 90%, rgba(0, 230, 118, 0.06), transparent 45%),
        linear-gradient(rgba(0, 240, 255, 0.035) 1px, transparent 1px),
        linear-gradient(90deg, rgba(0, 240, 255, 0.035) 1px, transparent 1px);
      background-size: 100% 100%, 100% 100%, 100% 100%, 32px 32px, 32px 32px;
      color: var(--text);
      line-height: 1.45;
      min-height: 100vh;
    }
    header {
      padding: 14px 24px;
      border-bottom: 1px solid var(--border);
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      background: rgba(6, 9, 19, 0.88);
      backdrop-filter: blur(14px);
      position: sticky;
      top: 0;
      z-index: 20;
    }
    header h1 {
      margin: 0;
      font-size: 1.2rem;
      letter-spacing: 0.6px;
      background: linear-gradient(90deg, #e6f1ff 0%, #00f0ff 60%, #a855f7 100%);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
    }
    .subtitle { font-size: 0.74rem; color: var(--muted); font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      padding: 2px 9px;
      border-radius: 999px;
      font-size: 0.72rem;
      font-weight: 600;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      border: 1px solid var(--border-soft);
      background: rgba(15, 23, 42, 0.85);
      color: var(--muted);
    }
    .badge-cyan { border-color: rgba(0, 240, 255, 0.45); color: var(--cyan); background: rgba(0, 240, 255, 0.08); }
    .badge-emerald { border-color: rgba(0, 230, 118, 0.45); color: var(--emerald); background: rgba(0, 230, 118, 0.08); }
    .badge-violet { border-color: rgba(168, 85, 247, 0.45); color: #c084fc; background: rgba(168, 85, 247, 0.10); }
    .badge-amber { border-color: rgba(255, 179, 0, 0.45); color: var(--amber); background: rgba(255, 179, 0, 0.10); }
    .badge-crimson { border-color: rgba(255, 59, 92, 0.45); color: var(--crimson); background: rgba(255, 59, 92, 0.10); }
    .container { max-width: 1380px; margin: 0 auto; padding: 18px 24px 36px; display: grid; gap: 16px; }
    .card {
      background: var(--panel);
      backdrop-filter: blur(12px);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
      box-shadow: 0 8px 32px rgba(0, 0, 0, 0.35), inset 0 1px 0 rgba(255, 255, 255, 0.04);
    }
    .card h2 {
      margin: 0 0 12px 0;
      font-size: 0.95rem;
      letter-spacing: 0.4px;
      text-transform: uppercase;
      color: #c8dcff;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    }
    .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
    .grid-graph { display: grid; grid-template-columns: 1.75fr 1.25fr; gap: 16px; align-items: stretch; }
    .grid-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }
    @media (max-width: 1040px) { .grid-2, .grid-4, .grid-graph { grid-template-columns: 1fr; } }
    @keyframes pulseGlow {
      0%, 100% { filter: drop-shadow(0 0 3px rgba(0, 240, 255, 0.45)); }
      50% { filter: drop-shadow(0 0 12px rgba(0, 240, 255, 0.98)); }
    }
    @keyframes flowDash { to { stroke-dashoffset: -24; } }
    .svg-node { cursor: pointer; transition: opacity 0.15s; }
    .svg-node:hover { opacity: 0.94; }
    .svg-node.running rect.node-box { animation: pulseGlow 1.5s ease-in-out infinite; }
    .svg-edge-group { cursor: pointer; }
    .svg-edge-group:hover path.edge-line { stroke-width: 3.2; filter: drop-shadow(0 0 5px rgba(0, 240, 255, 0.7)); }
    .edge-active { stroke-dasharray: 7 5; animation: flowDash 0.85s linear infinite; }
    .pill-bar { display: flex; gap: 6px; flex-wrap: wrap; margin-bottom: 10px; }
    .pill {
      padding: 4px 11px; border-radius: 999px; font-size: 0.75rem;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      border: 1px solid var(--border-soft); background: rgba(6, 9, 19, 0.7); color: var(--muted); cursor: pointer;
    }
    .pill.active { background: rgba(0, 240, 255, 0.18); color: var(--cyan); border-color: var(--cyan); }
    .inspector {
      background: rgba(6, 9, 19, 0.85);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px;
      font-size: 0.83rem;
      display: flex;
      flex-direction: column;
      gap: 10px;
      max-height: 520px;
      overflow-y: auto;
    }
    .insp-section {
      background: rgba(15, 23, 42, 0.65);
      border: 1px solid var(--border-soft);
      border-radius: 8px;
      padding: 9px 11px;
    }
    .insp-title {
      font-size: 0.72rem;
      text-transform: uppercase;
      letter-spacing: 0.6px;
      color: var(--cyan);
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      margin-bottom: 5px;
    }
    .metric {
      background: var(--panel);
      backdrop-filter: blur(10px);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px 14px;
    }
    .metric .label { font-size: 0.72rem; color: var(--muted); text-transform: uppercase; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .metric .val { font-size: 1.3rem; font-weight: 700; margin-top: 4px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; color: var(--text); }
    form.run-form { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }
    input[type="text"] {
      flex: 1;
      min-width: 260px;
      padding: 10px 12px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: rgba(6, 9, 19, 0.9);
      color: var(--text);
      font-size: 0.92rem;
    }
    button {
      padding: 10px 18px;
      border-radius: 8px;
      border: 1px solid rgba(0, 240, 255, 0.5);
      background: linear-gradient(135deg, rgba(0, 240, 255, 0.22), rgba(168, 85, 247, 0.22));
      color: #ffffff;
      font-weight: 600;
      cursor: pointer;
    }
    button:hover { border-color: var(--cyan); box-shadow: 0 0 12px rgba(0, 240, 255, 0.25); }
    button:disabled { opacity: 0.55; cursor: wait; }
    .btn-sm { padding: 4px 10px; font-size: 0.74rem; border-radius: 6px; }
    label.chk { display: flex; align-items: center; gap: 6px; font-size: 0.84rem; color: var(--muted); }
    .node-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(240px, 1fr)); gap: 10px; }
    .node-card {
      background: rgba(6, 9, 19, 0.78);
      border: 1px solid var(--border-soft);
      border-left: 4px solid var(--muted);
      border-radius: 8px;
      padding: 10px 12px;
      font-size: 0.84rem;
      transition: border-color 0.15s, transform 0.15s;
    }
    .node-card:hover { border-color: rgba(0, 240, 255, 0.45); transform: translateY(-1px); }
    .node-card.done { border-left-color: var(--emerald); }
    .node-card.running { border-left-color: var(--cyan); box-shadow: 0 0 14px rgba(0, 240, 255, 0.12); }
    .node-card.failed { border-left-color: var(--crimson); }
    .node-card.pruned { border-left-color: var(--pruned); opacity: 0.62; }
    .node-card.pending { border-left-color: var(--amber); }
    .node-title { font-weight: 700; display: flex; justify-content: space-between; align-items: center; gap: 6px; }
    .edge-list, .list { display: grid; gap: 8px; font-size: 0.83rem; }
    .item {
      background: rgba(6, 9, 19, 0.75);
      border: 1px solid var(--border-soft);
      border-radius: 8px;
      padding: 8px 10px;
    }
    .item.clickable { cursor: pointer; }
    .item.clickable:hover { border-color: rgba(0, 240, 255, 0.45); }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.78rem; }
    .muted { color: var(--muted); }
    .scroll-box { max-height: 260px; overflow-y: auto; display: grid; gap: 7px; }
    pre {
      margin: 5px 0 0 0;
      white-space: pre-wrap;
      word-break: break-word;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.76rem;
      color: #d6e6ff;
      background: rgba(3, 6, 14, 0.65);
      border: 1px solid rgba(148, 163, 184, 0.12);
      border-radius: 6px;
      padding: 7px 9px;
    }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>FluxDAG Live Swarm Board</h1>
      <div class="subtitle">MISSION CONTROL // DYNAMIC DAG &bull; VERSIONED BLACKBOARD &bull; CIB TELEMETRY</div>
    </div>
    <div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
      <span id="mode-badge" class="badge badge-cyan">mode: idle</span>
      <span id="memloom-badge" class="badge badge-violet">memloom: -</span>
      <span id="poll-badge" class="badge badge-emerald">polling 1.5s</span>
    </div>
  </header>

  <div class="container">
    <div class="card">
      <h2>Mission Dispatch</h2>
      <form id="run-form" class="run-form">
        <input id="goal-input" type="text" placeholder="Enter a goal (e.g., Design, implement, and verify a thread-safe LRU cache)" required />
        <label class="chk">
          <input id="sim-fail" type="checkbox" />
          Inject verify failure (TDAG split_node)
        </label>
        <button id="run-btn" type="submit">Run Goal</button>
      </form>
      <div id="run-status" class="muted mono" style="margin-top:8px;"></div>
    </div>

    <div class="grid-4" id="metrics-row">
      <div class="metric"><div class="label">Topology / Difficulty</div><div class="val" id="m-topo">-</div></div>
      <div class="metric"><div class="label">Tokens Used</div><div class="val" id="m-tokens">-</div></div>
      <div class="metric"><div class="label">Token Savings vs Chat</div><div class="val" style="color:var(--emerald);" id="m-savings">-</div></div>
      <div class="metric"><div class="label">TDAG Splits / Pruned</div><div class="val" id="m-mut">-</div></div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px;">
        <h2 style="margin:0;">Interactive Live DAG &amp; Deep-Dive Swarm Agent Inspector</h2>
        <span class="muted mono" style="font-size:0.75rem;">Click any node or edge to inspect achievements, leases, and Blackboard data access</span>
      </div>
      <div class="grid-graph">
        <div style="overflow-x:auto; background:rgba(6, 9, 19, 0.85); border:1px solid var(--border); border-radius:10px; padding:12px;">
          <svg id="dag-svg" width="100%" height="260" style="min-width:600px; display:block;"></svg>
        </div>
        <div id="node-inspector" class="inspector">
          <div class="muted">Select a node or edge in the DAG to inspect live agent details, Blackboard leases, and contracts.</div>
        </div>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px;">
        <h2 style="margin:0;">Swarm Agents &amp; Live Task Distribution</h2>
        <div class="pill-bar" id="agent-filters" style="margin:0;">
          <button type="button" class="pill active" data-filter="all">All</button>
          <button type="button" class="pill" data-filter="running">Running</button>
          <button type="button" class="pill" data-filter="done">Done</button>
          <button type="button" class="pill" data-filter="pending">Pending</button>
          <button type="button" class="pill" data-filter="failed">Failed</button>
        </div>
      </div>
      <div id="agents-container" class="node-grid">
        <div class="muted">No swarm agents assigned yet. Submit a goal or invoke fluxdag_decompose from Antigravity.</div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <h2>Edges &amp; CIB HandoffContracts (&le;300 tok)</h2>
        <div id="edges-container" class="edge-list scroll-box"><div class="muted">No edges yet.</div></div>
      </div>
      <div class="card">
        <h2>Live VersionedBlackboard &amp; Access Stream</h2>
        <div id="leases-container" class="list" style="margin-bottom:10px;"></div>
        <div id="artifacts-container" class="list scroll-box" style="margin-bottom:10px;"><div class="muted">No artifacts committed yet.</div></div>
        <div class="insp-title" style="margin-top:6px;">Blackboard Access Stream (READ / LOCK / COMMIT / UNLOCK)</div>
        <div id="access-stream-container" class="list scroll-box"><div class="muted">No Blackboard access events yet.</div></div>
      </div>
    </div>

    <div class="card">
      <h2>Live Swarm Event Timeline &amp; Final Output</h2>
      <div id="events-container" class="list scroll-box" style="margin-bottom:12px;"><div class="muted">No events yet.</div></div>
      <pre id="final-output" class="mono muted">No output yet.</pre>
    </div>
  </div>

  <script>
    const esc = (s) => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    let selectedNodeId = null;
    let selectedEdgeKey = null;
    let agentFilter = 'all';
    let lastData = null;

    const statusBadgeClass = (s) => ({
      done: 'badge-emerald',
      running: 'badge-cyan',
      failed: 'badge-crimson',
      pending: 'badge-amber',
      pruned: ''
    }[s] || '');

    const tierBadgeClass = (t) => (t === 'hydrogen' ? 'badge-violet' : 'badge-cyan');

    function renderInspector(data) {
      const box = document.getElementById('node-inspector');
      const rawNodes = (data && data.dag && data.dag.nodes) ? data.dag.nodes : {};
      const allNodes = Array.isArray(rawNodes) ? rawNodes : Object.values(rawNodes);
      const nodes = {};
      allNodes.forEach(n => { if (n && n.node_id) nodes[n.node_id] = n; });
      const edges = (data && data.dag && data.dag.edges) ? data.dag.edges : [];
      const bb = (data && data.blackboard) ? data.blackboard : { artifacts: {}, leases: {}, events: [] };
      const bbEvents = Array.isArray(bb.events) ? bb.events : [];

      if (!allNodes.length) {
        box.innerHTML = '<div class="muted">Select a node or edge in the DAG to inspect live agent details, Blackboard leases, and contracts.</div>';
        return;
      }

      if (selectedEdgeKey) {
        const edge = edges.find(e => (e.source + '->' + e.target) === selectedEdgeKey);
        if (edge) {
          const c = edge.contract;
          const tokEst = c ? Math.max(1, Math.round(String(c.summary || '').length / 4)) : 0;
          box.innerHTML = `
            <div style="display:flex; justify-content:space-between; align-items:center; gap:8px;">
              <b class="mono" style="color:var(--cyan); font-size:0.95rem;">EDGE // ${esc(edge.source)} &rarr; ${esc(edge.target)}</b>
              <span class="badge ${c ? 'badge-emerald' : 'badge-amber'}">${c ? 'CIB CONTRACT' : 'PENDING'}</span>
            </div>
            <div style="display:flex; gap:6px; flex-wrap:wrap;">
              <button type="button" class="btn-sm" onclick="selectNode('${esc(edge.source)}')">Inspect ${esc(edge.source)}</button>
              <button type="button" class="btn-sm" onclick="selectNode('${esc(edge.target)}')">Inspect ${esc(edge.target)}</button>
            </div>
            ${c ? `
              <div class="insp-section">
                <div class="insp-title">CIB HandoffContract Telemetry</div>
                <div class="mono">status: <b>${esc(c.status)}</b> | confidence: <b>${Number(c.confidence ?? 1).toFixed(2)}</b> | ~${tokEst} tok</div>
                <div class="mono muted" style="margin-top:4px;">artifacts: ${(c.artifact_ids || []).map(id => `<code>${esc(id)}</code>`).join(', ') || 'none'}</div>
              </div>
              <div class="insp-section">
                <div class="insp-title">Contract Summary</div>
                <pre>${esc(c.summary)}</pre>
              </div>
            ` : '<div class="insp-section muted">No HandoffContract emitted on this edge yet.</div>'}
          `;
          return;
        }
        selectedEdgeKey = null;
      }

      if (!selectedNodeId || !nodes[selectedNodeId]) {
        const running = allNodes.find(n => n.status === 'running') || allNodes.find(n => n.status === 'failed') || allNodes[0];
        selectedNodeId = running.node_id;
      }
      const n = nodes[selectedNodeId];
      const meta = n.metadata || {};
      const agent = meta.agent_name || n.node_id;
      const role = meta.role || n.operator;
      const leaseKey = meta.lease_key || ('artifact:' + n.node_id);
      const heldBy = (bb.leases || {})[leaseKey];
      const incoming = edges.filter(e => e.target === n.node_id);
      const outgoing = edges.filter(e => e.source === n.node_id);

      const rawArt = (bb.artifacts || {})[leaseKey];
      const versions = Array.isArray(rawArt) ? rawArt : (rawArt ? [rawArt] : []);
      const latestArt = Array.isArray(rawArt) ? rawArt[rawArt.length - 1] : rawArt;

      const readEvents = bbEvents.filter(ev =>
        ev && ev.type === 'artifact_read' && (ev.node_id === n.node_id || ev.node_id === agent)
      );
      const readKeys = [...new Set(readEvents.map(ev => ev.key).filter(Boolean))];
      const depKeys = (n.dependencies || []).map(d => 'artifact:' + d);
      const upstreamKeys = [...new Set([...depKeys, ...readKeys])];

      box.innerHTML = `
        <div style="display:flex; justify-content:space-between; align-items:center; gap:6px; flex-wrap:wrap;">
          <b class="mono" style="font-size:1rem; color:#fff;">${esc(n.node_id)}</b>
          <div style="display:flex; gap:5px; flex-wrap:wrap;">
            <span class="badge ${tierBadgeClass(n.model_tier)}">${esc(n.model_tier)}</span>
            <span class="badge ${statusBadgeClass(n.status)}">${esc(n.status)}</span>
          </div>
        </div>
        <div class="mono muted">
          Agent: <b style="color:var(--cyan);">${esc(agent)}</b> &bull; Role: <b>${esc(role)}</b> &bull; Imp: <b>${Number(n.importance_score ?? 1).toFixed(2)}</b>
        </div>

        <div class="insp-section">
          <div class="insp-title">What It Achieved / Is Achieving</div>
          <div style="margin-bottom:6px;">${esc(n.goal)}</div>
          ${n.error ? `<div class="mono" style="color:var(--crimson); margin-bottom:6px;">ERROR: ${esc(n.error)}</div>` : ''}
          ${n.output_contract ? `<div class="mono" style="color:var(--emerald); margin-bottom:4px;">SUMMARY: ${esc(n.output_contract.summary)}</div>` : ''}
          ${latestArt ? `<div class="mono muted">Latest Artifact (v${esc(latestArt.version)}):<pre>${esc(typeof latestArt.content === 'string' ? latestArt.content : JSON.stringify(latestArt.content, null, 2))}</pre></div>` : ''}
        </div>

        <div class="insp-section">
          <div class="insp-title">Data Accessed on VersionedBlackboard</div>
          <div class="mono" style="margin-bottom:6px;">
            Write Lease: <code>${esc(leaseKey)}</code>
            ${heldBy
              ? `<span class="badge badge-amber" style="margin-left:4px;">LOCK (${esc(heldBy)})</span>`
              : `<span class="badge badge-emerald" style="margin-left:4px;">UNLOCKED</span>`}
          </div>
          ${incoming.length ? `
            <div class="mono muted" style="margin-bottom:6px;">
              <b>Incoming HandoffContracts:</b><br/>
              ${incoming.map(e => e.contract
                ? `&bull; <b>${esc(e.source)}</b>: ${esc(e.contract.summary)}`
                : `&bull; <b>${esc(e.source)}</b>: <span class="muted">pending</span>`).join('<br/>')}
            </div>` : ''}
          ${upstreamKeys.length ? `
            <div class="mono muted" style="margin-bottom:6px;">
              <b>Upstream / Read Keys:</b> ${upstreamKeys.map(k => `<span class="badge badge-cyan">${esc(k)}</span>`).join(' ')}
            </div>` : ''}
          ${outgoing.length ? `
            <div class="mono muted" style="margin-bottom:6px;">
              <b>Outgoing Edges:</b> ${outgoing.map(e => `<span>&rarr; ${esc(e.target)}</span>`).join(', ')}
            </div>` : ''}
          <div class="mono muted">
            <b>Artifact Versions (${versions.length}):</b>
            ${versions.length ? versions.slice().reverse().map(v => `
              <div style="margin-top:5px; padding-top:5px; border-top:1px dashed rgba(148,163,184,0.2);">
                <span class="badge badge-violet">v${esc(v.version)}</span>
                <span>by <b>${esc(v.author_node)}</b> (${esc(String(v.checksum || '').slice(0, 8))})</span>
                <pre>${esc(typeof v.content === 'string' ? v.content : JSON.stringify(v.content, null, 2))}</pre>
              </div>
            `).join('') : '<span>none committed yet</span>'}
          </div>
        </div>
      `;
    }

    window.selectNode = (nodeId) => {
      selectedEdgeKey = null;
      selectedNodeId = nodeId;
      if (lastData) {
        renderInspector(lastData);
        renderSvg(lastData);
      }
    };

    window.selectEdge = (source, target) => {
      selectedEdgeKey = source + '->' + target;
      if (lastData) {
        renderInspector(lastData);
        renderSvg(lastData);
      }
    };

    function renderSvg(data) {
      const rawNodes = (data.dag && data.dag.nodes) ? data.dag.nodes : [];
      const nodes = Array.isArray(rawNodes) ? rawNodes : Object.values(rawNodes);
      const edges = (data.dag && data.dag.edges) ? data.dag.edges : [];
      const leasesMap = (data.blackboard && data.blackboard.leases) ? data.blackboard.leases : {};
      const svg = document.getElementById('dag-svg');
      if (nodes.length === 0) {
        svg.setAttribute('height', '120');
        svg.innerHTML = '<text x="20" y="65" fill="#8ea4c8" font-size="13" font-family="monospace">No DAG active yet. Submit a goal or invoke fluxdag_decompose.</text>';
        return;
      }
      const nodeMap = {};
      nodes.forEach(n => { nodeMap[n.node_id] = n; });
      const depth = {};
      const calcDepth = (id, seen = new Set()) => {
        if (depth[id] !== undefined) return depth[id];
        if (seen.has(id)) return 0;
        seen.add(id);
        const n = nodeMap[id];
        const deps = (n && n.dependencies) ? n.dependencies.filter(d => nodeMap[d]) : [];
        const d = deps.length ? Math.max(...deps.map(dep => calcDepth(dep, seen))) + 1 : 0;
        depth[id] = d;
        return d;
      };
      nodes.forEach(n => calcDepth(n.node_id));
      const layers = {};
      let maxLayer = 0;
      nodes.forEach(n => {
        const l = depth[n.node_id] || 0;
        if (l > maxLayer) maxLayer = l;
        (layers[l] = layers[l] || []).push(n);
      });
      const maxRows = Math.max(...Object.values(layers).map(arr => arr.length), 1);
      const colW = 240, rowH = 100, boxW = 200, boxH = 76, padX = 20, padY = 20;
      const svgW = Math.max(620, (maxLayer + 1) * colW + padX * 2);
      const svgH = Math.max(240, maxRows * rowH + padY * 2);
      svg.setAttribute('viewBox', `0 0 ${svgW} ${svgH}`);
      svg.setAttribute('height', String(svgH));

      const pos = {};
      Object.entries(layers).forEach(([lStr, arr]) => {
        const l = Number(lStr);
        const totalH = arr.length * rowH;
        const startY = (svgH - totalH) / 2 + 10;
        arr.forEach((n, idx) => {
          pos[n.node_id] = { x: padX + l * colW, y: startY + idx * rowH };
        });
      });

      const statusColor = {
        done: '#00e676',
        running: '#00f0ff',
        failed: '#ff3b5c',
        pruned: '#64748b',
        pending: '#ffb300'
      };
      let svgParts = [
        `<defs>
          <marker id="arrow-ok" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto"><path d="M0,0 L0,6 L8,3 z" fill="#00e676"/></marker>
          <marker id="arrow-pending" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto"><path d="M0,0 L0,6 L8,3 z" fill="#00f0ff"/></marker>
          <marker id="arrow-pruned" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto"><path d="M0,0 L0,6 L8,3 z" fill="#64748b"/></marker>
          <marker id="arrow-sel" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto"><path d="M0,0 L0,6 L8,3 z" fill="#a855f7"/></marker>
        </defs>`
      ];

      edges.forEach(e => {
        const p1 = pos[e.source], p2 = pos[e.target];
        if (!p1 || !p2) return;
        const x1 = p1.x + boxW, y1 = p1.y + boxH / 2;
        const x2 = p2.x - 4, y2 = p2.y + boxH / 2;
        const cx1 = x1 + (x2 - x1) * 0.45, cx2 = x2 - (x2 - x1) * 0.45;
        const srcNode = nodeMap[e.source], dstNode = nodeMap[e.target];
        const isPruned = (srcNode && srcNode.status === 'pruned') || (dstNode && dstNode.status === 'pruned');
        const isRunning = (dstNode && dstNode.status === 'running') || (srcNode && srcNode.status === 'running');
        const isOk = Boolean(e.contract);
        const edgeKey = e.source + '->' + e.target;
        const isEdgeSel = selectedEdgeKey === edgeKey;
        const stroke = isEdgeSel ? '#a855f7' : (isPruned ? '#64748b' : (isOk ? '#00e676' : '#00f0ff'));
        const marker = isEdgeSel ? 'url(#arrow-sel)' : (isPruned ? 'url(#arrow-pruned)' : (isOk ? 'url(#arrow-ok)' : 'url(#arrow-pending)'));
        const cls = (isRunning || isEdgeSel) && !isPruned ? 'edge-line edge-active' : 'edge-line';
        const dash = isPruned ? 'stroke-dasharray="5,4"' : '';
        const dPath = `M ${x1} ${y1} C ${cx1} ${y1}, ${cx2} ${y2}, ${x2} ${y2}`;
        svgParts.push(`
          <g class="svg-edge-group" onclick="selectEdge('${esc(e.source)}','${esc(e.target)}')">
            <path d="${dPath}" fill="none" stroke="transparent" stroke-width="14"/>
            <path class="${cls}" d="${dPath}" fill="none" stroke="${stroke}" stroke-width="${isEdgeSel ? 3 : 2}" ${dash} marker-end="${marker}"/>
          </g>
        `);
      });

      nodes.forEach(n => {
        const p = pos[n.node_id];
        const col = statusColor[n.status] || '#8ea4c8';
        const meta = n.metadata || {};
        const agent = meta.agent_name || n.node_id;
        const leaseKey = meta.lease_key || ('artifact:' + n.node_id);
        const locked = Boolean(leasesMap[leaseKey]);
        const title = (meta.subtask_title || n.goal || '').slice(0, 25);
        const isSel = !selectedEdgeKey && selectedNodeId === n.node_id;
        const dash = n.status === 'pruned' ? 'stroke-dasharray="4,3"' : '';
        const tierCol = n.model_tier === 'hydrogen' ? '#c084fc' : '#00f0ff';
        svgParts.push(`
          <g class="svg-node ${esc(n.status)}" onclick="selectNode('${esc(n.node_id)}')">
            ${isSel ? `<rect x="${p.x - 4}" y="${p.y - 4}" width="${boxW + 8}" height="${boxH + 8}" rx="12" fill="none" stroke="#00f0ff" stroke-width="1.5" stroke-opacity="0.85"/>` : ''}
            <rect class="node-box" x="${p.x}" y="${p.y}" width="${boxW}" height="${boxH}" rx="9" fill="#0b1121" stroke="${col}" stroke-width="2" ${dash}/>
            <text x="${p.x + 10}" y="${p.y + 19}" fill="#e6f1ff" font-size="12" font-weight="700" font-family="monospace">${esc(n.node_id)}${locked ? ' 🔒' : ''}</text>
            <text x="${p.x + boxW - 10}" y="${p.y + 19}" fill="${col}" font-size="10.5" font-weight="700" font-family="monospace" text-anchor="end">${esc(n.status).toUpperCase()}</text>
            <text x="${p.x + 10}" y="${p.y + 39}" fill="${tierCol}" font-size="11" font-family="monospace">${esc(agent)} [${esc(n.model_tier)}]</text>
            <text x="${p.x + 10}" y="${p.y + 59}" fill="#8ea4c8" font-size="11">${esc(title)}</text>
          </g>
        `);
      });
      svg.innerHTML = svgParts.join('');
    }

    async function refreshState() {
      try {
        const res = await fetch('/api/state');
        if (!res.ok) return;
        const data = await res.json();
        document.getElementById('memloom-badge').textContent = 'memloom: ' + (data.memloom_mode || 'fallback');
        const modeMap = {
          host_swarm: 'mode: HOST SWARM (Antigravity/Codex)',
          offline_simulator: 'mode: OFFLINE SIMULATOR',
          idle: 'mode: IDLE'
        };
        document.getElementById('mode-badge').textContent = modeMap[data.execution_mode] || ('mode: ' + (data.execution_mode || 'idle'));

        const m = data.metrics;
        const r = data.routing;
        document.getElementById('m-topo').textContent = r ? `${r.topology} (${Number(r.difficulty).toFixed(2)})` : '-';
        document.getElementById('m-tokens').textContent = m ? `${m.tokens_used} / ${m.group_chat_baseline_tokens}` : '-';
        document.getElementById('m-savings').textContent = m ? `${Number(m.token_savings_pct).toFixed(1)}%` : '-';
        document.getElementById('m-mut').textContent = m ? `${m.splits_triggered} splits / ${m.nodes_pruned} pruned` : '-';

        const rawNodes = (data.dag && data.dag.nodes) ? data.dag.nodes : [];
        const nodes = Array.isArray(rawNodes) ? rawNodes : Object.values(rawNodes);
        const edges = (data.dag && data.dag.edges) ? data.dag.edges : [];
        const bb = data.blackboard || { artifacts: {}, leases: {}, events: [] };
        const leasesMap = bb.leases || {};

        lastData = data;
        renderSvg(data);
        renderInspector(data);

        const ac = document.getElementById('agents-container');
        const filteredNodes = agentFilter === 'all' ? nodes : nodes.filter(n => n.status === agentFilter);
        if (filteredNodes.length === 0) {
          ac.innerHTML = `<div class="muted">No ${agentFilter === 'all' ? 'swarm agents assigned' : agentFilter + ' agents'} yet.</div>`;
        } else {
          ac.innerHTML = filteredNodes.map(n => {
            const meta = n.metadata || {};
            const agent = meta.agent_name || n.node_id;
            const role = meta.role || n.operator;
            const leaseKey = meta.lease_key || ('artifact:' + n.node_id);
            const heldBy = leasesMap[leaseKey];
            return `
              <div class="node-card ${esc(n.status)}" style="cursor:pointer;" onclick="selectNode('${esc(n.node_id)}')">
                <div class="node-title">
                  <span class="mono">${esc(agent)}</span>
                  <span class="badge ${tierBadgeClass(n.model_tier)}">${esc(n.model_tier)}</span>
                </div>
                <div class="muted mono" style="margin:4px 0;">role: <b>${esc(role)}</b> | node: <b>${esc(n.node_id)}</b> | <span class="badge ${statusBadgeClass(n.status)}">${esc(n.status)}</span></div>
                <div>${esc(meta.subtask_title || n.goal)}</div>
                <div class="muted mono" style="margin-top:5px;">lease: <code>${esc(leaseKey)}</code> ${heldBy ? '<span class="badge badge-amber">LOCK</span>' : '<span class="badge badge-emerald">UNLOCKED</span>'}</div>
              </div>
            `;
          }).join('');
        }

        const ec = document.getElementById('edges-container');
        if (edges.length === 0) {
          ec.innerHTML = '<div class="muted">No edges yet.</div>';
        } else {
          ec.innerHTML = edges.map(e => {
            const c = e.contract;
            return `
              <div class="item clickable" onclick="selectEdge('${esc(e.source)}','${esc(e.target)}')">
                <div class="mono"><b>${esc(e.source)}</b> &rarr; <b>${esc(e.target)}</b> ${c ? `<span class="badge badge-emerald">conf ${Number(c.confidence).toFixed(2)}</span>` : '<span class="badge badge-amber">pending</span>'}</div>
                ${c ? `<div class="muted" style="margin-top:4px;">${esc(c.summary)}</div>` : '<div class="muted">pending contract</div>'}
              </div>
            `;
          }).join('');
        }

        const leases = Object.entries(leasesMap);
        document.getElementById('leases-container').innerHTML = leases.length
          ? leases.map(([k, v]) => `<div class="item mono"><span class="badge badge-amber">LOCK</span> <b>${esc(k)}</b> held by <b>${esc(v)}</b></div>`).join('')
          : '<div class="muted mono" style="font-size:0.8rem;">Active leases: none</div>';

        const rawArts = Object.values(bb.artifacts || {});
        const arts = rawArts
          .map(v => {
            const latest = Array.isArray(v) ? v[v.length - 1] : v;
            const count = Array.isArray(v) ? v.length : (v ? 1 : 0);
            return latest ? { latest, count } : null;
          })
          .filter(Boolean);
        document.getElementById('artifacts-container').innerHTML = arts.length
          ? arts.map(({ latest: a, count }) => `
              <div class="item">
                <div class="mono" style="display:flex; justify-content:space-between; gap:6px; flex-wrap:wrap;">
                  <span><b>${esc(a.artifact_id)}</b> v${esc(a.version)} by <b>${esc(a.author_node)}</b> <span class="muted">(${esc(String(a.checksum || '').slice(0, 8))})</span></span>
                  <span class="badge badge-violet">${count} version${count === 1 ? '' : 's'}</span>
                </div>
                <pre>${esc(typeof a.content === 'string' ? a.content : JSON.stringify(a.content, null, 2))}</pre>
              </div>
            `).join('')
          : '<div class="muted mono" style="font-size:0.8rem;">No artifacts committed yet.</div>';

        const opMeta = {
          artifact_read: { label: 'READ', cls: 'badge-cyan' },
          lease_acquired: { label: 'LOCK', cls: 'badge-amber' },
          artifact_committed: { label: 'COMMIT', cls: 'badge-violet' },
          lease_released: { label: 'UNLOCK', cls: 'badge-emerald' }
        };
        const bbEvs = (bb.events || []).slice().reverse().slice(0, 20);
        document.getElementById('access-stream-container').innerHTML = bbEvs.length
          ? bbEvs.map(ev => {
              const meta = opMeta[ev.type] || { label: String(ev.type || 'OP').toUpperCase(), cls: '' };
              const ver = ev.version ? ` v${esc(ev.version)}` : '';
              return `<div class="item mono"><span class="badge ${meta.cls}">${meta.label}</span> <b>${esc(ev.node_id || 'host_agent')}</b> &rarr; <code>${esc(ev.key || '*')}</code>${ver}</div>`;
            }).join('')
          : '<div class="muted mono" style="font-size:0.8rem;">No Blackboard access events yet.</div>';

        const evs = (data.events || []).slice().reverse().slice(0, 12);
        document.getElementById('events-container').innerHTML = evs.length
          ? evs.map(ev => `<div class="item mono"><span class="badge badge-cyan">${esc(ev.type)}</span> ${esc(JSON.stringify(ev))}</div>`).join('')
          : '<div class="muted">No events yet.</div>';

        document.getElementById('final-output').textContent = (m && m.final_output) ? m.final_output : 'No output yet.';
      } catch (err) {
        console.error(err);
      }
    }

    document.querySelectorAll('#agent-filters .pill').forEach(btn => {
      btn.addEventListener('click', () => {
        agentFilter = btn.dataset.filter;
        document.querySelectorAll('#agent-filters .pill').forEach(b => b.classList.toggle('active', b === btn));
        if (lastData) refreshState();
      });
    });

    document.getElementById('run-form').addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const goal = document.getElementById('goal-input').value.trim();
      const simulate_failure = document.getElementById('sim-fail').checked;
      if (!goal) return;
      const btn = document.getElementById('run-btn');
      const status = document.getElementById('run-status');
      btn.disabled = true;
      status.textContent = 'Running DAG...';
      try {
        const res = await fetch('/api/run', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ goal, simulate_failure })
        });
        const data = await res.json();
        if (!res.ok) {
          status.textContent = 'Error: ' + (data.error || res.statusText);
        } else {
          status.textContent = `Completed (${data.status}) in ${Number(data.duration_ms).toFixed(1)} ms`;
          await refreshState();
        }
      } catch (err) {
        status.textContent = 'Request failed: ' + err.message;
      } finally {
        btn.disabled = false;
      }
    });

    refreshState();
    setInterval(refreshState, 1500);
  </script>
</body>
</html>
"""


def _json_response(status: int, payload: Any) -> tuple[int, str, bytes]:
    return status, "application/json; charset=utf-8", json.dumps(payload, default=str).encode("utf-8")


def handle_http_request(
    state_store: BoardStateStore,
    method: str,
    path: str,
    body: bytes | str | None = None,
) -> tuple[int, str, bytes]:
    """Pure request handler for the Live Swarm Board HTTP API and UI."""
    parsed = urlparse(path)
    route = parsed.path or "/"
    upper_method = method.upper()

    if upper_method == "GET" and route == "/":
        return 200, "text/html; charset=utf-8", LIVE_BOARD_HTML.encode("utf-8")

    if upper_method == "GET" and route == "/api/state":
        return _json_response(200, state_store.snapshot())

    if upper_method == "GET" and route == "/api/events":
        return _json_response(200, {"events": state_store.get_events()})

    if upper_method == "POST" and route == "/api/run":
        if body is None:
            return _json_response(400, {"error": "Missing request body"})
        raw = body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else str(body)
        try:
            payload = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError as exc:
            return _json_response(400, {"error": f"Invalid JSON: {exc}"})

        goal = str(payload.get("goal", "")).strip()
        if not goal:
            return _json_response(400, {"error": "Field 'goal' is required"})
        simulate_failure = bool(payload.get("simulate_failure", False))
        result = state_store.run_goal(goal, simulate_failure=simulate_failure)
        return _json_response(200, result.to_dict())

    if route in {"/", "/api/state", "/api/events", "/api/run"}:
        return _json_response(405, {"error": f"Method {upper_method} not allowed for {route}"})

    return _json_response(404, {"error": f"Not found: {route}"})


def make_handler_class(state_store: BoardStateStore) -> type[BaseHTTPRequestHandler]:
    """Create a BaseHTTPRequestHandler bound to a BoardStateStore."""

    class LiveBoardHandler(BaseHTTPRequestHandler):
        def _dispatch(self, body: bytes | None = None) -> None:
            status, content_type, data = handle_http_request(
                state_store, self.command, self.path, body
            )
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch()

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or 0)
            body = self.rfile.read(length) if length > 0 else b""
            self._dispatch(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return LiveBoardHandler


def serve_live_board(
    host: str = "127.0.0.1",
    port: int = 8765,
    state_store: BoardStateStore | None = None,
) -> None:
    """Start the blocking stdlib HTTP server for the Live Swarm Board."""
    store = state_store or BoardStateStore(persist=True)
    server = ThreadingHTTPServer((host, port), make_handler_class(store))
    print(f"FluxDAG Live Swarm Board listening on http://{host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
