"""Unified SwarmEngine powering both host-driven MCP swarms and autonomous runs."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
import threading
import time
from typing import Any, Callable
import uuid

from fluxdag.adapters import (
    AdapterRegistry,
    AdapterResult,
    MockAdapter,
    build_worker_prompt,
)
from fluxdag.blackboard import DEFAULT_LEASE_TTL_SECONDS, LeaseError
from fluxdag.graph import DynamicDAG
from fluxdag.memloom_bridge import MemLoomBridge
from fluxdag.models import (
    BoardMessage,
    DAGNode,
    HandoffContract,
    NodeStatus,
    OperatorType,
    SwarmRun,
    WorkerRecord,
    WorkerState,
    WorkspaceMode,
    utc_now_iso,
)
from fluxdag.router import ComplexityRouter, RoutingDecision
from fluxdag.store import SwarmStore
from fluxdag.worktree import WorktreeError, WorktreeInfo, WorktreeManager


@dataclass
class RunResult:
    """Result returned by SwarmEngine.run_autonomous()."""

    run_id: str
    goal: str
    routing: RoutingDecision | None
    final_output: str
    status: str
    tokens_in: int
    tokens_out: int
    duration_ms: float
    nodes_executed: int
    nodes_pruned: int
    splits_triggered: int
    short_circuits_triggered: int
    worktrees_landed: int
    cib_handoff_bytes: int
    broadcast_handoff_bytes: int
    dag: dict[str, Any]
    events: list[dict[str, Any]] = field(default_factory=list)

    @property
    def tokens_used(self) -> int:
        return self.tokens_in + self.tokens_out

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "goal": self.goal,
            "routing": self.routing.to_dict() if self.routing else None,
            "final_output": self.final_output,
            "status": self.status,
            "tokens_in": self.tokens_in,
            "tokens_out": self.tokens_out,
            "tokens_used": self.tokens_used,
            "duration_ms": round(self.duration_ms, 2),
            "nodes_executed": self.nodes_executed,
            "nodes_pruned": self.nodes_pruned,
            "splits_triggered": self.splits_triggered,
            "short_circuits_triggered": self.short_circuits_triggered,
            "worktrees_landed": self.worktrees_landed,
            "cib_handoff_bytes": self.cib_handoff_bytes,
            "broadcast_handoff_bytes": self.broadcast_handoff_bytes,
            "dag": self.dag,
            "events": list(self.events),
        }


def _new_run_id() -> str:
    return f"swarm-{uuid.uuid4().hex[:8]}"


class SwarmEngine:
    """Antigravity-swarm-grade DAG coordinator backed by SQLite WAL and real git worktrees."""

    def __init__(
        self,
        store: SwarmStore | None = None,
        db_path: str | Path | None = None,
        router: ComplexityRouter | None = None,
        worktree_manager: WorktreeManager | None = None,
        adapters: AdapterRegistry | None = None,
        memloom_bridge: MemLoomBridge | None = None,
    ) -> None:
        self.store = store or SwarmStore(db_path=db_path)
        self.router = router or ComplexityRouter()
        self.worktrees = worktree_manager or WorktreeManager()
        self.adapters = adapters or AdapterRegistry()
        self.memloom = memloom_bridge or MemLoomBridge(use_memloom=False)
        self._subscribers_lock = threading.Lock()
        self._subscribers: list[Callable[[dict[str, Any]], None]] = []
        self._live_worktrees: dict[tuple[str, str], WorktreeInfo] = {}

    def close(self) -> None:
        self.store.close()

    def reset_all(self) -> dict[str, Any]:
        """Clear all persisted runs/board/artifacts/leases and notify SSE subscribers."""
        self._live_worktrees.clear()
        deleted = self.store.clear_all()
        ev = {"type": "store_reset", "deleted_runs": deleted}
        with self._subscribers_lock:
            subs = list(self._subscribers)
        for cb in subs:
            try:
                cb(ev)
            except Exception:
                pass
        return {"ok": True, "deleted_runs": deleted}

    # ------------------------------------------------------------ SSE pub/sub
    def subscribe(self, callback: Callable[[dict[str, Any]], None]) -> None:
        with self._subscribers_lock:
            if callback not in self._subscribers:
                self._subscribers.append(callback)

    def unsubscribe(self, callback: Callable[[dict[str, Any]], None]) -> None:
        with self._subscribers_lock:
            if callback in self._subscribers:
                self._subscribers.remove(callback)

    def _emit(self, run_id: str, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        ev = self.store.append_event(run_id, event_type, payload)
        with self._subscribers_lock:
            subs = list(self._subscribers)
        for cb in subs:
            try:
                cb(ev)
            except Exception:
                pass
        return ev

    # ---------------------------------------------------------------- helpers
    def _resolve_run(self, run_id: str | None = None) -> tuple[SwarmRun, DynamicDAG]:
        if run_id:
            loaded = self.store.get_run(run_id)
            if loaded is None:
                raise KeyError(f"Unknown run_id: {run_id}")
            return loaded
        loaded = self.store.get_latest_run(active_only=False)
        if loaded is None:
            raise KeyError("No swarm run exists yet. Call create_swarm first.")
        return loaded

    def _register_node_worker(self, run_id: str, node: DAGNode) -> WorkerRecord:
        name = str(node.metadata.get("agent_name", node.node_id))
        worker = WorkerRecord(
            name=name,
            run_id=run_id,
            node_id=node.node_id,
            role=str(node.metadata.get("role", node.operator.value.title())),
            adapter=node.adapter,
            model=node.model,
            state=WorkerState.WAITING,
            workspace_mode=node.workspace_mode,
        )
        return self.store.upsert_worker(worker)

    def _get_worktree_info(self, run: SwarmRun, node_id: str) -> WorktreeInfo | None:
        cached = self._live_worktrees.get((run.run_id, node_id))
        if cached is not None:
            return cached
        workers = self.store.list_workers(run.run_id)
        for w in workers:
            if w.node_id == node_id and w.workspace_path and w.branch:
                info = WorktreeInfo(
                    repo_root=run.workspace_root,
                    worktree_path=w.workspace_path,
                    branch=w.branch,
                    run_id=run.run_id,
                    node_id=node_id,
                )
                self._live_worktrees[(run.run_id, node_id)] = info
                return info
        return None

    def _assignments_for_dag(self, dag: DynamicDAG) -> list[dict[str, Any]]:
        ready_ids = {n.node_id for n in dag.ready_nodes()}
        return [
            {
                "node_id": n.node_id,
                "agent_name": n.metadata.get("agent_name", n.node_id),
                "role": n.metadata.get("role", n.operator.value),
                "operator": n.operator.value,
                "model_tier": n.model_tier,
                "model": n.model,
                "adapter": n.adapter,
                "workspace_mode": n.workspace_mode.value,
                "subtask": n.goal,
                "dependencies": list(n.dependencies),
                "lease_keys": list(n.lease_keys),
                "tools": list(n.tools),
                "ready_now": n.node_id in ready_ids,
            }
            for n in dag.nodes.values()
        ]

    # -------------------------------------------------------- host swarm API
    def create_swarm(
        self,
        goal: str,
        title: str | None = None,
        nodes: list[dict[str, Any]] | None = None,
        edges: list[tuple[str, str]] | None = None,
        workspace_root: str | Path | None = None,
        isolation: str = "inherit",
        default_adapter: str = "host",
        mode: str = "host_swarm",
    ) -> dict[str, Any]:
        """Create a new swarm run with either an auto-routed or custom DAG."""
        ws_mode = WorkspaceMode(isolation.lower())
        root = str(Path(workspace_root).resolve()) if workspace_root else str(Path.cwd().resolve())
        run_id = _new_run_id()
        decision: RoutingDecision | None = None

        if nodes:
            dag = self.router.build_custom_dag(
                nodes_spec=nodes,
                edges_spec=edges,
                default_adapter=default_adapter,
                default_workspace_mode=ws_mode,
            )
        else:
            decision = self.router.route(goal)
            dag = self.router.build_initial_dag(
                goal=goal,
                decision=decision,
                adapter=default_adapter,
                workspace_mode=ws_mode,
            )

        run = SwarmRun(
            run_id=run_id,
            title=title or goal[:64],
            goal=goal,
            workspace_root=root,
            mode=mode,
            status="active",
            routing=decision.to_dict() if decision else None,
        )
        self.store.create_run(run, dag)
        self.memloom.ingest_goal(goal)

        for node in dag.nodes.values():
            self._register_node_worker(run_id, node)

        assignments = self._assignments_for_dag(dag)
        ready_names = [a["agent_name"] for a in assignments if a["ready_now"]]
        mention_str = " ".join(f"@{name}" for name in ready_names) or "@all"
        self.store.post_message(
            run_id=run_id,
            sender="coordinator",
            kind="brief",
            body=f"Swarm '{run.title}' initialized ({len(dag.nodes)} nodes). Ready now: {mention_str}. Goal: {goal}",
            recipients=ready_names or ["all"],
        )
        self._emit(
            run_id,
            "swarm_created",
            {
                "title": run.title,
                "goal": goal,
                "mode": mode,
                "node_count": len(dag.nodes),
                "topology": decision.topology.value if decision else "custom",
            },
        )
        return {
            "run_id": run_id,
            "run": run.to_dict(),
            "routing": run.routing,
            "dag": dag.to_dict(),
            "swarm_assignments": assignments,
            "ready_nodes": [a for a in assignments if a["ready_now"]],
        }

    def shard_task(
        self,
        base_name: str,
        tasks: list[str],
        role: str = "Shard Worker",
        operator: str = "execute",
        model_tier: str = "balanced",
        model: str | None = None,
        adapter: str = "host",
        workspace_mode: str = "worktree",
        dependencies: list[str] | None = None,
        downstream_node_id: str | None = None,
        tools: list[str] | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Dynamically fan out a task into `<base_name>-1..k` shard nodes."""
        run, dag = self._resolve_run(run_id)
        created = dag.shard_node(
            base_name=base_name,
            tasks=tasks,
            role=role,
            operator=OperatorType(operator.lower()),
            model_tier=model_tier,
            model=model,
            adapter=adapter,
            workspace_mode=WorkspaceMode(workspace_mode.lower()),
            dependencies=dependencies,
            downstream_node_id=downstream_node_id,
            tools=tools,
        )
        self.store.save_dag(run.run_id, dag)
        for node in created:
            self._register_node_worker(run.run_id, node)
            self.store.post_message(
                run_id=run.run_id,
                sender="coordinator",
                kind="brief",
                body=f"@{node.metadata['agent_name']} assigned shard {node.metadata['shard_index']}/{node.metadata['shard_total']}: {node.goal}",
                recipients=[str(node.metadata["agent_name"])],
                node_id=node.node_id,
            )
        self._emit(
            run.run_id,
            "task_sharded",
            {"base_name": base_name, "nodes": [n.node_id for n in created]},
        )
        return {
            "run_id": run.run_id,
            "created_nodes": [n.to_dict() for n in created],
            "ready_nodes": [n.to_dict() for n in dag.ready_nodes()],
            "dag": dag.to_dict(),
        }

    def get_next_ready(
        self,
        run_id: str | None = None,
        worker_name: str | None = None,
        since_message_id: int = 0,
    ) -> dict[str, Any]:
        """Return ready nodes bundled with minimal CIB predecessor contracts and @mentions."""
        run, dag = self._resolve_run(run_id)
        ready = dag.ready_nodes()
        bundles: list[dict[str, Any]] = []
        for node in ready:
            preds = [
                dag.nodes[d].output_contract.to_dict()
                for d in node.dependencies
                if d in dag.nodes and dag.nodes[d].output_contract is not None
            ]
            target_mention = worker_name or str(node.metadata.get("agent_name", node.node_id))
            mentions = self.store.read_messages(
                run.run_id,
                since_id=since_message_id,
                mention=target_mention,
                limit=20,
            )
            bundles.append(
                {
                    "node": node.to_dict(),
                    "predecessor_contracts": preds,
                    "mentions": [m.to_dict() for m in mentions],
                }
            )
        return {"run_id": run.run_id, "ready": bundles, "count": len(bundles)}

    def update_worker_activity(
        self,
        node_id: str,
        activity: str,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Update and broadcast what a worker is currently working on right now."""
        run, _ = self._resolve_run(run_id)
        cleaned = " ".join(str(activity).split()).strip()[:120]
        self.store.update_worker_activity(run.run_id, node_id, cleaned)
        ev = self._emit(
            run.run_id,
            "worker_activity",
            {"node_id": node_id, "activity": cleaned},
        )
        return {"run_id": run.run_id, "node_id": node_id, "activity": cleaned, "event": ev}

    def start_node(
        self,
        node_id: str,
        agent_name: str | None = None,
        model: str | None = None,
        workspace_mode: str | None = None,
        lease_keys: list[str] | None = None,
        acquire_lease: bool = True,
        ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS,
        activity: str | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Transition a node to RUNNING, provision git worktree if isolated, and acquire TTL leases."""
        run, dag = self._resolve_run(run_id)
        node = dag.nodes.get(node_id)
        if node is None:
            raise KeyError(f"Unknown node_id: {node_id}")

        if agent_name:
            node.metadata["agent_name"] = agent_name
        if model:
            node.model = model
        if workspace_mode:
            node.workspace_mode = WorkspaceMode(workspace_mode.lower())
        if lease_keys:
            for lk in lease_keys:
                if lk not in node.lease_keys:
                    node.lease_keys.append(lk)

        worker_name = str(node.metadata.get("agent_name", node_id))
        ws_path: str | None = run.workspace_root
        branch: str | None = None
        acquired: list[str] = []

        if acquire_lease:
            keys_to_lock = list(node.lease_keys) or [f"artifact:{node_id}"]
            try:
                for lk in keys_to_lock:
                    self.store.acquire_lease(run.run_id, lk, holder=node_id, ttl_seconds=ttl_seconds)
                    acquired.append(lk)
            except LeaseError:
                for lk in acquired:
                    self.store.release_lease(run.run_id, lk, holder=node_id)
                raise

        if node.workspace_mode == WorkspaceMode.WORKTREE:
            repo_root = Path(run.workspace_root)
            if self.worktrees.is_git_repo(repo_root):
                wt_info = self.worktrees.create_worktree(repo_root, run.run_id, node_id)
                self._live_worktrees[(run.run_id, node_id)] = wt_info
                ws_path = wt_info.worktree_path
                branch = wt_info.branch

        node.status = NodeStatus.RUNNING
        self.store.save_dag(run.run_id, dag)

        existing_worker = self.store.get_worker(run.run_id, worker_name)
        worker = WorkerRecord(
            name=worker_name,
            run_id=run.run_id,
            node_id=node_id,
            role=str(node.metadata.get("role", node.operator.value.title())),
            adapter=node.adapter,
            model=node.model,
            state=WorkerState.WORKING,
            workspace_mode=node.workspace_mode,
            workspace_path=ws_path,
            branch=branch,
            tokens_in=existing_worker.tokens_in if existing_worker else 0,
            tokens_out=existing_worker.tokens_out if existing_worker else 0,
            current_activity=(activity or f"Working on: {node.goal[:76]}"),
        )
        self.store.upsert_worker(worker)

        preds = [
            dag.nodes[d].output_contract.to_dict()
            for d in node.dependencies
            if d in dag.nodes and dag.nodes[d].output_contract is not None
        ]
        self._emit(
            run.run_id,
            "node_started",
            {
                "node_id": node_id,
                "agent_name": worker_name,
                "workspace_path": ws_path,
                "branch": branch,
                "leases": acquired,
            },
        )
        return {
            "run_id": run.run_id,
            "node": node.to_dict(),
            "worker": worker.to_dict(),
            "workspace_path": ws_path,
            "branch": branch,
            "leases_acquired": acquired,
            "predecessor_contracts": preds,
        }

    def complete_node(
        self,
        node_id: str,
        summary: str,
        artifact_content: Any = None,
        files_changed: list[str] | None = None,
        verification_passed: bool | None = None,
        open_questions: list[str] | None = None,
        confidence: float = 0.95,
        tokens_in: int = 0,
        tokens_out: int = 0,
        duration_ms: float = 0.0,
        consensus_vote: bool = False,
        auto_land: bool = False,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Complete a node, commit artifact, optionally land worktree, emit CIB contracts, and check consensus."""
        run, dag = self._resolve_run(run_id)
        node = dag.nodes.get(node_id)
        if node is None:
            raise KeyError(f"Unknown node_id: {node_id}")

        land_result: dict[str, Any] | None = None
        wt_info = self._get_worktree_info(run, node_id)
        if auto_land and wt_info is not None:
            land_result = self.worktrees.land_worktree(run.workspace_root, wt_info)
            if not land_result.get("landed"):
                # Fail-closed on merge conflict!
                return self.fail_node(
                    node_id=node_id,
                    error=f"Worktree merge conflict on files: {land_result.get('files', [])}",
                    auto_split=True,
                    run_id=run.run_id,
                )
            if not files_changed:
                files_changed = list(land_result.get("files", []))

        lease_key = node.metadata.get("lease_key", f"artifact:{node_id}")
        content = artifact_content if artifact_content is not None else {"summary": summary, "node_id": node_id}
        art = self.store.commit_artifact(run.run_id, lease_key, node_id, content)
        self.store.release_all_leases_for(run.run_id, node_id)

        node.status = NodeStatus.DONE
        node.importance_score = round(min(1.0, max(0.0, confidence * (1.1 if node.operator in (OperatorType.PLAN, OperatorType.VERIFY, OperatorType.SYNTHESIZE) else 1.0))), 4)
        contract = HandoffContract(
            source_node=node_id,
            target_node="*",
            summary=summary,
            status="ok",
            artifact_ids=[art.artifact_id],
            files_changed=list(files_changed or []),
            verification_passed=verification_passed,
            open_questions=list(open_questions or []),
            confidence=confidence,
        )
        node.output_contract = contract
        downstream_targets: list[str] = []
        for edge in dag.edges:
            if edge.source == node_id:
                edge.contract = HandoffContract(
                    source_node=node_id,
                    target_node=edge.target,
                    summary=summary,
                    status="ok",
                    artifact_ids=[art.artifact_id],
                    files_changed=list(files_changed or []),
                    verification_passed=verification_passed,
                    open_questions=list(open_questions or []),
                    confidence=confidence,
                )
                downstream_targets.append(edge.target)

        # Optional DyLAN consensus short-circuiting
        pruned_ids: list[str] = []
        group = node.metadata.get("consensus_group")
        if group and consensus_vote:
            group_done = [
                n for n in dag.nodes.values()
                if n.metadata.get("consensus_group") == group
                and n.status == NodeStatus.DONE
                and n.output_contract is not None
                and n.output_contract.confidence >= 0.88
            ]
            if len(group_done) >= 2:
                winner = max(group_done, key=lambda n: n.importance_score)
                pruned_ids = dag.short_circuit(winner.node_id)

        # Determine if run is fully complete
        active_left = [
            n for n in dag.nodes.values()
            if n.status in (NodeStatus.PENDING, NodeStatus.RUNNING)
        ]
        new_run_status = "done" if not active_left else run.status
        self.store.save_dag(run.run_id, dag, status=new_run_status)

        worker_name = str(node.metadata.get("agent_name", node_id))
        existing_w = self.store.get_worker(run.run_id, worker_name)
        worker = WorkerRecord(
            name=worker_name,
            run_id=run.run_id,
            node_id=node_id,
            role=str(node.metadata.get("role", node.operator.value.title())),
            adapter=node.adapter,
            model=node.model,
            state=WorkerState.DONE,
            workspace_mode=node.workspace_mode,
            workspace_path=wt_info.worktree_path if wt_info else (existing_w.workspace_path if existing_w else run.workspace_root),
            branch=wt_info.branch if wt_info else (existing_w.branch if existing_w else None),
            tokens_in=(existing_w.tokens_in if existing_w else 0) + int(tokens_in),
            tokens_out=(existing_w.tokens_out if existing_w else 0) + int(tokens_out),
            duration_ms=(existing_w.duration_ms if existing_w else 0.0) + float(duration_ms),
            current_activity="Completed",
        )
        self.store.upsert_worker(worker)

        mentions = [str(dag.nodes[t].metadata.get("agent_name", t)) for t in downstream_targets if t in dag.nodes]
        self.store.post_message(
            run_id=run.run_id,
            sender=worker_name,
            kind="handoff",
            body=f"Completed {node_id}. {summary}" + (f" -> {' '.join('@'+m for m in mentions)}" if mentions else ""),
            recipients=mentions or ["coordinator"],
            node_id=node_id,
        )
        self._emit(
            run.run_id,
            "node_completed",
            {
                "node_id": node_id,
                "agent_name": worker_name,
                "artifact_id": art.artifact_id,
                "version": art.version,
                "pruned_nodes": pruned_ids,
                "landed": land_result,
            },
        )
        return {
            "run_id": run.run_id,
            "run_status": new_run_status,
            "node": node.to_dict(),
            "artifact": art.to_dict(),
            "land_result": land_result,
            "pruned_nodes": pruned_ids,
            "ready_nodes": [n.to_dict() for n in dag.ready_nodes()],
        }

    def fail_node(
        self,
        node_id: str,
        error: str,
        auto_split: bool = True,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Mark a node FAILED and optionally trigger TDAG split_node recovery."""
        run, dag = self._resolve_run(run_id)
        node = dag.nodes.get(node_id)
        if node is None:
            raise KeyError(f"Unknown node_id: {node_id}")

        self.store.release_all_leases_for(run.run_id, node_id)
        node.status = NodeStatus.FAILED
        node.error = error
        node.importance_score = 0.2

        worker_name = str(node.metadata.get("agent_name", node_id))
        existing_w = self.store.get_worker(run.run_id, worker_name)
        wt_info = self._get_worktree_info(run, node_id)
        if existing_w:
            existing_w.state = WorkerState.FAILED
            existing_w.current_activity = f"Failed: {error[:80]}"
            self.store.upsert_worker(existing_w)

        recovery_nodes: list[DAGNode] = []
        split_error: str | None = None
        if auto_split and node.retry_count < node.max_retries:
            try:
                diag, patch, retest = dag.split_node(
                    failed_node_id=node_id,
                    diagnose_goal=f"Diagnose root cause of failure on '{node_id}': {error}",
                    patch_goal=f"Apply targeted fix for '{node_id}' based on diagnosis",
                    retest_goal=f"Re-verify '{node_id}' after patch",
                    error_context=error,
                )
                recovery_nodes = [diag, patch, retest]
                for rnode in recovery_nodes:
                    rw = self._register_node_worker(run.run_id, rnode)
                    if wt_info is not None:
                        rw.workspace_path = wt_info.worktree_path
                        rw.branch = wt_info.branch
                        self.store.upsert_worker(rw)
                        self._live_worktrees[(run.run_id, rnode.node_id)] = wt_info
            except ValueError as exc:
                split_error = str(exc)

        new_run_status = "failed" if not recovery_nodes and not dag.ready_nodes() else run.status
        self.store.save_dag(run.run_id, dag, status=new_run_status)

        if recovery_nodes:
            diag_name = str(recovery_nodes[0].metadata.get("agent_name", recovery_nodes[0].node_id))
            self.store.post_message(
                run_id=run.run_id,
                sender=worker_name,
                kind="blocker",
                body=f"Node '{node_id}' failed: {error}. TDAG recovery spawned -> @{diag_name}",
                recipients=[diag_name, "coordinator"],
                node_id=node_id,
            )
            self._emit(
                run.run_id,
                "node_split",
                {
                    "failed_node_id": node_id,
                    "error": error,
                    "recovery_nodes": [r.node_id for r in recovery_nodes],
                },
            )
        else:
            self.store.post_message(
                run_id=run.run_id,
                sender=worker_name,
                kind="blocker",
                body=f"Node '{node_id}' failed terminally: {error}",
                recipients=["coordinator"],
                node_id=node_id,
            )
            self._emit(
                run.run_id,
                "node_failed",
                {"node_id": node_id, "error": error, "split_error": split_error},
            )

        return {
            "run_id": run.run_id,
            "run_status": new_run_status,
            "failed_node": node_id,
            "error": error,
            "recovery_nodes": [r.to_dict() for r in recovery_nodes],
            "ready_nodes": [n.to_dict() for n in dag.ready_nodes()],
            "split_error": split_error,
        }

    # ---------------------------------------------------- board/lease/worktree
    def post_message(
        self,
        sender: str,
        body: str,
        kind: str = "update",
        recipients: list[str] | None = None,
        node_id: str | None = None,
        run_id: str | None = None,
    ) -> BoardMessage:
        run, _ = self._resolve_run(run_id)
        msg = self.store.post_message(
            run_id=run.run_id,
            sender=sender,
            body=body,
            kind=kind,
            recipients=recipients,
            node_id=node_id,
        )
        self._emit(run.run_id, "board_message", {"message": msg.to_dict()})
        return msg

    def read_messages(
        self,
        since_id: int = 0,
        mention: str | None = None,
        kind: str | None = None,
        limit: int = 100,
        run_id: str | None = None,
    ) -> list[BoardMessage]:
        run, _ = self._resolve_run(run_id)
        return self.store.read_messages(
            run_id=run.run_id,
            since_id=since_id,
            mention=mention,
            kind=kind,
            limit=limit,
        )

    def acquire_lease(
        self,
        key: str,
        holder: str,
        ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        run, _ = self._resolve_run(run_id)
        rec = self.store.acquire_lease(run.run_id, key, holder, ttl_seconds=ttl_seconds)
        self._emit(run.run_id, "lease_acquired", rec.to_dict())
        return rec.to_dict()

    def release_lease(self, key: str, holder: str, run_id: str | None = None) -> bool:
        run, _ = self._resolve_run(run_id)
        ok = self.store.release_lease(run.run_id, key, holder)
        if ok:
            self._emit(run.run_id, "lease_released", {"key": key, "holder": holder})
        return ok

    def list_leases(self, run_id: str | None = None) -> list[dict[str, Any]]:
        run, _ = self._resolve_run(run_id)
        return [r.to_dict() for r in self.store.list_leases(run.run_id)]

    def commit_artifact(
        self,
        key: str,
        author_node: str,
        content: Any,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        run, _ = self._resolve_run(run_id)
        art = self.store.commit_artifact(run.run_id, key, author_node, content)
        self._emit(
            run.run_id,
            "artifact_committed",
            {"artifact_id": art.artifact_id, "version": art.version, "author_node": author_node},
        )
        return art.to_dict()

    def read_artifact(
        self,
        key: str,
        version: int | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any] | None:
        run, _ = self._resolve_run(run_id)
        art = self.store.read_artifact(run.run_id, key, version=version)
        return art.to_dict() if art else None

    def list_artifacts(self, run_id: str | None = None) -> dict[str, list[dict[str, Any]]]:
        run, _ = self._resolve_run(run_id)
        grouped = self.store.list_artifacts(run.run_id)
        return {k: [v.to_dict() for v in vers] for k, vers in grouped.items()}

    def diff_worktree(self, node_id: str, run_id: str | None = None) -> dict[str, Any]:
        run, _ = self._resolve_run(run_id)
        info = self._get_worktree_info(run, node_id)
        if info is None:
            raise KeyError(f"No worktree registered for node '{node_id}'")
        return self.worktrees.diff_worktree(info)

    def land_worktree(self, node_id: str, run_id: str | None = None) -> dict[str, Any]:
        run, _ = self._resolve_run(run_id)
        info = self._get_worktree_info(run, node_id)
        if info is None:
            raise KeyError(f"No worktree registered for node '{node_id}'")
        res = self.worktrees.land_worktree(run.workspace_root, info)
        self._emit(run.run_id, "worktree_landed", {"node_id": node_id, **res})
        return res

    def cleanup_worktree(self, node_id: str, delete_branch: bool = True, run_id: str | None = None) -> bool:
        run, _ = self._resolve_run(run_id)
        info = self._get_worktree_info(run, node_id)
        if info is None:
            return False
        ok = self.worktrees.remove_worktree(run.workspace_root, info, delete_branch=delete_branch)
        self._live_worktrees.pop((run.run_id, node_id), None)
        self._emit(run.run_id, "worktree_cleaned", {"node_id": node_id, "removed": ok})
        return ok

    # --------------------------------------------------------- worker control
    def switch_model(self, target: str, model: str, run_id: str | None = None) -> list[str]:
        """Switch model on a waiting/stopped/pending worker or 'all'."""
        run, dag = self._resolve_run(run_id)
        updated: list[str] = []
        workers = self.store.list_workers(run.run_id)
        for w in workers:
            if target != "all" and w.name != target and w.node_id != target:
                continue
            if w.state in (WorkerState.WAITING, WorkerState.STOPPED):
                w.model = model
                self.store.upsert_worker(w)
                node = dag.nodes.get(w.node_id)
                if node is not None and node.status == NodeStatus.PENDING:
                    node.model = model
                updated.append(w.name)
        if updated:
            self.store.save_dag(run.run_id, dag)
            self.store.post_message(
                run_id=run.run_id,
                sender="coordinator",
                kind="system",
                body=f"Switched model to '{model}' for workers: {', '.join(updated)}",
                recipients=updated,
            )
            self._emit(run.run_id, "model_switched", {"model": model, "workers": updated})
        return updated

    def kill_worker(
        self,
        name: str,
        cleanup_worktree: bool = True,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        """Kill a worker, release its leases, mark node KILLED, and optionally remove its worktree."""
        run, dag = self._resolve_run(run_id)
        worker = self.store.get_worker(run.run_id, name)
        if worker is None:
            for w in self.store.list_workers(run.run_id):
                if w.node_id == name:
                    worker = w
                    break
        if worker is None:
            raise KeyError(f"Unknown worker: {name}")

        worker.state = WorkerState.KILLED
        self.store.upsert_worker(worker)
        node = dag.nodes.get(worker.node_id)
        if node is not None and node.status not in (NodeStatus.DONE, NodeStatus.PRUNED):
            node.status = NodeStatus.KILLED
            node.error = f"Killed by coordinator at {utc_now_iso()}"
            self.store.save_dag(run.run_id, dag)

        released = self.store.release_all_leases_for(run.run_id, worker.node_id)
        wt_removed = False
        if cleanup_worktree:
            wt_removed = self.cleanup_worktree(worker.node_id, delete_branch=True, run_id=run.run_id)

        self.store.post_message(
            run_id=run.run_id,
            sender="coordinator",
            kind="system",
            body=f"Worker '{worker.name}' (node '{worker.node_id}') killed. Leases released: {released}.",
            recipients=["coordinator"],
            node_id=worker.node_id,
        )
        self._emit(
            run.run_id,
            "worker_killed",
            {"worker": worker.name, "node_id": worker.node_id, "leases_released": released, "worktree_removed": wt_removed},
        )
        return {
            "worker": worker.to_dict(),
            "leases_released": released,
            "worktree_removed": wt_removed,
        }

    # --------------------------------------------------------------- snapshot
    def snapshot(self, run_id: str | None = None) -> dict[str, Any]:
        """Return complete live state snapshot for UI, MCP resources, and status CLI."""
        try:
            run, dag = self._resolve_run(run_id)
        except KeyError:
            return {
                "run": None,
                "routing": None,
                "dag": {"nodes": [], "edges": [], "layers": []},
                "workers": [],
                "messages": [],
                "blackboard": {"artifacts": {}, "latest": {}, "leases": []},
                "metrics": {"tokens_in": 0, "tokens_out": 0, "tokens_used": 0, "nodes_total": 0, "nodes_done": 0},
                "events": [],
                "runs": [r.to_dict() for r in self.store.list_runs()],
            }

        workers = self.store.list_workers(run.run_id)
        messages = self.store.read_messages(run.run_id, limit=100)
        artifacts = self.store.list_artifacts(run.run_id)
        leases = self.store.list_leases(run.run_id)
        events = self.store.list_events(run.run_id, limit=100)

        tok_in = sum(w.tokens_in for w in workers)
        tok_out = sum(w.tokens_out for w in workers)
        cib_tokens = sum(
            e.contract.token_count() for e in dag.edges if e.contract is not None
        )
        durations = [w.duration_ms for w in workers if w.duration_ms > 0]
        avg_duration_ms = round(sum(durations) / len(durations), 2) if durations else 0.0
        nodes_done = sum(1 for n in dag.nodes.values() if n.status == NodeStatus.DONE)
        nodes_failed = sum(1 for n in dag.nodes.values() if n.status == NodeStatus.FAILED)
        nodes_pruned = sum(1 for n in dag.nodes.values() if n.status == NodeStatus.PRUNED)

        return {
            "run": run.to_dict(),
            "routing": run.routing,
            "dag": dag.to_dict(),
            "workers": [w.to_dict() for w in workers],
            "messages": [m.to_dict() for m in messages],
            "blackboard": {
                "artifacts": {k: [v.to_dict() for v in vers] for k, vers in artifacts.items()},
                "latest": {k: vers[-1].to_dict() for k, vers in artifacts.items() if vers},
                "leases": [l.to_dict() for l in leases],
            },
            "metrics": {
                "tokens_in": tok_in,
                "tokens_out": tok_out,
                "tokens_used": tok_in + tok_out,
                "cib_tokens": cib_tokens,
                "avg_duration_ms": avg_duration_ms,
                "nodes_total": len(dag.nodes),
                "nodes_done": nodes_done,
                "nodes_failed": nodes_failed,
                "nodes_pruned": nodes_pruned,
            },
            "events": events,
            "runs": [r.to_dict() for r in self.store.list_runs()],
        }

    # ---------------------------------------------------- autonomous runner
    async def run_autonomous(
        self,
        goal: str,
        adapter: str = "mock",
        nodes: list[dict[str, Any]] | None = None,
        edges: list[tuple[str, str]] | None = None,
        workspace_root: str | Path | None = None,
        isolation: str = "inherit",
        max_concurrency: int = 3,
        simulate_failure: bool = False,
        auto_land: bool = True,
        title: str | None = None,
        step_delay_s: float = 0.0,
        existing_run_id: str | None = None,
    ) -> RunResult:
        """Execute a complete DAG autonomously using real pluggable worker adapters."""
        started = time.perf_counter()
        if adapter == "mock":
            mock_ad = self.adapters.get("mock")
            if isinstance(mock_ad, MockAdapter):
                mock_ad.simulate_failure = simulate_failure
                mock_ad.reset()

        if existing_run_id:
            run_id = existing_run_id
            run, dag = self._resolve_run(run_id)
        else:
            created = self.create_swarm(
                goal=goal,
                title=title,
                nodes=nodes,
                edges=edges,
                workspace_root=workspace_root,
                isolation=isolation,
                default_adapter=adapter,
                mode="autonomous",
            )
            run_id = str(created["run_id"])
            run, dag = self._resolve_run(run_id)

        nodes_executed = 0
        splits_triggered = 0
        short_circuits = 0
        worktrees_landed = 0
        cib_bytes = 0
        broadcast_bytes = 0
        all_outputs: list[str] = []

        async def _exec_one(node: DAGNode) -> tuple[DAGNode, AdapterResult, float]:
            t0 = time.perf_counter()
            start_info = self.start_node(node.node_id, run_id=run_id)
            ws_dir = Path(start_info["workspace_path"])
            preds = [
                dag.nodes[d].output_contract
                for d in node.dependencies
                if d in dag.nodes and dag.nodes[d].output_contract is not None
            ]
            mentions = self.store.read_messages(
                run_id,
                mention=str(node.metadata.get("agent_name", node.node_id)),
                limit=10,
            )
            prompt = build_worker_prompt(node, preds, mentions)
            adapter_name = node.adapter if node.adapter != "host" else adapter
            if step_delay_s > 0 and adapter_name == "mock":
                self.update_worker_activity(node.node_id, f"Reading {len(preds)} upstream handoffs...", run_id=run_id)
                await asyncio.sleep(min(5.0, float(step_delay_s) * 0.5))
                self.update_worker_activity(node.node_id, f"Executing {node.operator.value}: {node.goal[:60]}", run_id=run_id)
                await asyncio.sleep(min(5.0, float(step_delay_s) * 0.5))
            worker_adapter = self.adapters.get(adapter_name)
            try:
                res = await worker_adapter.execute(
                    node=node,
                    prompt=prompt,
                    workspace=ws_dir,
                    predecessor_contracts=preds,
                    on_activity=lambda txt, _nid=node.node_id: self.update_worker_activity(_nid, txt, run_id=run_id),
                )
            except TypeError:
                res = await worker_adapter.execute(
                    node=node,
                    prompt=prompt,
                    workspace=ws_dir,
                    predecessor_contracts=preds,
                )
            elapsed = (time.perf_counter() - t0) * 1000.0
            return node, res, elapsed

        while True:
            run, dag = self._resolve_run(run_id)
            ready = dag.ready_nodes()
            if not ready:
                break

            batch = ready[: max(1, max_concurrency)]
            # Track real CIB vs full-broadcast input payload bytes on this batch
            for node in batch:
                preds = [
                    dag.nodes[d].output_contract
                    for d in node.dependencies
                    if d in dag.nodes and dag.nodes[d].output_contract is not None
                ]
                cib_bytes += sum(len(c.summary.encode("utf-8")) for c in preds)
                broadcast_bytes += sum(len(o.encode("utf-8")) for o in all_outputs)

            results = await asyncio.gather(*(_exec_one(n) for n in batch))

            for node, res, elapsed_ms in results:
                nodes_executed += 1
                if res.content:
                    all_outputs.append(res.content)
                if res.status == "ok":
                    comp = self.complete_node(
                        node_id=node.node_id,
                        summary=res.summary,
                        artifact_content={"content": res.content, "exit_code": res.exit_code},
                        files_changed=res.files_changed,
                        verification_passed=(res.exit_code == 0) if node.operator == OperatorType.VERIFY else None,
                        confidence=res.confidence,
                        tokens_in=res.tokens_in,
                        tokens_out=res.tokens_out,
                        duration_ms=elapsed_ms,
                        consensus_vote=res.consensus_vote,
                        auto_land=auto_land,
                        run_id=run_id,
                    )
                    if comp.get("land_result", None) and comp["land_result"].get("landed"):
                        worktrees_landed += 1
                    if comp.get("pruned_nodes"):
                        short_circuits += 1
                    if comp.get("recovery_nodes"):
                        splits_triggered += 1
                else:
                    # Do not waste TDAG recovery splits on CLI invocation/binary errors (exit 2 or 127).
                    is_cli_error = (
                        res.exit_code in (2, 127)
                        and node.operator != OperatorType.VERIFY
                    )
                    fail_res = self.fail_node(
                        node_id=node.node_id,
                        error=res.error or res.summary,
                        auto_split=not is_cli_error,
                        run_id=run_id,
                    )
                    if fail_res.get("recovery_nodes"):
                        splits_triggered += 1

        run, dag = self._resolve_run(run_id)
        done_nodes = [n for n in dag.nodes.values() if n.status == NodeStatus.DONE]
        pruned_nodes = [n for n in dag.nodes.values() if n.status == NodeStatus.PRUNED]
        failed_open = [
            n for n in dag.nodes.values()
            if n.status == NodeStatus.FAILED and not any(
                m.metadata.get("recovered_from") == n.node_id for m in dag.nodes.values()
            )
        ]
        synth = next((n for n in reversed(done_nodes) if n.operator == OperatorType.SYNTHESIZE), None)
        final_node = synth or (done_nodes[-1] if done_nodes else None)
        final_output = (
            final_node.output_contract.summary
            if final_node and final_node.output_contract
            else f"No completed output for goal: {goal}"
        )
        final_status = "done" if (final_node is not None and not failed_open) else "failed"
        self.store.set_run_status(run_id, final_status)
        self.memloom.ingest_goal(goal, reply=final_output)
        self._emit(
            run_id,
            "run_finished",
            {
                "status": final_status,
                "nodes_executed": nodes_executed,
                "splits_triggered": splits_triggered,
                "worktrees_landed": worktrees_landed,
            },
        )

        workers = self.store.list_workers(run_id)
        tok_in = sum(w.tokens_in for w in workers)
        tok_out = sum(w.tokens_out for w in workers)
        duration_ms = (time.perf_counter() - started) * 1000.0

        return RunResult(
            run_id=run_id,
            goal=goal,
            routing=self.router.route(goal) if run.routing else None,
            final_output=final_output,
            status=final_status,
            tokens_in=tok_in,
            tokens_out=tok_out,
            duration_ms=duration_ms,
            nodes_executed=nodes_executed,
            nodes_pruned=len(pruned_nodes),
            splits_triggered=splits_triggered,
            short_circuits_triggered=short_circuits,
            worktrees_landed=worktrees_landed,
            cib_handoff_bytes=cib_bytes,
            broadcast_handoff_bytes=broadcast_bytes,
            dag=dag.to_dict(),
            events=self.store.list_events(run_id, limit=200),
        )

    def run_autonomous_sync(self, **kwargs: Any) -> RunResult:
        return asyncio.run(self.run_autonomous(**kwargs))
