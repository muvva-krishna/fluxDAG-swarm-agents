"""Tests for SQLite WAL SwarmStore, TTL + file-glob leases, message board, and JSONL trace export."""

from __future__ import annotations

import json
from pathlib import Path
import time

import pytest

from fluxdag.blackboard import LeaseError, VersionedBlackboard, keys_conflict
from fluxdag.graph import DynamicDAG
from fluxdag.models import DAGNode, OperatorType, SwarmRun, WorkerRecord, WorkerState
from fluxdag.store import SwarmStore


def test_keys_conflict_glob_and_paths() -> None:
    assert keys_conflict("file:src/api/*", "file:src/api/auth.py") is True
    assert keys_conflict("file:src/api/auth.py", "file:src/api/*.py") is True
    assert keys_conflict("file:src/api", "file:src/api/users.py") is True
    assert keys_conflict("file:src/api/auth.py", "file:src/web/app.ts") is False
    assert keys_conflict("artifact:plan", "artifact:plan") is True
    assert keys_conflict("artifact:plan", "artifact:exec") is False


def test_store_file_glob_lease_and_ttl_expiry(tmp_path: Path) -> None:
    db_file = tmp_path / "fluxdag.db"
    with SwarmStore(db_path=db_file) as store:
        dag = DynamicDAG()
        dag.add_node(DAGNode(node_id="w1", goal="edit api", operator=OperatorType.EXECUTE))
        run = SwarmRun(run_id="r1", title="Test", goal="Test", workspace_root=str(tmp_path))
        store.create_run(run, dag)

        store.acquire_lease("r1", "file:src/api/*", holder="w1", ttl_seconds=60)
        with pytest.raises(LeaseError):
            store.acquire_lease("r1", "file:src/api/auth.py", holder="w2", ttl_seconds=60)
        # Non-overlapping path succeeds
        store.acquire_lease("r1", "file:src/web/index.ts", holder="w2", ttl_seconds=60)
        # Same holder can renew
        store.acquire_lease("r1", "file:src/api/*", holder="w1", ttl_seconds=60)

        # Short TTL expires cleanly
        store.acquire_lease("r1", "artifact:short", holder="w1", ttl_seconds=0.05)
        time.sleep(0.08)
        store.acquire_lease("r1", "artifact:short", holder="w2", ttl_seconds=10)
        active = {l.key: l.holder for l in store.list_leases("r1")}
        assert active["artifact:short"] == "w2"


def test_store_message_board_mentions_and_trace_export(tmp_path: Path) -> None:
    db_file = tmp_path / "fluxdag.db"
    with SwarmStore(db_path=db_file) as store:
        dag = DynamicDAG()
        dag.add_node(DAGNode(node_id="n1", goal="g", operator=OperatorType.EXECUTE))
        store.create_run(SwarmRun(run_id="r1", title="T", goal="G", workspace_root=str(tmp_path)), dag)

        m1 = store.post_message("r1", "coordinator", "Hey @worker-1 handle auth", kind="brief")
        m2 = store.post_message("r1", "coordinator", "Hey @worker-2 handle billing", kind="brief")
        m3 = store.post_message("r1", "worker-1", "Broadcast note for everyone", kind="update")
        assert m1.recipients == ["worker-1"]
        assert m2.recipients == ["worker-2"]
        assert m3.recipients == ["all"]

        for_w1 = store.read_messages("r1", mention="worker-1")
        assert [m.id for m in for_w1] == [m1.id, m3.id]

        store.upsert_worker(WorkerRecord(name="worker-1", run_id="r1", node_id="n1", role="Exec", adapter="host", model=None, state=WorkerState.WORKING))
        art = store.commit_artifact("r1", "artifact:n1", "n1", {"ok": True})
        assert art.version == 1
        assert store.read_artifact("r1", "artifact:n1", version=1) is not None

        trace_path = store.export_trace_jsonl("r1", tmp_path / "trace.jsonl")
        rows = [json.loads(ln) for ln in trace_path.read_text(encoding="utf-8").splitlines()]
        records = [r["record"] for r in rows]
        assert "run" in records
        assert "message" in records
        assert "artifact" in records
        assert "dag_final" in records


def test_memory_blackboard_ttl_and_overlap() -> None:
    bb = VersionedBlackboard()
    bb.acquire_lease("file:pkg/*.py", "a", ttl_seconds=60)
    with pytest.raises(LeaseError):
        bb.commit_artifact("file:pkg/mod.py", "b", {"x": 1})
    bb.release_all_for("a")
    assert bb.get_leases() == {}
