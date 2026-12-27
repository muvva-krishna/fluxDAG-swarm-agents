"""SQLite WAL persistent store for multi-process FluxDAG v2.0 coordination."""

from __future__ import annotations

from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any, Iterator

from fluxdag.blackboard import (
    DEFAULT_LEASE_TTL_SECONDS,
    LeaseError,
    keys_conflict,
    normalize_lease_key,
)
from fluxdag.graph import DynamicDAG
from fluxdag.models import (
    ArtifactVersion,
    BoardMessage,
    LeaseRecord,
    SwarmRun,
    VALID_MESSAGE_KINDS,
    WorkerRecord,
    WorkerState,
    WorkspaceMode,
    compute_checksum,
    utc_now_iso,
)

_MENTION_RE = re.compile(r"@([a-zA-Z0-9][a-zA-Z0-9_-]*)")


def default_db_path(workspace_root: str | Path | None = None) -> Path:
    """Resolve the default SQLite DB path."""
    env = os.environ.get("FLUXDAG_DB_PATH")
    if env:
        return Path(env)
    if workspace_root is not None:
        return Path(workspace_root) / ".fluxdag" / "fluxdag.db"
    return Path.home() / ".fluxdag" / "fluxdag.db"


class SwarmStore:
    """Thread-safe, multi-process-safe SQLite WAL backing store for FluxDAG."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        self._lock = threading.RLock()
        if db_path == ":memory:":
            self.db_path: str = ":memory:"
        else:
            path = Path(db_path) if db_path is not None else default_db_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            self.db_path = str(path)

        self._conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def __enter__(self) -> SwarmStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        with self._lock:
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=30000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    goal TEXT NOT NULL,
                    workspace_root TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    status TEXT NOT NULL,
                    routing_json TEXT,
                    dag_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS artifacts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    artifact_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    author_node TEXT NOT NULL,
                    content_json TEXT NOT NULL,
                    checksum TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    UNIQUE(run_id, artifact_id, version),
                    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS leases (
                    run_id TEXT NOT NULL,
                    key TEXT NOT NULL,
                    holder TEXT NOT NULL,
                    acquired_at REAL NOT NULL,
                    expires_at REAL NOT NULL,
                    ttl_seconds REAL NOT NULL,
                    PRIMARY KEY(run_id, key),
                    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    sender TEXT NOT NULL,
                    recipients_json TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    body TEXT NOT NULL,
                    node_id TEXT,
                    timestamp TEXT NOT NULL,
                    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS workers (
                    run_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    adapter TEXT NOT NULL,
                    model TEXT,
                    state TEXT NOT NULL,
                    workspace_mode TEXT NOT NULL,
                    workspace_path TEXT,
                    branch TEXT,
                    pid INTEGER,
                    tokens_in INTEGER NOT NULL DEFAULT 0,
                    tokens_out INTEGER NOT NULL DEFAULT 0,
                    duration_ms REAL NOT NULL DEFAULT 0.0,
                    current_activity TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(run_id, name),
                    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                );
                """
            )
            # Safe migration for existing SQLite databases created before current_activity
            cols = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(workers)").fetchall()
            }
            if "current_activity" not in cols:
                self._conn.execute(
                    "ALTER TABLE workers ADD COLUMN current_activity TEXT NOT NULL DEFAULT ''"
                )

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------ runs
    def create_run(
        self,
        run: SwarmRun,
        dag: DynamicDAG,
    ) -> SwarmRun:
        now = utc_now_iso()
        run.created_at = run.created_at or now
        run.updated_at = now
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO runs (run_id, title, goal, workspace_root, mode, status,
                                  routing_json, dag_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run.run_id,
                    run.title,
                    run.goal,
                    run.workspace_root,
                    run.mode,
                    run.status,
                    json.dumps(run.routing, default=str) if run.routing is not None else None,
                    json.dumps(dag.to_dict(), default=str),
                    run.created_at,
                    run.updated_at,
                ),
            )
        return run

    def get_run(self, run_id: str) -> tuple[SwarmRun, DynamicDAG] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            return None
        return self._row_to_run(row)

    def get_latest_run(self, active_only: bool = False) -> tuple[SwarmRun, DynamicDAG] | None:
        with self._lock:
            if active_only:
                row = self._conn.execute(
                    "SELECT * FROM runs WHERE status = 'active' ORDER BY updated_at DESC, rowid DESC LIMIT 1"
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM runs ORDER BY updated_at DESC, rowid DESC LIMIT 1"
                ).fetchone()
        if row is None:
            return None
        return self._row_to_run(row)

    def list_runs(self, limit: int = 25) -> list[SwarmRun]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM runs ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [self._row_to_run(r)[0] for r in rows]

    def save_dag(
        self,
        run_id: str,
        dag: DynamicDAG,
        status: str | None = None,
        routing: dict[str, Any] | None = None,
    ) -> None:
        now = utc_now_iso()
        with self._write_tx() as conn:
            if status is not None and routing is not None:
                conn.execute(
                    "UPDATE runs SET dag_json = ?, status = ?, routing_json = ?, updated_at = ? WHERE run_id = ?",
                    (json.dumps(dag.to_dict(), default=str), status, json.dumps(routing, default=str), now, run_id),
                )
            elif status is not None:
                conn.execute(
                    "UPDATE runs SET dag_json = ?, status = ?, updated_at = ? WHERE run_id = ?",
                    (json.dumps(dag.to_dict(), default=str), status, now, run_id),
                )
            else:
                conn.execute(
                    "UPDATE runs SET dag_json = ?, updated_at = ? WHERE run_id = ?",
                    (json.dumps(dag.to_dict(), default=str), now, run_id),
                )

    def set_run_status(self, run_id: str, status: str) -> None:
        with self._write_tx() as conn:
            conn.execute(
                "UPDATE runs SET status = ?, updated_at = ? WHERE run_id = ?",
                (status, utc_now_iso(), run_id),
            )

    def clear_all(self) -> int:
        """Delete all runs, artifacts, leases, messages, workers, and events."""
        with self._write_tx() as conn:
            cur = conn.execute("DELETE FROM runs")
            deleted_runs = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            conn.execute("DELETE FROM artifacts")
            conn.execute("DELETE FROM leases")
            conn.execute("DELETE FROM messages")
            conn.execute("DELETE FROM workers")
            conn.execute("DELETE FROM events")
        return deleted_runs

    @staticmethod
    def _row_to_run(row: sqlite3.Row) -> tuple[SwarmRun, DynamicDAG]:
        routing = json.loads(row["routing_json"]) if row["routing_json"] else None
        dag = DynamicDAG.from_dict(json.loads(row["dag_json"]))
        run = SwarmRun(
            run_id=row["run_id"],
            title=row["title"],
            goal=row["goal"],
            workspace_root=row["workspace_root"],
            mode=row["mode"],
            status=row["status"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            routing=routing,
        )
        return run, dag

    # --------------------------------------------------------------- leases
    def _purge_expired_conn(self, conn: sqlite3.Connection, run_id: str, now: float) -> int:
        cur = conn.execute(
            "DELETE FROM leases WHERE run_id = ? AND expires_at <= ?",
            (run_id, now),
        )
        return cur.rowcount

    def acquire_lease(
        self,
        run_id: str,
        key: str,
        holder: str,
        ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS,
    ) -> LeaseRecord:
        now = time.time()
        norm_key = normalize_lease_key(key)
        ttl = max(0.01, float(ttl_seconds))
        expires_at = now + ttl
        with self._write_tx() as conn:
            self._purge_expired_conn(conn, run_id, now)
            rows = conn.execute(
                "SELECT key, holder FROM leases WHERE run_id = ?",
                (run_id,),
            ).fetchall()
            for row in rows:
                if row["holder"] != holder and keys_conflict(norm_key, row["key"]):
                    raise LeaseError(
                        f"Lease conflict: '{norm_key}' overlaps '{row['key']}' held by '{row['holder']}'"
                    )
            conn.execute(
                """
                INSERT INTO leases (run_id, key, holder, acquired_at, expires_at, ttl_seconds)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, key) DO UPDATE SET
                    holder = excluded.holder,
                    acquired_at = excluded.acquired_at,
                    expires_at = excluded.expires_at,
                    ttl_seconds = excluded.ttl_seconds
                """,
                (run_id, norm_key, holder, now, expires_at, ttl),
            )
        return LeaseRecord(
            key=norm_key,
            holder=holder,
            acquired_at=now,
            expires_at=expires_at,
            ttl_seconds=ttl,
        )

    def release_lease(self, run_id: str, key: str, holder: str) -> bool:
        now = time.time()
        norm_key = normalize_lease_key(key)
        with self._write_tx() as conn:
            self._purge_expired_conn(conn, run_id, now)
            row = conn.execute(
                "SELECT holder FROM leases WHERE run_id = ? AND key = ?",
                (run_id, norm_key),
            ).fetchone()
            if row is None:
                return False
            if row["holder"] != holder:
                raise LeaseError(
                    f"Lease for '{norm_key}' is held by '{row['holder']}', cannot be released by '{holder}'"
                )
            conn.execute("DELETE FROM leases WHERE run_id = ? AND key = ?", (run_id, norm_key))
            return True

    def release_all_leases_for(self, run_id: str, holder: str) -> int:
        now = time.time()
        with self._write_tx() as conn:
            self._purge_expired_conn(conn, run_id, now)
            cur = conn.execute(
                "DELETE FROM leases WHERE run_id = ? AND holder = ?",
                (run_id, holder),
            )
            return cur.rowcount

    def list_leases(self, run_id: str) -> list[LeaseRecord]:
        now = time.time()
        with self._write_tx() as conn:
            self._purge_expired_conn(conn, run_id, now)
            rows = conn.execute(
                "SELECT key, holder, acquired_at, expires_at, ttl_seconds FROM leases WHERE run_id = ? ORDER BY key",
                (run_id,),
            ).fetchall()
        return [
            LeaseRecord(
                key=r["key"],
                holder=r["holder"],
                acquired_at=r["acquired_at"],
                expires_at=r["expires_at"],
                ttl_seconds=r["ttl_seconds"],
            )
            for r in rows
        ]

    # ------------------------------------------------------------ artifacts
    def commit_artifact(
        self,
        run_id: str,
        key: str,
        author_node: str,
        content: Any,
    ) -> ArtifactVersion:
        now = time.time()
        ts_iso = utc_now_iso()
        norm_key = normalize_lease_key(key)
        checksum = compute_checksum(content)
        with self._write_tx() as conn:
            self._purge_expired_conn(conn, run_id, now)
            lease_rows = conn.execute(
                "SELECT key, holder FROM leases WHERE run_id = ?",
                (run_id,),
            ).fetchall()
            for row in lease_rows:
                if row["holder"] != author_node and keys_conflict(norm_key, row["key"]):
                    raise LeaseError(
                        f"Cannot commit '{norm_key}' as '{author_node}': "
                        f"lease '{row['key']}' is held by '{row['holder']}'"
                    )
            max_row = conn.execute(
                "SELECT MAX(version) AS mv FROM artifacts WHERE run_id = ? AND artifact_id = ?",
                (run_id, norm_key),
            ).fetchone()
            next_version = (int(max_row["mv"]) if max_row and max_row["mv"] is not None else 0) + 1
            conn.execute(
                """
                INSERT INTO artifacts (run_id, artifact_id, version, author_node, content_json, checksum, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (run_id, norm_key, next_version, author_node, json.dumps(content, default=str), checksum, ts_iso),
            )
        return ArtifactVersion(
            artifact_id=norm_key,
            version=next_version,
            author_node=author_node,
            content=content,
            checksum=checksum,
            timestamp=ts_iso,
        )

    def read_artifact(
        self,
        run_id: str,
        key: str,
        version: int | None = None,
    ) -> ArtifactVersion | None:
        norm_key = normalize_lease_key(key)
        with self._lock:
            if version is None:
                row = self._conn.execute(
                    """
                    SELECT artifact_id, version, author_node, content_json, checksum, timestamp
                    FROM artifacts WHERE run_id = ? AND artifact_id = ?
                    ORDER BY version DESC LIMIT 1
                    """,
                    (run_id, norm_key),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT artifact_id, version, author_node, content_json, checksum, timestamp
                    FROM artifacts WHERE run_id = ? AND artifact_id = ? AND version = ?
                    """,
                    (run_id, norm_key, int(version)),
                ).fetchone()
        if row is None:
            return None
        return ArtifactVersion(
            artifact_id=row["artifact_id"],
            version=int(row["version"]),
            author_node=row["author_node"],
            content=json.loads(row["content_json"]),
            checksum=row["checksum"],
            timestamp=row["timestamp"],
        )

    def list_artifacts(self, run_id: str) -> dict[str, list[ArtifactVersion]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT artifact_id, version, author_node, content_json, checksum, timestamp
                FROM artifacts WHERE run_id = ?
                ORDER BY artifact_id, version
                """,
                (run_id,),
            ).fetchall()
        grouped: dict[str, list[ArtifactVersion]] = {}
        for row in rows:
            art = ArtifactVersion(
                artifact_id=row["artifact_id"],
                version=int(row["version"]),
                author_node=row["author_node"],
                content=json.loads(row["content_json"]),
                checksum=row["checksum"],
                timestamp=row["timestamp"],
            )
            grouped.setdefault(art.artifact_id, []).append(art)
        return grouped

    # -------------------------------------------------------- message board
    def post_message(
        self,
        run_id: str,
        sender: str,
        body: str,
        kind: str = "update",
        recipients: list[str] | None = None,
        node_id: str | None = None,
    ) -> BoardMessage:
        msg_kind = kind if kind in VALID_MESSAGE_KINDS else "update"
        extracted = _MENTION_RE.findall(body)
        merged_recipients: list[str] = []
        for item in list(recipients or []) + extracted:
            cleaned = item.lstrip("@").strip()
            if cleaned and cleaned not in merged_recipients:
                merged_recipients.append(cleaned)
        if not merged_recipients:
            merged_recipients = ["all"]
        ts_iso = utc_now_iso()
        with self._write_tx() as conn:
            cur = conn.execute(
                """
                INSERT INTO messages (run_id, sender, recipients_json, kind, body, node_id, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (run_id, sender, json.dumps(merged_recipients), msg_kind, body, node_id, ts_iso),
            )
            msg_id = int(cur.lastrowid)
        return BoardMessage(
            id=msg_id,
            run_id=run_id,
            sender=sender,
            recipients=merged_recipients,
            kind=msg_kind,
            body=body,
            node_id=node_id,
            timestamp=ts_iso,
        )

    def read_messages(
        self,
        run_id: str,
        since_id: int = 0,
        mention: str | None = None,
        kind: str | None = None,
        limit: int = 100,
    ) -> list[BoardMessage]:
        clauses = ["run_id = ?", "id > ?"]
        params: list[Any] = [run_id, int(since_id)]
        if kind:
            clauses.append("kind = ?")
            params.append(kind)
        sql = f"SELECT * FROM messages WHERE {' AND '.join(clauses)} ORDER BY id ASC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        results: list[BoardMessage] = []
        target = mention.lstrip("@").strip() if mention else None
        for r in rows:
            recips = json.loads(r["recipients_json"])
            if target and target not in recips and "all" not in recips:
                continue
            results.append(
                BoardMessage(
                    id=int(r["id"]),
                    run_id=r["run_id"],
                    sender=r["sender"],
                    recipients=recips,
                    kind=r["kind"],
                    body=r["body"],
                    node_id=r["node_id"],
                    timestamp=r["timestamp"],
                )
            )
        return results

    # -------------------------------------------------------------- workers
    def upsert_worker(self, worker: WorkerRecord) -> WorkerRecord:
        worker.updated_at = utc_now_iso()
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO workers (run_id, name, node_id, role, adapter, model, state,
                                     workspace_mode, workspace_path, branch, pid,
                                     tokens_in, tokens_out, duration_ms, current_activity, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, name) DO UPDATE SET
                    node_id = excluded.node_id,
                    role = excluded.role,
                    adapter = excluded.adapter,
                    model = excluded.model,
                    state = excluded.state,
                    workspace_mode = excluded.workspace_mode,
                    workspace_path = excluded.workspace_path,
                    branch = excluded.branch,
                    pid = excluded.pid,
                    tokens_in = excluded.tokens_in,
                    tokens_out = excluded.tokens_out,
                    duration_ms = excluded.duration_ms,
                    current_activity = excluded.current_activity,
                    updated_at = excluded.updated_at
                """,
                (
                    worker.run_id,
                    worker.name,
                    worker.node_id,
                    worker.role,
                    worker.adapter,
                    worker.model,
                    worker.state.value,
                    worker.workspace_mode.value,
                    worker.workspace_path,
                    worker.branch,
                    worker.pid,
                    worker.tokens_in,
                    worker.tokens_out,
                    worker.duration_ms,
                    worker.current_activity,
                    worker.updated_at,
                ),
            )
        return worker

    def update_worker_activity(self, run_id: str, node_id: str, activity: str) -> None:
        now = utc_now_iso()
        with self._write_tx() as conn:
            conn.execute(
                "UPDATE workers SET current_activity = ?, updated_at = ? WHERE run_id = ? AND node_id = ?",
                (activity, now, run_id, node_id),
            )

    def get_worker(self, run_id: str, name: str) -> WorkerRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workers WHERE run_id = ? AND name = ?",
                (run_id, name),
            ).fetchone()
        if row is None:
            return None
        return self._row_to_worker(row)

    def list_workers(self, run_id: str) -> list[WorkerRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM workers WHERE run_id = ? ORDER BY name",
                (run_id,),
            ).fetchall()
        return [self._row_to_worker(r) for r in rows]

    @staticmethod
    def _row_to_worker(row: sqlite3.Row) -> WorkerRecord:
        return WorkerRecord(
            name=row["name"],
            run_id=row["run_id"],
            node_id=row["node_id"],
            role=row["role"],
            adapter=row["adapter"],
            model=row["model"],
            state=WorkerState(row["state"]),
            workspace_mode=WorkspaceMode(row["workspace_mode"]),
            workspace_path=row["workspace_path"],
            branch=row["branch"],
            pid=row["pid"],
            tokens_in=int(row["tokens_in"]),
            tokens_out=int(row["tokens_out"]),
            duration_ms=float(row["duration_ms"]),
            current_activity=str(row["current_activity"] or ""),
            updated_at=row["updated_at"],
        )

    # --------------------------------------------------------------- events
    def append_event(
        self,
        run_id: str,
        event_type: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        ts_iso = utc_now_iso()
        with self._write_tx() as conn:
            cur = conn.execute(
                "INSERT INTO events (run_id, event_type, payload_json, timestamp) VALUES (?, ?, ?, ?)",
                (run_id, event_type, json.dumps(payload, default=str), ts_iso),
            )
            event_id = int(cur.lastrowid)
        return {"id": event_id, "run_id": run_id, "type": event_type, "timestamp": ts_iso, **payload}

    def list_events(self, run_id: str, since_id: int = 0, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, run_id, event_type, payload_json, timestamp FROM events "
                "WHERE run_id = ? AND id > ? ORDER BY id ASC LIMIT ?",
                (run_id, int(since_id), max(1, int(limit))),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            payload = json.loads(r["payload_json"])
            out.append(
                {
                    "id": int(r["id"]),
                    "run_id": r["run_id"],
                    "type": r["event_type"],
                    "timestamp": r["timestamp"],
                    **payload,
                }
            )
        return out

    # --------------------------------------------------------- trace export
    def export_trace_jsonl(self, run_id: str, output_path: str | Path) -> Path:
        """Export run events, messages, artifacts, and final DAG snapshot to JSONL."""
        loaded = self.get_run(run_id)
        if loaded is None:
            raise KeyError(f"Unknown run_id: {run_id}")
        run, dag = loaded
        out_path = Path(output_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        lines: list[dict[str, Any]] = []
        lines.append({"record": "run", **run.to_dict()})
        for ev in self.list_events(run_id, limit=10000):
            lines.append({"record": "event", **ev})
        for msg in self.read_messages(run_id, limit=10000):
            lines.append({"record": "message", **msg.to_dict()})
        for art_id, versions in self.list_artifacts(run_id).items():
            for v in versions:
                lines.append({"record": "artifact", "artifact_id": art_id, **v.to_dict()})
        lines.append({"record": "dag_final", **dag.to_dict()})
        with out_path.open("w", encoding="utf-8") as fh:
            for item in lines:
                fh.write(json.dumps(item, default=str) + "\n")
        return out_path
