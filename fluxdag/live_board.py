"""Stdlib HTTP Live Mission Control server with SSE push and Streamable HTTP /mcp."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import queue
import threading
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

from fluxdag.engine import SwarmEngine
from fluxdag.installer import TARGETS, render_config
from fluxdag.mcp_server import handle_http_mcp_request

_UI_PATH = Path(__file__).resolve().parent / "board_ui.html"


def _load_ui_html() -> bytes:
    if _UI_PATH.exists():
        return _UI_PATH.read_bytes()
    return b"<html><body><h1>FluxDAG v2.0</h1><p>board_ui.html missing</p></body></html>"


class FluxDAGHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer with a stop_event so SSE streams terminate immediately on shutdown."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: type[BaseHTTPRequestHandler],
        engine: SwarmEngine,
    ) -> None:
        self.engine = engine
        self.stop_event = threading.Event()
        self.last_mcp_seen_ts: float | None = None
        self.last_mcp_method: str = ""
        super().__init__(server_address, handler_cls)

    def shutdown(self) -> None:
        self.stop_event.set()
        super().shutdown()


def make_handler() -> type[BaseHTTPRequestHandler]:
    ui_bytes = _load_ui_html()

    class Handler(BaseHTTPRequestHandler):
        server: FluxDAGHTTPServer

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, code: int, payload: Any) -> None:
            raw = json.dumps(payload, default=str).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length", "0") or "0")
            return self.rfile.read(length) if length > 0 else b""

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            run_id = qs.get("run_id", [None])[0] or None

            if parsed.path in ("/", "/index.html"):
                fresh_ui = _load_ui_html()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(fresh_ui)))
                self.end_headers()
                self.wfile.write(fresh_ui)
                return

            if parsed.path == "/health":
                self._send_json(200, {"status": "ok", "version": "2.0.0"})
                return

            if parsed.path == "/api/runs":
                self._send_json(200, {"runs": [r.to_dict() for r in self.server.engine.store.list_runs()]})
                return

            if parsed.path == "/api/state":
                snap = self.server.engine.snapshot(run_id=run_id)
                port = self.server.server_address[1]
                snap["default_workspace"] = str(Path.cwd().resolve())
                last_seen = self.server.last_mcp_seen_ts
                snap["mcp_client"] = {
                    "connected_recently": bool(last_seen and (time.time() - last_seen) < 600),
                    "last_seen_ts": last_seen,
                    "last_method": self.server.last_mcp_method,
                    "endpoint": f"http://127.0.0.1:{port}/mcp",
                }
                self._send_json(200, snap)
                return

            if parsed.path == "/api/install-snippets":
                port = self.server.server_address[1]
                http_url = f"http://127.0.0.1:{port}/mcp"
                snippets = {
                    t: {
                        "http": render_config(t, http_url=http_url),
                        "stdio": render_config(t, http_url=None),
                    }
                    for t in TARGETS
                }
                self._send_json(200, {"http_url": http_url, "targets": snippets})
                return

            if parsed.path == "/api/worktree/diff":
                node_id = qs.get("node_id", [""])[0].strip()
                if not node_id:
                    self._send_json(400, {"error": "Missing 'node_id'"})
                    return
                try:
                    self._send_json(200, self.server.engine.diff_worktree(node_id=node_id, run_id=run_id))
                except Exception as exc:
                    self._send_json(400, {"error": f"{type(exc).__name__}: {exc}"})
                return

            if parsed.path == "/api/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                ev_q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)

                def _cb(event: dict[str, Any]) -> None:
                    try:
                        ev_q.put_nowait(event)
                    except queue.Full:
                        pass

                self.server.engine.subscribe(_cb)
                try:
                    hello = json.dumps({"type": "connected"})
                    self.wfile.write(f"data: {hello}\n\n".encode("utf-8"))
                    self.wfile.flush()
                    while not self.server.stop_event.is_set():
                        try:
                            ev = ev_q.get(timeout=0.25)
                            data = json.dumps(ev, default=str)
                            self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    self.server.engine.unsubscribe(_cb)
                return

            self._send_json(404, {"error": f"Not found: {parsed.path}"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            raw = self._read_body()

            if parsed.path == "/mcp":
                self.server.last_mcp_seen_ts = time.time()
                try:
                    _peek = json.loads(raw.decode("utf-8")) if raw else {}
                    if isinstance(_peek, dict):
                        self.server.last_mcp_method = str(_peek.get("method", ""))
                    elif isinstance(_peek, list) and _peek and isinstance(_peek[0], dict):
                        self.server.last_mcp_method = str(_peek[0].get("method", "batch"))
                except Exception:
                    pass
                code, resp = handle_http_mcp_request(self.server.engine, raw)
                if resp is None:
                    self.send_response(code)
                    self.end_headers()
                    return
                self._send_json(code, resp)
                return

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._send_json(400, {"error": f"Invalid JSON: {exc}"})
                return

            try:
                if parsed.path == "/api/swarms":
                    goal = str(body.get("goal", "")).strip()
                    if not goal:
                        self._send_json(400, {"error": "Missing 'goal'"})
                        return
                    mode = str(body.get("mode", "autonomous"))
                    adapter = str(body.get("adapter", "mock"))
                    isolation = str(body.get("isolation", "inherit"))
                    workspace_root = body.get("workspace_root")
                    simulate_failure = bool(body.get("simulate_failure", False))
                    async_run = bool(body.get("async_run", False))
                    step_delay_s = max(0.0, min(5.0, float(body.get("step_delay_s", 0.0))))

                    if mode == "host_swarm" or adapter == "host_swarm":
                        res = self.server.engine.create_swarm(
                            goal=goal,
                            title=body.get("title"),
                            workspace_root=workspace_root,
                            isolation=isolation,
                            mode="host_swarm",
                        )
                    elif async_run:
                        created = self.server.engine.create_swarm(
                            goal=goal,
                            title=body.get("title"),
                            workspace_root=workspace_root,
                            isolation=isolation,
                            default_adapter=adapter,
                            mode="autonomous",
                        )
                        run_id = str(created["run_id"])

                        def _bg_run() -> None:
                            try:
                                self.server.engine.run_autonomous_sync(
                                    goal=goal,
                                    adapter=adapter,
                                    workspace_root=workspace_root,
                                    isolation=isolation,
                                    simulate_failure=simulate_failure,
                                    step_delay_s=step_delay_s,
                                    existing_run_id=run_id,
                                )
                            except Exception as exc:
                                self.server.engine._emit(run_id, "run_error", {"error": str(exc)})

                        threading.Thread(target=_bg_run, daemon=True).start()
                        res = {"run_id": run_id, "status": "running", **created}
                    else:
                        res = self.server.engine.run_autonomous_sync(
                            goal=goal,
                            adapter=adapter,
                            workspace_root=workspace_root,
                            isolation=isolation,
                            simulate_failure=simulate_failure,
                            step_delay_s=step_delay_s,
                        ).to_dict()
                    self._send_json(200, res)
                    return

                if parsed.path == "/api/board/post":
                    msg = self.server.engine.post_message(
                        sender=str(body.get("sender", "human")),
                        body=str(body.get("body", "")),
                        kind=str(body.get("kind", "update")),
                        recipients=body.get("recipients"),
                        node_id=body.get("node_id"),
                        run_id=body.get("run_id"),
                    )
                    self._send_json(200, msg.to_dict())
                    return

                if parsed.path == "/api/worktree/land":
                    res = self.server.engine.land_worktree(
                        node_id=str(body["node_id"]),
                        run_id=body.get("run_id"),
                    )
                    self._send_json(200, res)
                    return

                if parsed.path == "/api/worker/kill":
                    res = self.server.engine.kill_worker(
                        name=str(body["target"]),
                        cleanup_worktree=bool(body.get("cleanup_worktree", True)),
                        run_id=body.get("run_id"),
                    )
                    self._send_json(200, res)
                    return

                if parsed.path == "/api/reset":
                    self._send_json(200, self.server.engine.reset_all())
                    return

                self._send_json(404, {"error": f"Not found: {parsed.path}"})
            except Exception as exc:
                self._send_json(400, {"error": f"{type(exc).__name__}: {exc}"})

    return Handler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8765,
    engine: SwarmEngine | None = None,
    db_path: str | Path | None = None,
) -> FluxDAGHTTPServer:
    eng = engine or SwarmEngine(db_path=db_path)
    return FluxDAGHTTPServer((host, port), make_handler(), eng)


def serve_live_board(
    host: str = "127.0.0.1",
    port: int = 8765,
    db_path: str | Path | None = None,
) -> None:
    server = create_server(host=host, port=port, db_path=db_path)
    print(f"FluxDAG v2.0 Mission Control: http://{host}:{port}")
    print(f"Streamable HTTP MCP endpoint: http://{host}:{port}/mcp")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
        server.server_close()
