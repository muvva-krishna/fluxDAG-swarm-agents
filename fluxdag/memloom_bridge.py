"""Optional bridge to MemLoomEngine with a zero-dependency in-memory fallback."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any


class MemLoomBridge:
    """Connects FluxDAG to MemLoomEngine when available, or falls back cleanly."""

    def __init__(
        self,
        storage_path: str | None = None,
        memloom_root: str | Path | None = None,
        use_memloom: bool = True,
    ) -> None:
        self.storage_path = storage_path
        self._engine: Any | None = None
        self._mode: str = "fallback"
        self._fallback_history: list[dict[str, str]] = []
        self._active_topic: str = "General"

        if use_memloom:
            self._try_connect(memloom_root)

    def _try_connect(self, memloom_root: str | Path | None = None) -> None:
        """Attempt to import and initialize MemLoomEngine without failing on missing deps."""
        candidates: list[Path] = []
        if memloom_root is not None:
            candidates.append(Path(memloom_root))
        else:
            # Default sibling path: <workspace>/MemLoom relative to FluxDAG/fluxdag/memloom_bridge.py
            candidates.append(Path(__file__).resolve().parents[2] / "MemLoom")

        for candidate in candidates:
            if candidate.exists():
                candidate_str = str(candidate)
                if candidate_str not in sys.path:
                    sys.path.insert(0, candidate_str)

        try:
            from agentic_memory.engine import MemLoomEngine  # type: ignore

            self._engine = MemLoomEngine(
                storage_path=self.storage_path,
                llm_backend="mock",
                auto_load=bool(self.storage_path),
            )
            self._mode = "memloom"
        except Exception:
            self._engine = None
            self._mode = "fallback"

    @property
    def is_connected(self) -> bool:
        """Return True if backed by a live MemLoomEngine instance."""
        return self._engine is not None

    @property
    def mode(self) -> str:
        """Return 'memloom' or 'fallback'."""
        return self._mode

    def ingest_goal(
        self,
        goal: str,
        reply: str = "",
        topic_hint: str | None = None,
    ) -> dict[str, Any]:
        """Ingest a goal (and optional outcome reply) into active context memory."""
        if self._engine is not None:
            telemetry = self._engine.ingest_turn(
                user_prompt=goal,
                assistant_reply=reply,
                topic_hint=topic_hint,
            )
            return {
                "mode": "memloom",
                "telemetry": telemetry,
            }

        self._active_topic = topic_hint or self._derive_topic(goal)
        self._fallback_history.append(
            {
                "role": "user",
                "content": goal,
            }
        )
        if reply:
            self._fallback_history.append(
                {
                    "role": "assistant",
                    "content": reply,
                }
            )
        return {
            "mode": "fallback",
            "topic_title": self._active_topic,
            "turns": len(self._fallback_history),
        }

    def get_active_context(self, query: str | None = None) -> dict[str, Any]:
        """Return the current active context messages and metadata."""
        if self._engine is not None:
            ctx = dict(self._engine.get_active_context(query=query))
            ctx["mode"] = "memloom"
            return ctx

        recent = self._fallback_history[-6:]
        return {
            "mode": "fallback",
            "active_page_id": "fallback-page-1",
            "topic_title": self._active_topic,
            "messages": list(recent),
            "telemetry": {
                "turns": len(self._fallback_history),
                "active_messages": len(recent),
            },
        }

    @staticmethod
    def _derive_topic(goal: str) -> str:
        words = [w for w in goal.strip().split() if w]
        if not words:
            return "General"
        return " ".join(words[:6])
