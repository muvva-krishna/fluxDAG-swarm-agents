"""Thin compatibility wrapper around SwarmEngine for v0.1 callers."""

from __future__ import annotations

from typing import Any

from fluxdag.adapters import MockAdapter
from fluxdag.engine import RunResult, SwarmEngine
from fluxdag.router import ComplexityRouter

__all__ = ["FluxScheduler", "MockSwarmLLM", "RunResult"]


class MockSwarmLLM(MockAdapter):
    """Backwards-compatible alias for MockAdapter."""


class FluxScheduler:
    """Backwards-compatible synchronous/async wrapper over SwarmEngine."""

    def __init__(
        self,
        router: ComplexityRouter | None = None,
        max_concurrency: int = 2,
        db_path: str = ":memory:",
    ) -> None:
        self.engine = SwarmEngine(db_path=db_path, router=router)
        self.max_concurrency = max_concurrency

    async def run(self, goal: str, simulate_failure: bool = False) -> RunResult:
        return await self.engine.run_autonomous(
            goal=goal,
            adapter="mock",
            max_concurrency=self.max_concurrency,
            simulate_failure=simulate_failure,
        )

    def run_sync(self, goal: str, simulate_failure: bool = False) -> RunResult:
        return self.engine.run_autonomous_sync(
            goal=goal,
            adapter="mock",
            max_concurrency=self.max_concurrency,
            simulate_failure=simulate_failure,
        )

    def snapshot(self) -> dict[str, Any]:
        return self.engine.snapshot()
