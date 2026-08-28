"""Hard token/cost ceiling for a job.

A runaway agent loop is the classic way to burn a hackathon's cloud credits in
an afternoon. Every model call is metered here and the job is halted the moment
the ceiling is crossed, rather than relying on the model to behave.
"""
from __future__ import annotations

import threading


class BudgetExceeded(RuntimeError):
    def __init__(self, used: int, limit: int) -> None:
        super().__init__(f"token budget exhausted: {used:,} / {limit:,}")
        self.used = used
        self.limit = limit


class TokenBudget:
    def __init__(self, limit: int, cost_per_mtok: float = 0.90) -> None:
        self.limit = limit
        self.cost_per_mtok = cost_per_mtok
        self._used = 0
        self._calls = 0
        self._lock = threading.Lock()

    @property
    def used(self) -> int:
        return self._used

    @property
    def calls(self) -> int:
        return self._calls

    @property
    def remaining(self) -> int:
        return max(0, self.limit - self._used)

    @property
    def cost_usd(self) -> float:
        return round(self._used / 1_000_000 * self.cost_per_mtok, 6)

    def check(self) -> None:
        """Raise before issuing a call we cannot afford."""
        if self._used >= self.limit:
            raise BudgetExceeded(self._used, self.limit)

    def charge(self, tokens: int) -> None:
        with self._lock:
            self._used += max(0, tokens)
            self._calls += 1

    def snapshot(self) -> dict[str, float | int]:
        return {
            "tokens_used": self._used,
            "token_limit": self.limit,
            "calls": self._calls,
            "cost_usd": self.cost_usd,
        }
