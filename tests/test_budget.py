from __future__ import annotations

import pytest

from sentinel.budget import BudgetExceeded, TokenBudget


def test_budget_accumulates_and_costs():
    b = TokenBudget(1000, cost_per_mtok=2.0)
    b.charge(250_000)
    assert b.used == 250_000
    assert b.calls == 1
    assert b.cost_usd == pytest.approx(0.5)


def test_check_raises_once_limit_is_crossed():
    b = TokenBudget(100)
    b.check()          # under budget: fine
    b.charge(150)
    with pytest.raises(BudgetExceeded):
        b.check()


def test_remaining_never_negative():
    b = TokenBudget(100)
    b.charge(500)
    assert b.remaining == 0
