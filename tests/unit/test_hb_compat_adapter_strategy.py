"""HummingbotAppAdapter.strategy resolution: upstream keeps it on trading_core."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from remote_iface.hb_compat import HummingbotAppAdapter

pytestmark = pytest.mark.unit


def test_strategy_resolved_from_trading_core() -> None:
    strategy = object()
    app = SimpleNamespace(trading_core=SimpleNamespace(strategy=strategy))
    assert not hasattr(app, "strategy")
    assert HummingbotAppAdapter(app).strategy is strategy


def test_strategy_legacy_app_without_trading_core() -> None:
    strategy = object()
    app = SimpleNamespace(strategy=strategy)
    assert HummingbotAppAdapter(app).strategy is strategy


def test_strategy_partial_core_falls_back_to_app() -> None:
    strategy = object()
    app = SimpleNamespace(trading_core=SimpleNamespace(), strategy=strategy)
    assert HummingbotAppAdapter(app).strategy is strategy


def test_strategy_core_wins_when_both_set() -> None:
    core_strategy = object()
    app = SimpleNamespace(trading_core=SimpleNamespace(strategy=core_strategy), strategy=object())
    assert HummingbotAppAdapter(app).strategy is core_strategy


def test_strategy_core_explicit_none_wins_over_app() -> None:
    app = SimpleNamespace(trading_core=SimpleNamespace(strategy=None), strategy=object())
    assert HummingbotAppAdapter(app).strategy is None


def test_strategy_none_on_trading_core_returns_none() -> None:
    app = SimpleNamespace(trading_core=SimpleNamespace(strategy=None))
    assert HummingbotAppAdapter(app).strategy is None
