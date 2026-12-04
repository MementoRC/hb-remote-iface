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


def test_strategy_none_on_trading_core_returns_none() -> None:
    app = SimpleNamespace(trading_core=SimpleNamespace(strategy=None))
    assert HummingbotAppAdapter(app).strategy is None
