"""Unit tests for the drop-in hb_compat MQTTGateway (in-tree API shape)."""

from __future__ import annotations

import asyncio
import enum
import logging
import sys
import types
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway
from remote_iface.gateway.log_handler import MQTTLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder
from remote_iface.hb_compat import MQTTGateway
from remote_iface.protocols.app import HummingbotAppProtocol
from remote_iface.protocols.config import GatewayConfig

pytestmark = pytest.mark.unit

_LOGGER_NAME = "remote_iface.test.compat_gateway"


def _make_app(loop: asyncio.AbstractEventLoop | None = None) -> MagicMock:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "test-bot"
    app.ev_loop = loop
    return app


def _mock_node_context(healthy: bool = True) -> MagicMock:
    nc = MagicMock()
    nc.start = AsyncMock()
    nc.stop = AsyncMock()
    nc.is_healthy = MagicMock(return_value=healthy)
    return nc


def _make_compat(
    loop: asyncio.AbstractEventLoop | None = None,
    config: GatewayConfig | None = None,
    healthy: bool = True,
) -> tuple[MQTTGateway, MagicMock]:
    app = _make_app(loop)
    gw = MQTTGateway(app, config=config)
    gw.gateway._node_context = _mock_node_context(healthy)
    return gw, app


def test_construct_with_app_only() -> None:
    gw = MQTTGateway(_make_app())
    assert isinstance(gw.gateway, CoreMQTTGateway)
    assert gw.gateway.is_running() is False


def test_compat_class_distinct_from_core() -> None:
    assert MQTTGateway is not CoreMQTTGateway


# ---------------------------------------------------------------------------
# main() singleton accessor (in-tree contract)
# ---------------------------------------------------------------------------


def test_main_is_none_before_any_construction() -> None:
    assert MQTTGateway.main() is None


def test_main_returns_last_constructed_gateway() -> None:
    first = MQTTGateway(_make_app())
    assert MQTTGateway.main() is first
    second = MQTTGateway(_make_app())
    assert MQTTGateway.main() is second


async def test_main_survives_stop() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    await gw.gateway.start()
    gw.stop()
    await gw._stop_task
    assert MQTTGateway.main() is gw


# ---------------------------------------------------------------------------
# health
# ---------------------------------------------------------------------------


async def test_health_lifecycle() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    assert gw.health is False
    await gw.gateway.start()
    assert gw.health is True
    await gw.gateway.stop()
    assert gw.health is False


async def test_health_false_when_transport_unhealthy() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop(), healthy=False)
    await gw.gateway.start()
    try:
        assert gw.health is False
    finally:
        await gw.gateway.stop()


# ---------------------------------------------------------------------------
# start / stop
# ---------------------------------------------------------------------------


async def test_start_in_running_loop_returns_immediately() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    assert gw.start() is None
    assert gw.gateway.is_running() is False
    await asyncio.sleep(0.01)
    assert gw.gateway.is_running() is True
    await gw.gateway.stop()


async def test_stop_in_running_loop() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    gw.start()
    await asyncio.sleep(0.01)
    assert gw.stop() is None
    await asyncio.sleep(0.01)
    assert gw.gateway.is_running() is False


async def test_stop_awaits_pending_start_then_stops() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    gw.start()
    gw.stop()
    assert gw._stop_task is not None
    await gw._stop_task
    assert gw.gateway.is_running() is False
    gw.gateway._node_context.start.assert_awaited_once()
    gw.gateway._node_context.stop.assert_awaited_once()


async def test_loop_falls_back_to_running_loop() -> None:
    gw, _ = _make_compat(None)
    gw.start()
    await asyncio.sleep(0.01)
    assert gw.gateway.is_running() is True
    await gw.gateway.stop()


def test_loop_raises_without_any_loop() -> None:
    gw, _ = _make_compat(None)
    with pytest.raises(RuntimeError, match="event loop"):
        gw.start()


def test_start_and_stop_with_non_running_loop() -> None:
    loop = asyncio.new_event_loop()
    try:
        gw, _ = _make_compat(loop)
        gw.start()
        assert gw.gateway.is_running() is True
        gw.stop()
        assert gw.gateway.is_running() is False
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# patch_loggers
# ---------------------------------------------------------------------------


async def test_patch_loggers_idempotent_and_removed_on_stop() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    await gw.gateway.start()
    target = logging.getLogger(_LOGGER_NAME)
    try:
        gw.patch_loggers([_LOGGER_NAME])
        gw.patch_loggers([_LOGGER_NAME])
        handlers = [h for h in target.handlers if isinstance(h, MQTTLogHandler)]
        assert len(handlers) == 1
    finally:
        await gw.gateway.stop()
    assert not any(isinstance(h, MQTTLogHandler) for h in target.handlers)


async def test_patch_loggers_noop_when_log_handler_disabled() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop(), config=GatewayConfig(enable_log_handler=False))
    await gw.gateway.start()
    try:
        gw.patch_loggers([_LOGGER_NAME])
        target = logging.getLogger(_LOGGER_NAME)
        assert not any(isinstance(h, MQTTLogHandler) for h in target.handlers)
    finally:
        await gw.gateway.stop()


# ---------------------------------------------------------------------------
# start_market_events_fw
# ---------------------------------------------------------------------------


class _FakeMarketEvent(enum.Enum):
    BuyOrderCreated = 200
    BuyOrderCompleted = 102
    SellOrderCreated = 201
    SellOrderCompleted = 103
    OrderFilled = 107
    OrderFailure = 198
    OrderCancelled = 106
    OrderExpired = 108
    FundingPaymentCompleted = 202
    RangePositionLiquidityAdded = 300
    RangePositionLiquidityRemoved = 301
    RangePositionUpdateFailure = 303


class _FakeMarket:
    """Host connector stand-in: records PubSub-style add/remove_listener calls."""

    def __init__(self) -> None:
        self.listeners: list[tuple[object, object]] = []

    def add_listener(self, tag: object, listener: object) -> None:
        self.listeners.append((tag, listener))

    def remove_listener(self, tag: object, listener: object) -> None:
        self.listeners.remove((tag, listener))


@pytest.fixture
def host_events(monkeypatch: pytest.MonkeyPatch) -> None:
    """Expose a host ``MarketEvent`` enum the way a running host does (``sys.modules``)."""
    module = types.ModuleType("hummingbot.core.event.events")
    module.MarketEvent = _FakeMarketEvent  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "hummingbot.core.event.events", module)


async def test_start_market_events_fw_listens_on_host_markets_once(host_events: None) -> None:
    gw, app = _make_compat(asyncio.get_running_loop())
    market = _FakeMarket()
    app.markets = {"binance": market}
    await gw.gateway.start()
    try:
        gw.start_market_events_fw()
        gw.start_market_events_fw()
        assert {tag for tag, _ in market.listeners} == set(_FakeMarketEvent)
        assert len(market.listeners) == len(_FakeMarketEvent)
        # The adapter's private list is never used: market events cannot reach it.
        assert gw.gateway.app._market_event_callbacks == []
    finally:
        await gw.gateway.stop()
    assert market.listeners == []


async def test_market_event_is_published_in_upstream_shape(host_events: None) -> None:
    gw, app = _make_compat(asyncio.get_running_loop())
    market = _FakeMarket()
    app.markets = {"binance": market}
    await gw.gateway.start()
    try:
        gw.start_market_events_fw()
        forwarder = gw.gateway.get_component(MQTTMarketEventForwarder)
        assert forwarder is not None
        forwarder._publisher = MagicMock()
        _tag, listener = next(
            (t, listener) for t, listener in market.listeners if t is _FakeMarketEvent.OrderFilled
        )
        listener.current_event_tag = _FakeMarketEvent.OrderFilled.value  # type: ignore[attr-defined]
        listener({"timestamp": 12.7, "price": Decimal("1.5"), "order_id": "o1"})  # type: ignore[operator]
        message = forwarder._publisher.publish.call_args.args[0]
        assert (message.timestamp, message.type) == (12, "OrderFilled")
        assert message.data == {"price": 1.5, "order_id": "o1"}
    finally:
        await gw.gateway.stop()


async def test_start_market_events_fw_noop_when_events_disabled() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop(), config=GatewayConfig(enable_events=False))
    await gw.gateway.start()
    try:
        gw.start_market_events_fw()
        assert gw.gateway.app._market_event_callbacks == []
    finally:
        await gw.gateway.stop()


async def test_get_component_lookup() -> None:
    gw, _ = _make_compat(asyncio.get_running_loop())
    assert isinstance(gw.gateway.get_component(MQTTMarketEventForwarder), MQTTMarketEventForwarder)
    assert gw.gateway.get_component(int) is None
