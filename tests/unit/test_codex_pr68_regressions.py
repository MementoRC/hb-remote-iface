"""Regression tests for the Codex review of promotion PR #68 (findings 4, 6, 10)."""

from __future__ import annotations

import asyncio
import logging
import threading
from unittest.mock import AsyncMock, MagicMock

import pytest

from remote_iface.gateway.commands import MQTTCommands
from remote_iface.gateway.gateway import MQTTGateway
from remote_iface.gateway.log_handler import MQTTLogHandler
from remote_iface.protocols.app import HummingbotAppProtocol
from remote_iface.protocols.config import BrokerConfig, GatewayConfig
from remote_iface.protocols.messages import MQTTStatusCode, StatusCommandMessage

pytestmark = pytest.mark.unit


def _mock_node_context(healthy: bool) -> MagicMock:
    nc = MagicMock()
    nc.start = AsyncMock()
    nc.stop = AsyncMock()
    nc.is_healthy = MagicMock(return_value=healthy)
    return nc


# ---------------------------------------------------------------------------
# Finding 4: health-triggered restart must not self-cancel and must leave ONE monitor
# ---------------------------------------------------------------------------


async def test_health_restart_leaves_exactly_one_monitor_and_old_one_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "bot"
    config = GatewayConfig(
        namespace="hbot", health_check_interval=0.02, consecutive_failure_threshold=1
    )
    gw = MQTTGateway(app=app, config=config, broker_config=BrokerConfig())
    gw._node_context = _mock_node_context(healthy=False)
    # restart() builds a fresh (healthy) NodeContext.
    monkeypatch.setattr(
        "remote_iface.gateway.gateway._make_node_context",
        lambda *_a, **_k: _mock_node_context(healthy=True),
    )

    await gw.start()
    first_monitor = gw._health_task
    assert first_monitor is not None
    await asyncio.sleep(0.15)

    second_monitor = gw._health_task
    assert second_monitor is not None
    assert second_monitor is not first_monitor
    assert first_monitor.done(), "the old health monitor must exit after handing off"
    alive = [
        t for t in asyncio.all_tasks() if t.get_name() == "mqtt-gateway-health" and not t.done()
    ]
    assert alive == [second_monitor]
    await gw.stop()


# ---------------------------------------------------------------------------
# Finding 6: async-backend status schedules the host status command on its loop
# ---------------------------------------------------------------------------


def test_status_async_backend_schedules_host_status_on_loop() -> None:
    loop = MagicMock()
    app = MagicMock(spec=HummingbotAppProtocol)
    app.ev_loop = loop
    app.status = MagicMock()
    commands = MQTTCommands(app=app)

    result: list[object] = []
    thread = threading.Thread(
        target=lambda: result.append(
            commands._handle_status(StatusCommandMessage.Request(async_backend=True))
        )
    )
    thread.start()
    thread.join(timeout=5.0)

    response = result[0]
    assert response.status == MQTTStatusCode.SUCCESS  # type: ignore[attr-defined]
    loop.call_soon_threadsafe.assert_called_once_with(app.status)


def test_status_async_backend_reports_error_without_host_status_command() -> None:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.ev_loop = MagicMock()
    request = StatusCommandMessage.Request(async_backend=True)
    response = MQTTCommands(app=app)._handle_status(request)
    assert response.status == MQTTStatusCode.ERROR
    assert "status" in response.msg


# ---------------------------------------------------------------------------
# Finding 10: configured logger attachments survive stop() and return on start()
# ---------------------------------------------------------------------------


def _gateway_for_log_handler() -> MagicMock:
    gateway = MagicMock()
    gateway._config = GatewayConfig(namespace="hbot")
    gateway._endpoints = []
    return gateway


def test_log_handler_reattaches_configured_loggers_after_restart() -> None:
    name = "remote_iface.test.codex68.reattach"
    target = logging.getLogger(name)
    gateway = _gateway_for_log_handler()
    handler = MQTTLogHandler()
    try:
        handler.start(gateway)
        handler.attach([name])
        assert handler in target.handlers

        handler.stop(gateway)
        assert handler not in target.handlers
        assert handler._attached == set()

        handler.start(gateway)
        assert handler in target.handlers
        assert target.handlers.count(handler) == 1
    finally:
        handler.stop(gateway)


def test_log_handler_reattaches_root_flag_after_restart() -> None:
    root = logging.getLogger()
    gateway = _gateway_for_log_handler()
    handler = MQTTLogHandler()
    handler._attach_root = False
    try:
        handler.start(gateway)
        handler.attach([""])  # patch_loggers(root=True) passes "" for the root logger
        handler.stop(gateway)
        assert handler not in root.handlers
        handler.start(gateway)
        assert handler in root.handlers
    finally:
        handler.stop(gateway)
