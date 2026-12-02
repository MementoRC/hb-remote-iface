"""hb_compat components: upstream topics, request models, immediate use, external events."""

from __future__ import annotations

import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

import remote_iface.hb_compat as hb
from remote_iface.external.listeners import ETopicListener as CoreETopicListener
from remote_iface.hb_compat import messages as m
from remote_iface.hb_compat.external_dispatch import ExternalEventDispatcher
from remote_iface.protocols.app import HummingbotAppProtocol
from remote_iface.protocols.config import GatewayConfig

pytestmark = pytest.mark.unit


def _gateway() -> hb.MQTTGateway:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "bot1"
    app.ev_loop = None
    gw = hb.MQTTGateway(app, config=GatewayConfig(namespace="hb"))
    nc = MagicMock()
    nc.start = AsyncMock()
    nc.stop = AsyncMock()
    nc.is_healthy = MagicMock(return_value=True)
    gw.gateway._node_context = nc
    return gw


def _topics(mock: MagicMock, key: str) -> list[str]:
    return [c.kwargs[key] for c in mock.call_args_list]


async def test_components_use_bot_prefixed_upstream_topics() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    nc.create_publisher.reset_mock()
    nc.create_rpc.reset_mock()
    app = gw._hb_app
    hb.MQTTNotifier(app, gw).stop()  # constructed while running: started at once
    status = hb.MQTTStatusUpdates(app, gw)
    status.stop()
    forwarder = hb.MQTTMarketEventForwarder(app, gw)
    assert nc.create_publisher.call_count == 2  # forwarder does not start by itself
    forwarder.start()
    hb.MQTTLogHandler(app, gw).stop()
    commands = hb.MQTTCommands(app, gw)
    assert _topics(nc.create_publisher, "topic") == [
        "hb/bot1/notify",
        "hb/bot1/status_updates",
        "hb/bot1/events",
        "hb/bot1/log",
    ]
    assert sorted(_topics(nc.create_rpc, "rpc_name")) == sorted(
        f"hb/bot1{suffix}"
        for suffix in (
            "/start",
            "/stop",
            "/config",
            "/import",
            "/status",
            "/history",
            "/balance/limit",
            "/balance/paper",
        )
    )
    commands.stop()
    await gw.gateway.stop()


async def test_commands_decode_into_compat_request_models() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    nc.create_rpc.reset_mock()
    hb.MQTTCommands(gw._hb_app, gw)
    types = {c.kwargs["rpc_name"]: c.kwargs["msg_type"] for c in nc.create_rpc.call_args_list}
    assert types["hb/bot1/start"] is m.StartCommandMessage.Request
    assert types["hb/bot1/import"] is m.ImportCommandMessage.Request
    # Upstream default: an empty start request is async, not a blocking start_check().
    assert types["hb/bot1/start"].model_validate({}).async_backend is True
    with pytest.raises(ValueError, match="strategy"):
        types["hb/bot1/import"].model_validate({})
    await gw.gateway.stop()


async def test_commands_handler_runs_with_compat_request() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    nc.create_rpc.reset_mock()
    hb.MQTTCommands(gw._hb_app, gw)
    calls = {c.kwargs["rpc_name"]: c.kwargs for c in nc.create_rpc.call_args_list}
    start = calls["hb/bot1/start"]
    response = start["on_request"](start["msg_type"].model_validate({}))
    assert response.status == m.MQTT_STATUS_CODE.SUCCESS
    gw._hb_app.start.assert_called_once()  # async path (upstream default), not start_check
    await gw.gateway.stop()


async def test_notifier_and_log_handler_usable_right_after_construction() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    publisher = nc.create_publisher.return_value
    notifier = hb.MQTTNotifier(gw._hb_app, gw)
    notifier.add_msg_to_queue("hello")
    assert publisher.publish.call_count == 1
    handler = hb.MQTTLogHandler(gw._hb_app, gw)
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
    before = publisher.publish.call_count
    handler.emit(record)
    assert publisher.publish.call_count == before + 1
    await gw.gateway.stop()


async def test_start_is_idempotent_and_restartable() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    nc.create_publisher.reset_mock()
    notifier = hb.MQTTNotifier(gw._hb_app, gw)
    notifier.start()
    notifier.start()
    assert nc.create_publisher.call_count == 1
    notifier.stop()
    notifier.start()
    assert nc.create_publisher.call_count == 2
    await gw.gateway.stop()


def test_no_autostart_while_gateway_stopped() -> None:
    gw = _gateway()
    hb.MQTTNotifier(gw._hb_app, gw)
    gw.gateway._node_context.create_publisher.assert_not_called()


async def test_status_updates_add_msg_to_queue() -> None:
    gw = _gateway()
    await gw.gateway.start()
    publisher = gw.gateway._node_context.create_publisher.return_value
    status = hb.MQTTStatusUpdates(gw._hb_app, gw)
    status.add_msg_to_queue("up")
    status.add_msg_to_queue("down", msg_type="availability")
    payloads = [c.args[0] for c in publisher.publish.call_args_list[-2:]]
    assert [(p.msg, p.type) for p in payloads] == [("up", "hbapp"), ("down", "availability")]
    await gw.gateway.stop()


def _external(gw: hb.MQTTGateway) -> tuple[Any, Any]:
    nc = gw.gateway._node_context
    kwargs = nc.create_subscriber.call_args.kwargs
    return kwargs, nc.create_subscriber.return_value


async def test_external_events_subscribe_bot_prefixed_and_dispatch() -> None:
    gw = _gateway()
    await gw.gateway.start()
    kwargs, subscriber = _external(gw)
    assert kwargs["topic"] == "hb/bot1/external/event/#"
    assert kwargs["msg_type"] is m.ExternalEventMessage

    named, other, everything = MagicMock(), MagicMock(), MagicMock()
    gw.add_external_event_listener("order.filled", named)
    gw.add_external_event_listener("other", other)
    gw.add_external_event_listener("*", everything)
    subscriber.last_topic = "hb/bot1/external/event/order/filled"
    msg = m.ExternalEventMessage(data={"a": 1})
    kwargs["on_message"](msg)
    named.assert_called_once_with(msg, "order.filled")
    everything.assert_called_once_with(msg, "order.filled")
    other.assert_not_called()

    gw.remove_external_event_listener("order.filled", named)
    gw.remove_external_event_listener("*", everything)
    kwargs["on_message"](msg)
    named.assert_called_once()
    everything.assert_called_once()
    await gw.gateway.stop()


async def test_external_listener_exception_does_not_block_others() -> None:
    gw = _gateway()
    await gw.gateway.start()
    kwargs, subscriber = _external(gw)
    subscriber.last_topic = "hb/bot1/external/event/e"
    good = MagicMock()
    gw.add_external_event_listener("e", MagicMock(side_effect=RuntimeError("x")))
    gw.add_external_event_listener("e", good)
    kwargs["on_message"](m.ExternalEventMessage())
    good.assert_called_once()
    await gw.gateway.stop()


def test_external_listener_api_requires_enabled_component() -> None:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "bot1"
    app.ev_loop = None
    gw = hb.MQTTGateway(app, config=GatewayConfig(enable_external_events=False))
    with pytest.raises(RuntimeError, match="external events are disabled"):
        gw.add_external_event_listener("e", MagicMock())


def test_event_name_from_topic() -> None:
    assert ExternalEventDispatcher.event_name_from_topic("a/b/external/event/x/y") == "x.y"
    assert ExternalEventDispatcher.event_name_from_topic("a/b/external/other") is None


async def test_component_external_events_shares_dispatcher() -> None:
    gw = _gateway()
    component = hb.MQTTExternalEvents(gw._hb_app, gw)  # gateway stopped: not started yet
    assert isinstance(component, ExternalEventDispatcher)
    await gw.gateway.start()
    nc = gw.gateway._node_context
    nc.create_subscriber.reset_mock()
    component.start()
    component.start()
    assert nc.create_subscriber.call_count == 1
    await gw.gateway.stop()


def test_topic_listener_reports_matched_subtopic() -> None:
    gateway = MagicMock()
    gateway.topic_for.return_value = "signals/#"
    seen: list[tuple[Any, str]] = []
    listener = CoreETopicListener(gateway, "signals/#", lambda p, t: seen.append((p, t)), False)
    sub = gateway._node_context.create_subscriber.return_value
    sub.last_topic = "signals/buy"
    listener._dispatch({"a": 1})
    assert seen == [({"a": 1}, "signals/buy")]
    sub.last_topic = None
    listener._dispatch({"a": 2})
    assert seen[-1] == ({"a": 2}, "signals/#")
