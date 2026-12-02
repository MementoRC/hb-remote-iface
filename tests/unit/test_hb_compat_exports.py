"""hb_compat exports the upstream ``mqtt`` module names; facade and component shapes."""

from __future__ import annotations

import inspect
from unittest.mock import AsyncMock, MagicMock

import pytest

import remote_iface.hb_compat as hb
from remote_iface.gateway import commands as core_commands
from remote_iface.hb_compat import MQTTGateway
from remote_iface.hb_compat.messages import ExternalEventMessage
from remote_iface.protocols.app import HummingbotAppProtocol
from remote_iface.protocols.config import GatewayConfig

pytestmark = pytest.mark.unit

UPSTREAM_MQTT_NAMES = [
    "EMTopicPublisher",
    "ETopicPublisher",
    "ETopicListener",
    "ExternalTopicFactory",
    "ExternalEventFactory",
    "ETopicListenerFactory",
    "ETopicQueueFactory",
    "EEventQueueFactory",
    "EEventListenerFactory",
    "TopicSpecs",
    "CommandTopicSpecs",
    "MQTTCommands",
    "MQTTNotifier",
    "MQTTStatusUpdates",
    "MQTTLogHandler",
    "MQTTExternalEvents",
    "MQTTMarketEventForwarder",
    "MQTTGateway",
]


UPSTREAM_MESSAGE_NAMES = [
    "MQTT_STATUS_CODE",
    "PubSubMessage",
    "RPCMessage",
    "NotifyMessage",
    "StatusUpdateMessage",
    "InternalEventMessage",
    "LogMessage",
    "ExternalEventMessage",
    "StartCommandMessage",
    "StopCommandMessage",
    "ConfigCommandMessage",
    "ImportCommandMessage",
    "StatusCommandMessage",
    "HistoryCommandMessage",
    "BalanceLimitCommandMessage",
    "BalancePaperCommandMessage",
]


@pytest.mark.parametrize("name", UPSTREAM_MQTT_NAMES + UPSTREAM_MESSAGE_NAMES)
def test_upstream_name_exported(name: str) -> None:
    assert hasattr(hb, name)
    assert name in hb.__all__


@pytest.mark.parametrize("name", UPSTREAM_MESSAGE_NAMES)
def test_message_names_are_the_messages_module_objects(name: str) -> None:
    from remote_iface.hb_compat import messages

    assert getattr(hb, name) is getattr(messages, name)


def _app() -> MagicMock:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "bot1"
    app.ev_loop = None
    return app


def _gateway() -> MQTTGateway:
    gw = MQTTGateway(_app(), config=GatewayConfig(namespace="hb"))
    nc = MagicMock()
    nc.start = AsyncMock()
    nc.stop = AsyncMock()
    nc.is_healthy = MagicMock(return_value=True)
    gw.gateway._node_context = nc
    return gw


def test_facade_attrs() -> None:
    app = _app()
    gw = MQTTGateway(app, config=GatewayConfig(namespace="hb/"))
    assert gw._hb_app is app
    assert gw._QOS_PUBSUB == 0
    assert gw._QOS_COMMAND == 1
    assert gw.namespace == "hb"
    assert MQTTGateway(_app(), config=GatewayConfig(namespace="ns")).namespace == "ns"


def test_topic_specs_match_upstream() -> None:
    assert hb.TopicSpecs.PREFIX == "{namespace}/{instance_id}"
    assert hb.TopicSpecs.EXTERNAL_EVENTS == "/external/event/#"
    assert hb.TopicSpecs.COMMANDS.BALANCE_LIMIT == "/balance/limit"
    assert isinstance(hb.TopicSpecs.COMMANDS, hb.CommandTopicSpecs)


def test_factories_raise_without_gateway() -> None:
    with pytest.raises(Exception, match="MQTT Gateway not yet initialized"):
        hb.ETopicListener("t", lambda *_: None)
    with pytest.raises(Exception, match="MQTTGateway is offline!"):
        hb.EEventQueueFactory.create("e")
    with pytest.raises(Exception, match="MQTTGateway is offline!"):
        hb.ExternalEventFactory.create_async("e", lambda *_: None)


async def test_topic_listener_and_queue_factories() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    received: list[tuple[dict, str]] = []
    listener = hb.ExternalTopicFactory.create_async("sig", lambda p, t: received.append((p, t)))
    assert nc.create_subscriber.call_args.kwargs["topic"] == "hb/bot1/sig"
    nc.create_subscriber.call_args.kwargs["on_message"]({"a": 1})
    assert received == [({"a": 1}, "hb/bot1/sig")]
    hb.ExternalTopicFactory.remove_listener(listener)
    nc.create_subscriber.return_value.stop.assert_called_once()

    queue = hb.ExternalTopicFactory.create_queue("q", 5, use_bot_prefix=False)
    assert queue.maxlen == 5
    assert nc.create_subscriber.call_args.kwargs["topic"] == "q"
    await gw.gateway.stop()


async def test_event_factories() -> None:
    gw = _gateway()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    # The shared dispatcher owns the single bot-prefixed external-event subscription.
    topics = [c.kwargs["topic"] for c in nc.create_subscriber.call_args_list]
    assert topics == ["hb/bot1/external/event/#"]
    deliver = nc.create_subscriber.call_args.kwargs["on_message"]
    nc.create_subscriber.return_value.last_topic = "hb/bot1/external/event/ev"

    queue = hb.ExternalEventFactory.create_queue("ev", 7)
    assert queue.maxlen == 7
    cb = MagicMock()
    hb.ExternalEventFactory.create_async("ev", cb)
    assert nc.create_subscriber.call_count == 1  # no extra raw subscriptions
    msg = ExternalEventMessage(data={"x": 1})
    deliver(msg)
    cb.assert_called_once_with(msg, "ev")
    assert list(queue) == [("ev", msg)]
    hb.ExternalEventFactory.remove_listener("ev", cb)
    deliver(msg)
    cb.assert_called_once()
    await gw.gateway.stop()


@pytest.mark.parametrize(
    "cls_name",
    [
        "MQTTCommands",
        "MQTTNotifier",
        "MQTTStatusUpdates",
        "MQTTLogHandler",
        "MQTTExternalEvents",
        "MQTTMarketEventForwarder",
    ],
)
def test_component_upstream_constructor_shape(cls_name: str) -> None:
    cls = getattr(hb, cls_name)
    assert list(inspect.signature(cls.__init__).parameters)[1:] == ["hb_app", "gateway"]
    gw = _gateway()
    for gateway_arg in (gw, gw.gateway):
        comp = cls(gw._hb_app, gateway_arg)
        assert comp._gateway is gateway_arg
        assert comp._core_gateway is gw.gateway


async def test_component_default_start_stop_uses_bound_gateway() -> None:
    gw = _gateway()
    notifier = hb.MQTTNotifier(gw._hb_app, gw)
    notifier.start()
    assert gw.gateway._node_context.create_publisher.called
    notifier.stop()
    assert isinstance(hb.MQTTCommands(gw._hb_app, gw), core_commands.MQTTCommands)
