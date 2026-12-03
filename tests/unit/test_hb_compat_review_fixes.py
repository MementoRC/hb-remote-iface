"""Regression tests for the Codex review findings on the hb_compat parity PR (#66)."""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import BaseModel, ValidationError

import remote_iface.hb_compat as hb
from remote_iface._commlib.node_context import NodeContext
from remote_iface.hb_compat import messages as m
from remote_iface.protocols import messages as internal
from remote_iface.protocols.app import HummingbotAppProtocol
from remote_iface.protocols.config import GatewayConfig

pytestmark = pytest.mark.unit


class _FakeClient:
    """Minimal aiomqtt.Client stand-in: records subscribe/publish, idles on messages."""

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, int]] = []
        self.subscribed: list[str] = []

    async def __aenter__(self) -> _FakeClient:
        return self

    async def __aexit__(self, *exc_info: object) -> bool:
        return False

    async def subscribe(self, topic: str, qos: int = 0) -> None:
        self.subscribed.append(topic)

    async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
        self.published.append((topic, payload, qos))

    @property
    def messages(self) -> Any:
        async def _gen() -> Any:
            await asyncio.Event().wait()
            yield None

        return _gen()


def _app() -> MagicMock:
    app = MagicMock(spec=HummingbotAppProtocol)
    app.instance_id = "bot1"
    app.ev_loop = None
    return app


def _mock_nc() -> MagicMock:
    nc = MagicMock()
    nc.start = AsyncMock()
    nc.stop = AsyncMock()
    nc.is_healthy = MagicMock(return_value=True)
    return nc


def _facade(namespace: str = "hb") -> hb.MQTTGateway:
    gw = hb.MQTTGateway(_app(), config=GatewayConfig(namespace=namespace))
    gw.gateway._node_context = _mock_nc()
    return gw


def _real_nc_facade() -> tuple[hb.MQTTGateway, _FakeClient]:
    gw = hb.MQTTGateway(_app(), config=GatewayConfig(namespace="hb"))
    client = _FakeClient()
    gw.gateway._node_context = NodeContext(node_name="t", transport_factory=lambda: client)
    return gw, client


# ---------------------------------------------------------------------------
# 1 / 10: facade registers compat components, namespace normalised once
# ---------------------------------------------------------------------------


async def test_facade_start_uses_bot_prefixed_topics_and_compat_requests() -> None:
    gw = _facade()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    rpc = {c.kwargs["rpc_name"]: c.kwargs for c in nc.create_rpc.call_args_list}
    assert sorted(rpc) == sorted(
        f"hb/bot1{s}"
        for s in (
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
    assert rpc["hb/bot1/start"]["msg_type"] is m.StartCommandMessage.Request
    assert rpc["hb/bot1/start"]["msg_type"].model_validate({}).async_backend is True
    pub_topics = {c.kwargs["topic"] for c in nc.create_publisher.call_args_list}
    assert {"hb/bot1/notify", "hb/bot1/status_updates", "hb/bot1/events", "hb/bot1/log"} <= (
        pub_topics
    )
    assert nc.create_subscriber.call_args.kwargs["topic"] == "hb/bot1/external/event/#"
    await gw.gateway.stop()


async def test_namespace_with_trailing_separator_never_doubles_slash() -> None:
    gw = _facade("hb/")
    assert gw.namespace == "hb"
    await gw.gateway.start()
    nc = gw.gateway._node_context
    topics = [c.kwargs["rpc_name"] for c in nc.create_rpc.call_args_list]
    topics += [c.kwargs["topic"] for c in nc.create_publisher.call_args_list]
    topics += [c.kwargs["topic"] for c in nc.create_subscriber.call_args_list]
    assert topics
    assert all(t.startswith("hb/bot1/") and "//" not in t for t in topics)
    hb.ETopicPublisher("x", True, gateway=gw)({"a": 1})
    assert nc.create_publisher.call_args.kwargs["topic"] == "hb/bot1/x"
    await gw.gateway.stop()


# ---------------------------------------------------------------------------
# 2: registrations made while connected reach the live connection
# ---------------------------------------------------------------------------


async def test_subscriptions_registered_after_connect_are_subscribed_live() -> None:
    client = _FakeClient()
    nc = NodeContext(node_name="n", transport_factory=lambda: client)
    await nc.start()
    await asyncio.sleep(0.05)
    assert nc.is_healthy()

    nc.create_subscriber(topic="late/sub", on_message=lambda _m: None)
    nc.create_rpc(rpc_name="late/rpc", msg_type=dict, on_request=lambda _r: None)
    nc.create_subscriber(topic="late/sub", on_message=lambda _m: None)  # same topic: once
    await asyncio.sleep(0.05)
    assert sorted(client.subscribed) == ["late/rpc", "late/sub"]

    # A registration from a plain worker thread is applied on the owning loop.
    await asyncio.to_thread(nc.create_subscriber, topic="thread/sub", on_message=lambda _m: None)
    await asyncio.sleep(0.05)
    assert "thread/sub" in client.subscribed
    await nc.stop()


# ---------------------------------------------------------------------------
# 3: listeners/queues follow a restart() onto the new NodeContext
# ---------------------------------------------------------------------------


async def test_topic_listener_and_queue_survive_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _facade()
    await gw.gateway.start()
    queue = hb.ETopicQueueFactory.create("sig/#", 5, False)
    seen: list[Any] = []
    listener = hb.ETopicListenerFactory.create("sig/x", lambda p, t: seen.append((p, t)), False)
    old_nc = gw.gateway._node_context
    old_nc.create_subscriber.call_args_list[-2].kwargs["on_message"]({"n": 1})
    assert queue and queue[0][1] == {"n": 1}

    new_nc = _mock_nc()
    monkeypatch.setattr("remote_iface.gateway.gateway._make_node_context", lambda *_a: new_nc)
    await gw.gateway.restart()
    by_topic = {c.kwargs["topic"]: c.kwargs for c in new_nc.create_subscriber.call_args_list}
    assert {"sig/#", "sig/x"} <= set(by_topic)
    by_topic["sig/#"]["on_message"]({"n": 2})
    by_topic["sig/x"]["on_message"]({"n": 3})
    assert [p for _t, p in queue] == [{"n": 1}, {"n": 2}]
    assert seen == [({"n": 3}, "sig/x")]

    new_nc.create_subscriber.reset_mock()
    listener.stop()
    await gw.gateway.restart()
    assert "sig/x" not in {c.kwargs["topic"] for c in new_nc.create_subscriber.call_args_list}
    await gw.gateway.stop()


# ---------------------------------------------------------------------------
# 4: components auto-started after construction are owned by the gateway
# ---------------------------------------------------------------------------


async def test_auto_started_components_are_stopped_with_gateway() -> None:
    gw = _facade()
    await gw.gateway.start()
    app = gw._hb_app
    notifier = hb.MQTTNotifier(gw._hb_app, gw)
    commands = hb.MQTTCommands(gw._hb_app, gw)
    services = list(commands._services)
    assert services
    await gw.gateway.stop()
    assert any(c.args[0] is notifier for c in app.unregister_notifier.call_args_list)
    assert commands._services == []
    assert all(s.stop.called for s in services)


# ---------------------------------------------------------------------------
# 5: send() from a plain worker thread reaches the broker
# ---------------------------------------------------------------------------


async def test_send_from_worker_thread_publishes_and_raises_to_caller() -> None:
    gw, client = _real_nc_facade()
    await gw.gateway.start()
    pub = hb.ETopicPublisher("perf", True, gateway=gw)
    em = hb.EMTopicPublisher(False, gateway=gw)

    await asyncio.to_thread(pub.send, {"a": 1})
    await asyncio.to_thread(em.send, "raw/t", {"b": 2})
    await asyncio.sleep(0.05)
    assert {t for t, _p, _q in client.published} >= {"hb/bot1/perf", "raw/t"}

    def _bad() -> None:
        pub.send({"bad": object()})

    with pytest.raises(TypeError):
        await asyncio.to_thread(_bad)
    await gw.gateway.stop()


# ---------------------------------------------------------------------------
# 6: no enqueue once shutdown began, nothing replayed on the next start
# ---------------------------------------------------------------------------


async def test_send_rejected_during_shutdown_and_not_replayed() -> None:
    gw, client = _real_nc_facade()
    await gw.gateway.start()
    await asyncio.sleep(0.05)
    pub = hb.ETopicPublisher("late", gateway=gw)
    nc = gw.gateway._node_context

    await nc.stop()  # shutdown underway: gateway flag still says running
    assert gw.gateway.is_running()
    with pytest.raises(RuntimeError, match="not accepting"):
        pub.send({"a": 1})
    assert nc._outgoing.empty()

    await nc.start()
    await asyncio.sleep(0.05)
    assert "late" not in {t for t, _p, _q in client.published}
    pub.send({"a": 2})  # accepted again after a proper start
    await asyncio.sleep(0.05)
    assert [t for t, _p, _q in client.published].count("late") == 1
    await gw.gateway.stop()


async def test_queued_messages_are_discarded_on_stop() -> None:
    client = _FakeClient()
    nc = NodeContext(node_name="n", transport_factory=lambda: client)
    await nc.start()
    nc._enqueue_outgoing("pending", b"{}", 0)
    await nc.stop()
    assert nc._outgoing.empty()


# ---------------------------------------------------------------------------
# 7: nullable compat request fields are normalised before core handlers run
# ---------------------------------------------------------------------------


async def test_nullable_request_fields_are_normalised() -> None:
    gw = _facade()
    await gw.gateway.start()
    nc = gw.gateway._node_context
    rpc = {c.kwargs["rpc_name"]: c.kwargs["on_request"] for c in nc.create_rpc.call_args_list}
    app = gw._hb_app
    app.configurable_keys.return_value = []
    app.client_config_map = {}
    app.strategy_config_map = {}

    cfg = rpc["hb/bot1/config"](m.ConfigCommandMessage.Request(params=None))
    assert cfg.status == m.MQTT_STATUS_CODE.SUCCESS
    app.config.assert_called_once_with(key=None, value=None)

    hist = rpc["hb/bot1/history"](m.HistoryCommandMessage.Request())
    assert hist.status == m.MQTT_STATUS_CODE.SUCCESS
    app.history.assert_called_once_with(days=0, verbose=False, precision=8)
    await gw.gateway.stop()


def test_normalize_request_keeps_none_defaults_and_originals() -> None:
    original = m.StartCommandMessage.Request(is_quickstart=None, log_level=None)
    fixed = m.normalize_request(original)
    assert fixed.is_quickstart is False
    assert fixed.log_level is None
    assert original.is_quickstart is None  # input untouched
    plain = m.StopCommandMessage.Request()
    assert m.normalize_request(plain) is plain


# ---------------------------------------------------------------------------
# 8 / 9: lossless conversions
# ---------------------------------------------------------------------------


class _Trade(BaseModel):
    price: float


def test_to_internal_keeps_nested_models_in_any_fields() -> None:
    trade = _Trade(price=1.5)
    response = m.HistoryCommandMessage.Response(trades=[trade])
    converted = m.to_internal(response)
    assert converted.trades[0] is trade
    assert m.to_compat(converted).trades[0] is trade


def test_config_changes_pairs_round_trip_on_the_wire() -> None:
    response = internal.ConfigCommandMessage.Response(changes=[("a", 1), ("b", [2])])
    compat = m.to_compat(response)
    assert compat.changes == [("a", 1), ("b", [2])]
    assert m.to_internal(compat).changes == response.changes
    listy = internal.ConfigCommandMessage.Response()
    listy.changes = [["a", 1]]  # type: ignore[list-item]  # JSON-shaped pair
    assert (
        m.to_compat(listy).model_dump()
        == m.to_compat(internal.ConfigCommandMessage.Response(changes=[("a", 1)])).model_dump()
    )


def test_config_changes_non_pair_is_rejected_explicitly() -> None:
    bad = internal.ConfigCommandMessage.Response()
    bad.changes = ["not-a-pair"]  # type: ignore[list-item]
    with pytest.raises(ValidationError):
        m.to_compat(bad)


# ---------------------------------------------------------------------------
# 11: patch_loggers honours the root flag, never unconditionally
# ---------------------------------------------------------------------------


async def test_patch_loggers_attaches_root_only_when_flagged() -> None:
    from remote_iface.gateway.log_handler import MQTTLogHandler

    gw = _facade()
    await gw.gateway.start()
    root = logging.getLogger()

    def _attached() -> bool:
        return any(isinstance(h, MQTTLogHandler) for h in root.handlers)

    try:
        gw.patch_loggers([])
        gw.patch_loggers(["some.named.logger"])
        assert not _attached()
        gw.patch_loggers(["some.named.logger"], root=True)
        gw.patch_loggers(root=True)
        assert sum(isinstance(h, MQTTLogHandler) for h in root.handlers) == 1
    finally:
        await gw.gateway.stop()
    assert not _attached()
