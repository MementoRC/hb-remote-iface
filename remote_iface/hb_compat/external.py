"""In-tree-shaped topic specs, listeners and factories (``hummingbot.remote_iface.mqtt``).

Upstream resolves the gateway through the ``MQTTGateway.main()`` singleton; the core
``remote_iface.external`` classes take it explicitly. These wrappers keep the upstream
signatures and delegate to the core implementations. External-event queues and listeners
go through the gateway's shared external-event dispatcher (``external_dispatch``), so
they see the same decoded events on the same bot-prefixed topic.

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

import functools
from collections import deque
from typing import TYPE_CHECKING, Any

from remote_iface.external import topics as _topics
from remote_iface.external.listeners import ETopicListener as _CoreETopicListener
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway

if TYPE_CHECKING:
    from collections.abc import Callable

    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway


class CommandTopicSpecs:
    START: str = "/start"
    STOP: str = "/stop"
    CONFIG: str = "/config"
    IMPORT: str = "/import"
    STATUS: str = "/status"
    HISTORY: str = "/history"
    BALANCE_LIMIT: str = "/balance/limit"
    BALANCE_PAPER: str = "/balance/paper"


class TopicSpecs:
    PREFIX: str = "{namespace}/{instance_id}"
    COMMANDS: CommandTopicSpecs = CommandTopicSpecs()
    LOGS: str = "/log"
    INTERNAL_EVENTS: str = "/events"
    NOTIFICATIONS: str = "/notify"
    STATUS_UPDATES: str = "/status_updates"
    HEARTBEATS: str = "/hb"
    EXTERNAL_EVENTS: str = "/external/event/#"


def _core_gateway(message: str) -> CoreMQTTGateway:
    gw = MQTTGateway.main()
    if gw is None:
        raise Exception(message)  # noqa: TRY002
    return gw.gateway


class ETopicListener:
    """Subscribe *on_message(payload, topic)* to one topic (default bot-prefixed)."""

    def __init__(
        self,
        topic: str,
        on_message: Callable[[dict[str, Any], str], None],
        use_bot_prefix: bool | None = True,
    ) -> None:
        core = _core_gateway("MQTT Gateway not yet initialized")
        self._topic = core.topic_for(topic, bot_prefix=bool(use_bot_prefix))
        self._on_message = on_message
        self._listener = _CoreETopicListener(
            core, topic, on_message, use_bot_prefix=bool(use_bot_prefix)
        )

    def stop(self) -> None:
        self._listener.stop()


def _offline_gateway() -> MQTTGateway:
    gw = MQTTGateway.main()
    if gw is None:
        raise Exception("MQTTGateway is offline!")  # noqa: TRY002
    return gw


class EEventQueueFactory:
    """Buffer external events in a deque, fed by the shared external-event dispatcher."""

    @classmethod
    def create(cls, event_name: str, queue_size: int | None = 1000) -> deque:
        gw = _offline_gateway()
        queue: deque = deque(maxlen=queue_size)
        gw.add_external_event_listener(event_name, functools.partial(cls._on_event, queue))
        return queue

    @classmethod
    def _on_event(cls, queue: deque, msg: Any, name: str) -> None:
        queue.append((name, msg))


class EEventListenerFactory:
    @classmethod
    def create(cls, event_name: str, callback: Callable[[dict[str, Any], str], None]) -> None:
        _offline_gateway().add_external_event_listener(event_name, callback)

    @classmethod
    def remove(cls, event_name: str, callback: Callable[[dict[str, Any], str], None]) -> None:
        _offline_gateway().remove_external_event_listener(event_name, callback)


class ETopicListenerFactory:
    @classmethod
    def create(
        cls,
        topic: str,
        callback: Callable[[dict[str, Any], str], None],
        use_bot_prefix: bool | None = True,
    ) -> ETopicListener:
        return ETopicListener(topic=topic, on_message=callback, use_bot_prefix=use_bot_prefix)

    @classmethod
    def remove(cls, listener: ETopicListener) -> None:
        listener.stop()


class ETopicQueueFactory:
    @classmethod
    def create(
        cls,
        topic: str,
        queue_size: int | None = 1000,
        use_bot_prefix: bool | None = True,
    ) -> deque:
        core = _core_gateway("MQTT Gateway not yet initialized")
        return _topics.ETopicQueueFactory.create(
            core, topic, queue_size or 1000, bool(use_bot_prefix)
        )


class ExternalEventFactory:
    @classmethod
    def create_queue(cls, event_name: str, queue_size: int | None = 1000) -> deque:
        return EEventQueueFactory.create(event_name, queue_size)

    @classmethod
    def create_async(cls, event_name: str, callback: Callable[[dict[str, Any], str], None]) -> None:
        return EEventListenerFactory.create(event_name, callback)

    @classmethod
    def remove_listener(
        cls, event_name: str, callback: Callable[[dict[str, Any], str], None]
    ) -> None:
        EEventListenerFactory.remove(event_name, callback)


class ExternalTopicFactory:
    @classmethod
    def create_queue(
        cls,
        topic: str,
        queue_size: int | None = 1000,
        use_bot_prefix: bool | None = True,
    ) -> deque:
        return ETopicQueueFactory.create(topic, queue_size, use_bot_prefix)

    @classmethod
    def create_async(
        cls,
        topic: str,
        callback: Callable[[dict[str, Any], str], None],
        use_bot_prefix: bool | None = True,
    ) -> ETopicListener:
        return ETopicListenerFactory.create(topic, callback, use_bot_prefix)

    @classmethod
    def remove_listener(cls, listener: ETopicListener) -> None:
        return ETopicListenerFactory.remove(listener)
