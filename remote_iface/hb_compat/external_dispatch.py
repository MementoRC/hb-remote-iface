"""External-event dispatcher with the in-tree ``MQTTExternalEvents`` listener registry.

Upstream subscribes to ``{namespace}/{instance_id}/external/event/#``, derives the event
name from the topic (everything after ``event/``, slashes replaced by dots) and fans each
message out to named listeners and to global (``"*"``) listeners as
``callback(message, event_name)``. The core component subscribes to ``external/+`` and has
no listener registry; this subclass replaces its subscription and dispatch while keeping
the core app hand-off (``app.handle_external_event``).

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from remote_iface.gateway.external_events import MQTTExternalEvents as _CoreExternalEvents
from remote_iface.hb_compat.logging_compat import get_logger
from remote_iface.hb_compat.messages import ExternalEventMessage

if TYPE_CHECKING:
    from collections.abc import Callable

    from remote_iface.gateway.gateway import MQTTGateway

_logger = get_logger("remote_iface.hb_compat.external_dispatch")

#: Upstream ``TopicSpecs.EXTERNAL_EVENTS`` (MQTT multi-level wildcard).
EXTERNAL_EVENTS_TOPIC = "/external/event/#"


class ExternalEventDispatcher(_CoreExternalEvents):
    """Core external-events component plus upstream's named/global listener registry."""

    def __init__(self) -> None:
        super().__init__()
        self._listeners: dict[str, list[Callable[[ExternalEventMessage, str], None]]] = {"*": []}

    # ------------------------------------------------------------------
    # Component protocol
    # ------------------------------------------------------------------

    def start(self, gateway: MQTTGateway) -> None:
        """Subscribe to the bot-prefixed ``external/event/#`` topic (idempotent)."""
        if not gateway._config.enable_external_events:  # noqa: SLF001
            return
        if self._subscriber is not None:
            return
        topic = gateway.topic_for(EXTERNAL_EVENTS_TOPIC, bot_prefix=True)
        self._subscriber = gateway._node_context.create_subscriber(  # noqa: SLF001
            topic=topic,
            on_message=lambda msg: self._on_message(gateway, msg),
            msg_type=ExternalEventMessage,
        )
        gateway._endpoints.append(self._subscriber)  # noqa: SLF001

    # ------------------------------------------------------------------
    # Listener registry (upstream API)
    # ------------------------------------------------------------------

    def add_listener(
        self, event_name: str, callback: Callable[[ExternalEventMessage, str], None]
    ) -> None:
        """Call *callback(message, event_name)* for every event named *event_name*."""
        self._listeners.setdefault(event_name, []).append(callback)

    def remove_listener(
        self, event_name: str, callback: Callable[[ExternalEventMessage, str], None]
    ) -> None:
        """Remove one registration of *callback* for *event_name* (no-op if absent)."""
        callbacks = self._listeners.get(event_name)
        if callbacks and callback in callbacks:
            callbacks.remove(callback)
        else:
            _logger.debug("remove_listener(%r): callback was not registered", event_name)

    def add_global_listener(self, callback: Callable[[ExternalEventMessage, str], None]) -> None:
        """Call *callback(message, event_name)* for every external event."""
        self._listeners["*"].append(callback)

    def remove_global_listener(self, callback: Callable[[ExternalEventMessage, str], None]) -> None:
        """Remove one registration of a global *callback* (no-op if absent)."""
        if callback in self._listeners["*"]:
            self._listeners["*"].remove(callback)
        else:
            _logger.debug("remove_global_listener: callback was not registered")

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------

    @staticmethod
    def event_name_from_topic(topic: str) -> str | None:
        """``hb/bot1/external/event/order/filled`` -> ``order.filled`` (None if not an event)."""
        _head, sep, tail = topic.partition("event/")
        return tail.replace("/", ".") if sep and tail else None

    def _on_message(self, gateway: MQTTGateway, msg: Any) -> None:
        subscriber = self._subscriber
        topic = subscriber.last_topic if subscriber is not None else None
        event_name = self.event_name_from_topic(topic) if topic else None
        if event_name is None:
            _logger.warning("external events: cannot derive event name from topic %r", topic)
            return
        try:
            gateway._app.handle_external_event(msg)  # noqa: SLF001
        except Exception as exc:  # noqa: BLE001
            _logger.warning("external events: handle_external_event raised: %s", exc)
        try:
            gateway._node_context.publish_event(f"external.{event_name}", msg)  # noqa: SLF001
        except Exception as exc:  # noqa: BLE001
            _logger.warning("external events: publish_event raised: %s", exc)
        callbacks = list(self._listeners.get(event_name, ())) + list(self._listeners["*"])
        for callback in callbacks:
            try:
                callback(msg, event_name)
            except Exception as exc:  # noqa: BLE001
                _logger.warning(
                    "external events: listener for %r raised: %s: %s",
                    event_name,
                    type(exc).__name__,
                    exc,
                )
