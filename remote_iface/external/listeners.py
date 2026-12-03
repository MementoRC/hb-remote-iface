"""ETopicListener: subscribes to an MQTT topic and calls a user callback on each message."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from remote_iface.hb_compat.logging_compat import get_logger

if TYPE_CHECKING:
    from collections.abc import Callable

    from remote_iface._commlib.wrappers.subscriber import Subscriber
    from remote_iface.gateway.gateway import MQTTGateway

_logger = get_logger("remote_iface.external.listeners")


class ETopicListener:
    """Subscribe to a single MQTT topic and dispatch messages to *callback*.

    Takes an explicit MQTTGateway argument (no module-level singleton). Topic
    prefixing is delegated to gateway.topic_for() — when use_bot_prefix=True the
    topic is prefixed with {namespace}/{instance_id}/, matching the upstream
    TopicSpecs.PREFIX convention.

    Call stop() to cancel the subscription.
    """

    def __init__(
        self,
        gateway: MQTTGateway,
        topic: str,
        callback: Callable[[Any, str], None],
        use_bot_prefix: bool = True,
    ) -> None:
        self._gateway = gateway
        self._topic = gateway.topic_for(topic, bot_prefix=use_bot_prefix)
        self._callback = callback
        self._stopped = False
        self._sub: Subscriber = self._subscribe()
        # ``restart()`` replaces the NodeContext; move this subscription to the new one.
        gateway.add_restart_hook(self._rebind)

    def _subscribe(self) -> Subscriber:
        return self._gateway._node_context.create_subscriber(  # noqa: SLF001
            topic=self._topic,
            on_message=self._dispatch,
        )

    def _rebind(self) -> None:
        """Re-create the subscription on the gateway's current NodeContext."""
        if not self._stopped:
            self._sub = self._subscribe()

    def _dispatch(self, msg: Any) -> None:
        """Forward *msg* to the user callback with the topic it actually arrived on.

        For wildcard subscriptions (``signals/#``) that is the concrete topic the broker
        delivered (``signals/buy``), taken from the subscriber's ``last_topic``; it falls
        back to the subscribed topic when the subscriber has not recorded one.
        """
        last_topic = getattr(self._sub, "last_topic", None)
        topic = last_topic if isinstance(last_topic, str) else self._topic
        try:
            self._callback(msg, topic)
        except Exception as exc:  # noqa: BLE001
            _logger.warning(
                "ETopicListener(%r): callback raised: %s: %s",
                self._topic,
                type(exc).__name__,
                exc,
            )

    def stop(self) -> None:
        """Stop the underlying commlib subscriber."""
        self._stopped = True
        self._gateway.remove_restart_hook(self._rebind)
        self._sub.stop()
