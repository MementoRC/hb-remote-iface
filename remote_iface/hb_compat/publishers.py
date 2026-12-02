"""Drop-in ``ETopicPublisher`` matching the in-tree ``hummingbot.remote_iface.mqtt`` API.

In-tree signature: ``ETopicPublisher(topic, use_bot_prefix=False)``; the gateway is
resolved once via ``MQTTGateway.main()``; ``send()`` / ``__call__`` raise when the
gateway is not running and propagate publish errors.

Lifecycle findings that shape this shim (core ``NodeContext`` / ``Publisher``):
  * Before ``NodeContext.start()`` a publish hits an assertion (no loop yet) inside
    ``Publisher.publish``, which is caught and counted as a failure: nothing is sent.
  * After ``stop()`` the old context keeps accepting ``_enqueue_outgoing`` calls into
    a queue nothing drains (or raises on a closed loop): messages are lost silently.
  * ``restart()`` rebuilds ``_node_context``; a cached core publisher stays bound to
    the dead context, so every later publish is lost.

Design: the core publisher is created lazily on first send and re-created whenever
``core._node_context`` is no longer the context it was created for. While the core
gateway is not running, ``send`` raises (as in-tree); nothing is queued or replayed.

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

from remote_iface.external.publishers import ETopicPublisher as _CoreETopicPublisher
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway

if TYPE_CHECKING:
    from remote_iface._commlib.node_context import NodeContext
    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway


class ETopicPublisher:
    """Publish dicts to one fixed MQTT topic."""

    def __init__(
        self,
        topic: str,
        use_bot_prefix: bool | None = False,
        *,
        gateway: MQTTGateway | CoreMQTTGateway | None = None,
    ) -> None:
        resolved = gateway if gateway is not None else MQTTGateway.main()
        if resolved is None:
            raise Exception("MQTT Gateway not yet initialized")  # noqa: TRY002
        self._core: CoreMQTTGateway = (
            resolved.gateway if isinstance(resolved, MQTTGateway) else resolved
        )
        self._topic = topic
        self._use_bot_prefix = bool(use_bot_prefix)
        self._pub: _CoreETopicPublisher | None = None
        self._pub_context: NodeContext | None = None
        self._lock = threading.Lock()

    def _publisher(self) -> _CoreETopicPublisher:
        """Return a core publisher bound to the gateway's current NodeContext."""
        with self._lock:
            context = self._core._node_context  # noqa: SLF001
            if self._pub is None or self._pub_context is not context:
                self._pub = _CoreETopicPublisher(
                    self._core, self._topic, use_bot_prefix=self._use_bot_prefix
                )
                self._pub_context = context
            return self._pub

    def send(self, msg: dict[str, Any]) -> None:
        """Publish *msg*; raises if the gateway is not running, publish errors propagate.

        Callable from any thread: the message is handed to the NodeContext's own loop
        thread-safely and failures (including a context that is shutting down) raise
        here, on the calling thread.
        """
        if not self._core.is_running():
            raise RuntimeError(f"MQTT Gateway not running: cannot publish to {self._topic!r}")
        self._publisher().send_threadsafe(msg, raise_on_error=True)

    def __call__(self, msg: dict[str, Any]) -> None:
        self.send(msg)


class EMTopicPublisher:
    """Publish dicts to a topic chosen at send time (in-tree ``EMTopicPublisher`` API).

    Same failure semantics as :class:`ETopicPublisher`: raises while the gateway is not
    running and propagates publish errors.
    """

    def __init__(
        self,
        use_bot_prefix: bool | None = False,
        *,
        gateway: MQTTGateway | CoreMQTTGateway | None = None,
    ) -> None:
        resolved = gateway if gateway is not None else MQTTGateway.main()
        if resolved is None:
            raise Exception("MQTT Gateway not yet initialized")  # noqa: TRY002
        self._gateway = resolved
        self._use_bot_prefix = bool(use_bot_prefix)
        self._publishers: dict[str, ETopicPublisher] = {}
        self._lock = threading.Lock()

    def send(self, topic: str, msg: dict[str, Any]) -> None:
        """Publish *msg* to *topic* (bot-prefixed when ``use_bot_prefix``)."""
        with self._lock:
            pub = self._publishers.get(topic)
            if pub is None:
                pub = ETopicPublisher(topic, self._use_bot_prefix, gateway=self._gateway)
                self._publishers[topic] = pub
        pub.send(msg)

    def __call__(self, topic: str, msg: dict[str, Any]) -> None:
        self.send(topic, msg)
