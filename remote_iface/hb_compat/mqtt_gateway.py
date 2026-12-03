"""Drop-in ``MQTTGateway`` matching the in-tree ``hummingbot.remote_iface.mqtt`` API.

The in-tree class is constructed as ``MQTTGateway(hb_app)`` and exposes a sync
``start()`` / ``stop()``, a sync ``health`` property, ``patch_loggers()`` and
``start_market_events_fw()``. This shim keeps that surface and delegates to the
composition-based core gateway (available as ``.gateway`` for async callers).

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any, ClassVar

from remote_iface.gateway.commands import MQTTCommands as CoreCommands
from remote_iface.gateway.external_events import MQTTExternalEvents as CoreExternalEvents
from remote_iface.gateway.log_handler import MQTTLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder
from remote_iface.gateway.notifier import MQTTNotifier as CoreNotifier
from remote_iface.gateway.status import MQTTStatusUpdates as CoreStatusUpdates
from remote_iface.hb_compat.external_dispatch import ExternalEventDispatcher
from remote_iface.hb_compat.factory import create_gateway
from remote_iface.hb_compat.logging_compat import get_logger
from remote_iface.protocols.config import BrokerConfig, GatewayConfig

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway

_logger = get_logger(__name__)


def normalize_namespace(namespace: str) -> str:
    """Strip one trailing ``/`` or ``.`` (as in-tree), so topics never contain ``//``."""
    if namespace and namespace[-1] in ("/", "."):
        return namespace[:-1]
    return namespace


#: ``mqtt_bridge`` field -> ``GatewayConfig`` field (upstream ``MQTTBridgeConfigMap`` names).
#: Status updates have no upstream flag (always on), so they are not mapped.
_BRIDGE_TO_GATEWAY_FLAGS: dict[str, str] = {
    "mqtt_commands": "enable_commands",
    "mqtt_notifier": "enable_notifier",
    "mqtt_events": "enable_events",
    "mqtt_external_events": "enable_external_events",
    "mqtt_logger": "enable_log_handler",
}


def _bridge_value(bridge: Any, name: str, kind: type) -> Any:
    """Read ``bridge.<name>`` (duck-typed); None unless it is a real *kind* value.

    Rejecting wrongly-typed values (e.g. auto-created mock attributes) keeps the library
    defaults for hosts that do not expose a complete ``mqtt_bridge``.
    """
    value = getattr(bridge, name, None)
    if kind is int and isinstance(value, str) and value.strip().isdigit():
        return int(value)
    if isinstance(value, kind) and (kind is bool or not isinstance(value, bool)):
        return value
    return None


def _mqtt_bridge(hb_app: Any) -> Any:
    """The host's ``client_config_map.mqtt_bridge`` section, or None when absent."""
    return getattr(getattr(hb_app, "client_config_map", None), "mqtt_bridge", None)


def broker_config_from_host(hb_app: Any) -> BrokerConfig:
    """Broker connection settings from ``hb_app.client_config_map.mqtt_bridge``.

    Same fields as upstream (``mqtt_host``, ``mqtt_port``, ``mqtt_username``,
    ``mqtt_password``, ``mqtt_ssl``); anything missing keeps the ``BrokerConfig`` default.
    """
    bridge = _mqtt_bridge(hb_app)
    fields = {
        "host": _bridge_value(bridge, "mqtt_host", str),
        "port": _bridge_value(bridge, "mqtt_port", int),
        "username": _bridge_value(bridge, "mqtt_username", str),
        "password": _bridge_value(bridge, "mqtt_password", str),
        "ssl": _bridge_value(bridge, "mqtt_ssl", bool),
    }
    return BrokerConfig(**{k: v for k, v in fields.items() if v is not None})


def gateway_config_from_host(hb_app: Any) -> GatewayConfig:
    """Namespace and component flags from ``hb_app.client_config_map.mqtt_bridge``.

    ``mqtt_namespace`` plus the ``mqtt_commands`` / ``mqtt_notifier`` / ``mqtt_events`` /
    ``mqtt_external_events`` / ``mqtt_logger`` toggles; anything missing keeps the
    ``GatewayConfig`` default (all components enabled).
    """
    bridge = _mqtt_bridge(hb_app)
    fields: dict[str, Any] = {"namespace": _bridge_value(bridge, "mqtt_namespace", str)}
    for bridge_name, gateway_name in _BRIDGE_TO_GATEWAY_FLAGS.items():
        fields[gateway_name] = _bridge_value(bridge, bridge_name, bool)
    return GatewayConfig(**{k: v for k, v in fields.items() if v is not None})


class MQTTGateway:
    """Sync, in-tree-shaped facade over the core ``MQTTGateway``.

    ``MQTTGateway(hb_app)`` reads its broker settings, namespace and component toggles
    from ``hb_app.client_config_map.mqtt_bridge`` like the in-tree class. An explicit
    ``config`` / ``broker_config`` argument replaces the host-derived value for that part.
    """

    _instance: ClassVar[MQTTGateway | None] = None
    _QOS_COMMAND: ClassVar[int] = 1
    _QOS_PUBSUB: ClassVar[int] = 0

    def __init__(
        self,
        hb_app: Any,
        *,
        config: GatewayConfig | None = None,
        broker_config: BrokerConfig | None = None,
    ) -> None:
        self._hb_app = hb_app
        resolved = config or gateway_config_from_host(hb_app)
        namespace = normalize_namespace(resolved.namespace)
        if namespace != resolved.namespace:
            resolved = resolved.model_copy(update={"namespace": namespace})
        resolved_broker = broker_config or broker_config_from_host(hb_app)
        self._gateway: CoreMQTTGateway = create_gateway(hb_app, resolved, resolved_broker)
        self._use_compat_components()
        self._start_task: asyncio.Future[None] | None = None
        self._stop_task: asyncio.Future[None] | None = None
        MQTTGateway._instance = self

    def _use_compat_components(self) -> None:
        """Swap each core component for its in-tree-shaped compat counterpart.

        The compat components publish/subscribe on the bot-prefixed upstream topics
        (``{namespace}/{instance_id}/...``), decode requests into the upstream models and
        keep the external-event listener registry. Registration order and the
        ``enable_*`` toggles chosen by ``create_gateway`` are preserved.
        """
        from remote_iface.hb_compat import components as compat  # noqa: PLC0415 - import cycle

        replacements: dict[type, type] = {
            CoreCommands: compat.MQTTCommands,
            CoreNotifier: compat.MQTTNotifier,
            CoreStatusUpdates: compat.MQTTStatusUpdates,
            MQTTMarketEventForwarder: compat.MQTTMarketEventForwarder,
            CoreExternalEvents: compat.MQTTExternalEvents,
            MQTTLogHandler: compat.MQTTLogHandler,
        }
        components = self._gateway._components  # noqa: SLF001
        for index, component in enumerate(components):
            replacement = replacements.get(type(component))
            if replacement is not None:
                components[index] = replacement(self._hb_app, self._gateway)

    @classmethod
    def main(cls) -> MQTTGateway | None:
        """Return the most recently constructed gateway, or None if none exists.

        Mirrors in-tree ``MQTTGateway.main()``: last-constructed wins and the
        reference is never cleared, not even by ``stop()``.
        """
        return cls._instance

    @property
    def gateway(self) -> CoreMQTTGateway:
        """The underlying core gateway (async API for new callers)."""
        return self._gateway

    @property
    def namespace(self) -> str:
        """MQTT namespace without a trailing ``/`` or ``.`` (as in-tree)."""
        return normalize_namespace(self._gateway._config.namespace)  # noqa: SLF001

    @property
    def health(self) -> bool:
        """True while the gateway is running and the broker connection is healthy."""
        return self._gateway.health

    def _loop(self) -> asyncio.AbstractEventLoop:
        """Return the host app's ``ev_loop``, else the currently running loop."""
        loop: asyncio.AbstractEventLoop | None = getattr(self._hb_app, "ev_loop", None)
        if loop is not None:
            return loop
        try:
            return asyncio.get_running_loop()
        except RuntimeError as exc:
            raise RuntimeError(
                "MQTTGateway needs an event loop: hb_app.ev_loop is unset and no loop is running"
            ) from exc

    def start(self) -> None:
        """Start the gateway.

        With a running loop, schedules the start and returns immediately (as in-tree).
        Otherwise blocks via ``run_until_complete``.
        """
        loop = self._loop()
        if loop.is_running():
            self._start_task = loop.create_task(self._gateway.start())
        else:
            loop.run_until_complete(self._gateway.start())

    async def _stop_after(self, pending_start: asyncio.Future[None] | None) -> None:
        """Await a pending start (if any), then stop the gateway.

        The pending start is awaited, not cancelled: cancelling core start() mid
        ``NodeContext.start()`` can leave the transport connected with ``_running``
        False, so core stop() would early-return and leak the connection.
        """
        if pending_start is not None and not pending_start.done():
            with contextlib.suppress(Exception):
                await pending_start
        await self._gateway.stop()

    def stop(self) -> None:
        """Stop the gateway; a still-pending start is awaited first, not cancelled."""
        loop = self._loop()
        pending_start = self._start_task
        self._start_task = None
        if loop.is_running():
            self._stop_task = loop.create_task(self._stop_after(pending_start))
        else:
            loop.run_until_complete(self._stop_after(pending_start))

    def patch_loggers(self, logger_names: Iterable[str] = (), *, root: bool = False) -> None:
        """Attach the MQTT log handler to the named loggers (idempotent).

        In-tree reads the names from hummingbot's logging config
        (``log_conf["loggers"][name]["mqtt"]``) and attaches to the root logger only when
        ``log_conf["root"]["mqtt"]`` is truthy; this package cannot import hummingbot,
        so the host shim passes the names and that flag (*root*) in. The root logger is
        never patched unless *root* is true. No-op if the log handler is disabled.
        """
        handler = self._gateway.get_component(MQTTLogHandler)
        if handler is None:
            _logger.debug("patch_loggers ignored: log handler disabled")
            return
        names = list(logger_names)
        if root:
            names.insert(0, "")  # "" is the root logger's name
        handler.attach(names)

    def _external_events(self) -> ExternalEventDispatcher:
        dispatcher = self._gateway.get_component(ExternalEventDispatcher)
        if dispatcher is None:
            raise RuntimeError("MQTT external events are disabled (enable_external_events=False)")
        return dispatcher

    def add_external_event_listener(
        self, event_name: str, callback: Callable[[Any, str], None]
    ) -> None:
        """Call *callback(message, event_name)* for *event_name* (``"*"`` = every event)."""
        dispatcher = self._external_events()
        if event_name == "*":
            dispatcher.add_global_listener(callback)
        else:
            dispatcher.add_listener(event_name, callback)

    def remove_external_event_listener(
        self, event_name: str, callback: Callable[[Any, str], None]
    ) -> None:
        """Remove a listener registered with :meth:`add_external_event_listener`."""
        dispatcher = self._external_events()
        if event_name == "*":
            dispatcher.remove_global_listener(callback)
        else:
            dispatcher.remove_listener(event_name, callback)

    def start_market_events_fw(self) -> None:
        """Start forwarding market events; call after the strategy loads and starts.

        No-op if market events are disabled (``enable_events=False``).
        """
        forwarder = self._gateway.get_component(MQTTMarketEventForwarder)
        if forwarder is None:
            _logger.debug("start_market_events_fw ignored: market events disabled")
            return
        forwarder.subscribe_now(self._gateway.app)
