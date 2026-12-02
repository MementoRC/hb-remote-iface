"""Gateway components with the in-tree ``(hb_app, gateway)`` constructor shape.

Upstream components are built as ``MQTTX(hb_app, gateway)``. The core components take
their collaborators through ``start(gateway)`` (and ``MQTTCommands`` takes the app).
Each class here subclasses the core component, accepts the upstream constructor
arguments (``gateway`` may be the compat or the core gateway) and lets ``start`` /
``stop`` default to the bound gateway, so the same instance can be registered with
``core.add_component()`` or started directly.

Parity with upstream behaviour:
  * Topics are bot-prefixed (``{namespace}/{instance_id}/...``) with upstream's suffixes
    (``/status_updates``, ``/events``), via the core components' ``_topic_prefix`` /
    ``_topic_suffix`` hooks.
  * ``MQTTCommands`` decodes requests into the compat pydantic models (upstream defaults
    and validation), via the core ``_request_type`` hook.
  * Constructing a component while the bound gateway is already running starts it
    immediately (upstream components work right after construction); ``start()`` is
    idempotent, so a later ``add_component`` / gateway start does not duplicate endpoints.
  * ``MQTTStatusUpdates.add_msg_to_queue`` is the upstream public entry point.

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any, ClassVar

from remote_iface.gateway.commands import MQTTCommands as _CoreCommands
from remote_iface.gateway.log_handler import MQTTLogHandler as _CoreLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder as _CoreForwarder
from remote_iface.gateway.notifier import MQTTNotifier as _CoreNotifier
from remote_iface.gateway.status import MQTTStatusUpdates as _CoreStatus
from remote_iface.hb_compat.external import TopicSpecs
from remote_iface.hb_compat.external_dispatch import ExternalEventDispatcher as _Dispatcher
from remote_iface.hb_compat.messages import compat_type_for, normalize_request
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway as CompatMQTTGateway
from remote_iface.hb_compat.mqtt_gateway import normalize_namespace

if TYPE_CHECKING:
    from collections.abc import Callable

    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway


class _Bound:
    """Remember the upstream constructor arguments and default start/stop to them."""

    #: Start right after construction when the bound gateway is already running.
    _start_on_construct: ClassVar[bool] = True

    _hb_app: Any
    _gateway: Any
    _core_gateway: CoreMQTTGateway
    _compat_started: bool = False

    def _bind(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._hb_app = hb_app
        self._gateway = gateway
        self._core_gateway = gateway.gateway if isinstance(gateway, CompatMQTTGateway) else gateway
        self._compat_started = False

    def _start_if_running(self) -> None:
        """Make the instance usable immediately when the gateway is already running."""
        if self._start_on_construct and self._core_gateway.is_running():
            # The gateway owns it from now on, so its stop()/restart() tears it down.
            self._core_gateway.adopt_component(self)
            self.start()

    def _topic_prefix(self, gateway: CoreMQTTGateway) -> str:
        """Upstream ``TopicSpecs.PREFIX``: ``{namespace}/{instance_id}``."""
        return TopicSpecs.PREFIX.format(
            namespace=normalize_namespace(gateway._config.namespace),  # noqa: SLF001
            instance_id=gateway.app.instance_id,
        )

    def start(self, gateway: CoreMQTTGateway | None = None) -> None:
        """Start once; later calls are no-ops until ``stop()``."""
        if self._compat_started:
            return
        super().start(gateway or self._core_gateway)  # type: ignore[misc]
        self._compat_started = True

    def stop(self, gateway: CoreMQTTGateway | None = None) -> None:
        super().stop(gateway or self._core_gateway)  # type: ignore[misc]
        self._compat_started = False


class MQTTCommands(_Bound, _CoreCommands):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreCommands.__init__(self, self._core_gateway.app)
        self._start_if_running()

    def _request_type(self, internal_type: type) -> type:
        return compat_type_for(internal_type)

    def _wrap_handler(self, handler: Callable[[Any], Any]) -> Callable[[Any], Any]:
        """Fill nullable compat request fields before the core handler runs."""

        @functools.wraps(handler)
        def _normalized(request: Any) -> Any:
            return handler(normalize_request(request))

        return _normalized


class MQTTMarketEventForwarder(_Bound, _CoreForwarder):
    _start_on_construct: ClassVar[bool] = False
    _topic_suffix: str = TopicSpecs.INTERNAL_EVENTS

    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreForwarder.__init__(self)


class MQTTNotifier(_Bound, _CoreNotifier):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreNotifier.__init__(self)
        self._start_if_running()


class MQTTStatusUpdates(_Bound, _CoreStatus):
    _topic_suffix: str = TopicSpecs.STATUS_UPDATES

    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreStatus.__init__(self)
        self._start_if_running()

    def add_msg_to_queue(self, msg: str, msg_type: str = "hbapp") -> None:
        """Upstream public API: publish a status update (dropped until started)."""
        self._on_status_event(msg, msg_type)


class MQTTLogHandler(_Bound, _CoreLogHandler):
    # Upstream never attaches the handler by itself; loggers are patched explicitly
    # (``attach()`` / ``MQTTGateway.patch_loggers``), so do not hook the root logger.
    _attach_root: bool = False

    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreLogHandler.__init__(self)
        self._start_if_running()


class MQTTExternalEvents(_Bound, _Dispatcher):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _Dispatcher.__init__(self)
        self._start_if_running()
