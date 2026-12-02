"""Gateway components with the in-tree ``(hb_app, gateway)`` constructor shape.

Upstream components are built as ``MQTTX(hb_app, gateway)``. The core components take
their collaborators through ``start(gateway)`` (and ``MQTTCommands`` takes the app).
Each class here subclasses the core component, accepts the upstream constructor
arguments (``gateway`` may be the compat or the core gateway) and lets ``start`` /
``stop`` default to the bound gateway, so the same instance can be registered with
``core.add_component()`` or started directly.

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from remote_iface.gateway.commands import MQTTCommands as _CoreCommands
from remote_iface.gateway.external_events import MQTTExternalEvents as _CoreExternalEvents
from remote_iface.gateway.log_handler import MQTTLogHandler as _CoreLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder as _CoreForwarder
from remote_iface.gateway.notifier import MQTTNotifier as _CoreNotifier
from remote_iface.gateway.status import MQTTStatusUpdates as _CoreStatus
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway as CompatMQTTGateway

if TYPE_CHECKING:
    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway


class _Bound:
    """Remember the upstream constructor arguments and default start/stop to them."""

    _hb_app: Any
    _gateway: Any
    _core_gateway: CoreMQTTGateway

    def _bind(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._hb_app = hb_app
        self._gateway = gateway
        self._core_gateway = gateway.gateway if isinstance(gateway, CompatMQTTGateway) else gateway

    def start(self, gateway: CoreMQTTGateway | None = None) -> None:
        super().start(gateway or self._core_gateway)  # type: ignore[misc]

    def stop(self, gateway: CoreMQTTGateway | None = None) -> None:
        super().stop(gateway or self._core_gateway)  # type: ignore[misc]


class MQTTCommands(_Bound, _CoreCommands):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreCommands.__init__(self, self._core_gateway.app)


class MQTTMarketEventForwarder(_Bound, _CoreForwarder):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreForwarder.__init__(self)


class MQTTNotifier(_Bound, _CoreNotifier):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreNotifier.__init__(self)


class MQTTStatusUpdates(_Bound, _CoreStatus):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreStatus.__init__(self)


class MQTTLogHandler(_Bound, _CoreLogHandler):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreLogHandler.__init__(self)


class MQTTExternalEvents(_Bound, _CoreExternalEvents):
    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreExternalEvents.__init__(self)
