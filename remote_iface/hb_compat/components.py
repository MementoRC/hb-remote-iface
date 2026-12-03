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
import sys
import time
from dataclasses import asdict, is_dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, cast

from remote_iface.gateway.commands import MQTTCommands as _CoreCommands
from remote_iface.gateway.log_handler import MQTTLogHandler as _CoreLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder as _CoreForwarder
from remote_iface.gateway.notifier import MQTTNotifier as _CoreNotifier
from remote_iface.gateway.status import MQTTStatusUpdates as _CoreStatus
from remote_iface.hb_compat.external import TopicSpecs
from remote_iface.hb_compat.external_dispatch import ExternalEventDispatcher as _Dispatcher
from remote_iface.hb_compat.logging_compat import get_logger
from remote_iface.hb_compat.messages import InternalEventMessage, compat_type_for, normalize_request
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway as CompatMQTTGateway
from remote_iface.hb_compat.mqtt_gateway import normalize_namespace

if TYPE_CHECKING:
    from collections.abc import Callable

    from remote_iface.gateway.gateway import MQTTGateway as CoreMQTTGateway

_logger = get_logger(__name__)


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


#: Market events forwarded upstream (``MQTTMarketEventForwarder._market_event_pairs``).
_FORWARDED_MARKET_EVENTS: tuple[str, ...] = (
    "BuyOrderCreated",
    "BuyOrderCompleted",
    "SellOrderCreated",
    "SellOrderCompleted",
    "OrderFilled",
    "OrderFailure",
    "OrderCancelled",
    "OrderExpired",
    "FundingPaymentCompleted",
    "RangePositionLiquidityAdded",
    "RangePositionLiquidityRemoved",
    "RangePositionUpdateFailure",
)


def _host_attr(module: str, name: str) -> Any:
    """Look up *name* in a host module that is ALREADY loaded (never imports it).

    The package must not import ``hummingbot`` (ADR 0001); a running host has its event
    classes in ``sys.modules`` already, so reading them there is duck-typing, not importing.
    """
    return getattr(sys.modules.get(module), name, None)


class _SourceInfoListener:
    """Pure-python stand-in for the host's ``SourceInfoEventForwarder`` listener."""

    current_event_tag: int = 0
    current_event_caller: Any = None

    def __init__(self, to_function: Callable[[int, Any, Any], None]) -> None:
        self._to_function = to_function

    def __call__(self, arg: Any) -> None:
        self._to_function(self.current_event_tag, self.current_event_caller, arg)


def _primitivize(val: Any) -> Any:
    """Upstream ``_primitivize_event_value``: Decimal -> float, fees via ``to_json()``."""
    if isinstance(val, dict):
        return {k: _primitivize(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_primitivize(v) for v in val]
    if isinstance(val, Decimal):
        return float(val)
    if callable(getattr(val, "to_json", None)):
        return _primitivize(val.to_json())
    return val


class MQTTMarketEventForwarder(_Bound, _CoreForwarder):
    """Forward the host's market events like upstream: listen on ``hb_app.markets``.

    ``subscribe_now`` registers a listener with every connector in ``hb_app.markets``
    (duck-typed ``add_listener`` / ``remove_listener``), and ``stop`` removes them again.
    The adapter's private callback list is NOT used: market events never reach it.
    """

    _start_on_construct: ClassVar[bool] = False
    _topic_suffix: str = TopicSpecs.INTERNAL_EVENTS

    def __init__(self, hb_app: Any, gateway: CompatMQTTGateway | CoreMQTTGateway) -> None:
        self._bind(hb_app, gateway)
        _CoreForwarder.__init__(self)
        self._host_registrations: list[tuple[Any, Any, Any]] = []
        self._event_types: dict[int, str] = {}

    def subscribe_now(self, app: Any) -> None:
        """Listen on every connector in ``hb_app.markets`` (idempotent, as upstream's
        forwarder is created once markets are initialized)."""
        if self._publisher is None:
            _logger.debug("MQTTMarketEventForwarder: subscribe_now ignored: not started")
            return
        if self._subscribed:
            return
        market_event = _host_attr("hummingbot.core.event.events", "MarketEvent")
        markets_of = getattr(getattr(self._hb_app, "markets", None), "values", None)
        if market_event is None or markets_of is None:
            _logger.warning("MQTTMarketEventForwarder: host markets/MarketEvent unavailable")
            return
        factory = (
            _host_attr("hummingbot.core.event.event_forwarder", "SourceInfoEventForwarder")
            or _SourceInfoListener
        )
        listener = factory(self._send_mqtt_event)
        tags = [getattr(market_event, name) for name in _FORWARDED_MARKET_EVENTS]
        self._event_types = {tag.value: tag.name for tag in tags}
        for market in list(markets_of()):
            for tag in tags:
                market.add_listener(tag, listener)
                self._host_registrations.append((market, tag, listener))
        self._subscribed = bool(self._host_registrations)

    def stop(self, gateway: CoreMQTTGateway | None = None) -> None:
        """Remove the host listeners, then stop the publisher."""
        for market, tag, listener in self._host_registrations:
            try:
                market.remove_listener(tag, listener)
            except Exception as exc:  # noqa: BLE001
                _logger.debug("MQTTMarketEventForwarder: remove_listener raised: %s", exc)
        self._host_registrations.clear()
        super().stop(gateway)

    def _send_mqtt_event(self, event_tag: int, _pubsub: Any, event: Any) -> None:
        """Publish a market event in upstream's ``InternalEventMessage`` shape."""
        if self._publisher is None:
            return
        if is_dataclass(event) and not isinstance(event, type):
            data = asdict(event)
        elif isinstance(event, tuple) and hasattr(event, "_fields"):
            data = cast("Any", event)._asdict()
        else:
            try:
                data = dict(event)
            except (TypeError, ValueError):
                data = {}
        timestamp = data.pop("timestamp", None)
        if timestamp is None:
            timestamp = time.time()
        for key in ("type", "order_type", "trade_type"):
            if key in data:
                data[key] = str(data[key])
        try:
            self._publisher.publish(
                InternalEventMessage(
                    timestamp=int(timestamp),
                    type=self._event_types.get(event_tag, "Unknown"),
                    data=_primitivize(data),
                )
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning("MQTTMarketEventForwarder: publish failed: %s", exc)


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
