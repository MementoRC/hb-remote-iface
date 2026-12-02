"""Pydantic message models matching ``hummingbot.remote_iface.messages``.

Same class names, nested ``Request``/``Response`` models, field names, types and defaults
as upstream, so ``model_dump()`` and validation behave identically for host code that
imports them through a shim. The gateway core keeps plain dataclasses
(``remote_iface.protocols.messages``); ``to_internal`` / ``to_compat`` convert between the
two without changing the wire format (both sides serialize the same field names).

No ``hummingbot.*`` symbols are imported here.
"""

from __future__ import annotations

import dataclasses
from typing import Any

from pydantic import BaseModel

from remote_iface.protocols import messages as _internal
from remote_iface.protocols.messages import MQTTStatusCode


class MQTT_STATUS_CODE:  # noqa: N801 - upstream name
    ERROR: int = MQTTStatusCode.ERROR
    SUCCESS: int = MQTTStatusCode.SUCCESS


class PubSubMessage(BaseModel):
    """Base class for pub/sub messages (bare pydantic model, as upstream)."""


class RPCMessage(BaseModel):
    """Namespace base for RPC request/response messages."""

    class Request(BaseModel):
        pass

    class Response(BaseModel):
        pass


class NotifyMessage(PubSubMessage):
    seq: int | None = 0
    timestamp: int | None = -1
    msg: str | None = ""


class StatusUpdateMessage(PubSubMessage):
    timestamp: int | None = -1
    type: str | None = ""
    msg: str | None = ""


class InternalEventMessage(PubSubMessage):
    timestamp: int | None = -1
    type: str | None = "ievent"
    data: dict | None = {}


class LogMessage(PubSubMessage):
    timestamp: float = 0.0
    msg: str = ""
    level_no: int = 0
    level_name: str = ""
    logger_name: str = ""


class ExternalEventMessage(PubSubMessage):
    timestamp: int | None = -1
    sequence: int | None = 0
    type: str | None = "eevent"
    data: dict[str, Any] | None = {}


class StartCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        log_level: str | None = None
        script: str | None = None
        conf: str | None = None
        is_quickstart: bool | None = False
        async_backend: bool | None = True

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""


class StopCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        skip_order_cancellation: bool | None = False
        async_backend: bool | None = True

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""


class ConfigCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        params: list[tuple[str, Any]] | None = []

    class Response(RPCMessage.Response):
        changes: list[tuple[str, Any]] | None = []
        config: dict[str, Any] | None = {}
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""


class ImportCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        strategy: str

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""


class StatusCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        async_backend: bool | None = True

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""
        data: Any | None = ""


class HistoryCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        days: float | None = 0
        verbose: bool | None = False
        precision: int | None = None
        async_backend: bool | None = True

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""
        trades: list[Any] | None = []


class BalanceLimitCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        exchange: str
        asset: str
        amount: float

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""
        data: str | None = ""


class BalancePaperCommandMessage(RPCMessage):
    class Request(RPCMessage.Request):
        asset: str
        amount: float

    class Response(RPCMessage.Response):
        status: int | None = MQTT_STATUS_CODE.SUCCESS
        msg: str | None = ""
        data: str | None = ""


# ---------------------------------------------------------------------------
# Conversion compat (pydantic) <-> internal (dataclass)
# ---------------------------------------------------------------------------

_PUBSUB_NAMES = (
    "NotifyMessage",
    "StatusUpdateMessage",
    "InternalEventMessage",
    "LogMessage",
    "ExternalEventMessage",
)
_RPC_NAMES = (
    "StartCommandMessage",
    "StopCommandMessage",
    "ConfigCommandMessage",
    "ImportCommandMessage",
    "StatusCommandMessage",
    "HistoryCommandMessage",
    "BalanceLimitCommandMessage",
    "BalancePaperCommandMessage",
)


def _build_pairs() -> tuple[dict[type, type], dict[type, type]]:
    compat_to_internal: dict[type, type] = {}
    for name in _PUBSUB_NAMES:
        compat_to_internal[globals()[name]] = getattr(_internal, name)
    for name in _RPC_NAMES:
        for part in ("Request", "Response"):
            compat_to_internal[getattr(globals()[name], part)] = getattr(
                getattr(_internal, name), part
            )
    return compat_to_internal, {v: k for k, v in compat_to_internal.items()}


_TO_INTERNAL, _TO_COMPAT = _build_pairs()


def to_internal(message: BaseModel) -> Any:
    """Convert a compat pydantic message into the matching internal dataclass."""
    try:
        target = _TO_INTERNAL[type(message)]
    except KeyError:
        raise TypeError(f"No internal counterpart for {type(message).__name__!r}") from None
    # Copy field values as-is (no model_dump()): nested models inside ``Any`` fields must
    # survive the conversion untouched; serialization happens at the wire boundary.
    return target(**{f.name: getattr(message, f.name) for f in dataclasses.fields(target)})


def to_compat(message: Any) -> BaseModel:
    """Convert an internal dataclass message into the matching compat pydantic model.

    ``ConfigCommandMessage.Response.changes`` is ``list[tuple[str, Any]]`` on both sides
    (the core handler only produces ``(key, value)`` pairs); JSON pair lists given by
    other producers are accepted and normalized to tuples, which serialize identically.
    Entries that are not pairs raise ``pydantic.ValidationError``.
    """
    try:
        target = _TO_COMPAT[type(message)]
    except KeyError:
        raise TypeError(f"No compat counterpart for {type(message).__name__!r}") from None
    values = {f.name: getattr(message, f.name) for f in dataclasses.fields(message)}
    return target(**values)  # type: ignore[no-any-return]


def _field_default(field: dataclasses.Field[Any]) -> Any:
    if field.default is not dataclasses.MISSING:
        return field.default
    if field.default_factory is not dataclasses.MISSING:
        return field.default_factory()
    return None


def normalize_request(request: BaseModel) -> BaseModel:
    """Replace ``None`` in nullable compat request fields with the internal default.

    Upstream's request models are nullable, but the core handlers use the values
    directly (``len(req.params)``, ``precision`` as ``int``). Fields whose internal
    default is itself ``None`` (e.g. ``log_level``) stay ``None``.
    """
    target = _TO_INTERNAL.get(type(request))
    if target is None:
        return request
    updates: dict[str, Any] = {}
    for field in dataclasses.fields(target):
        if getattr(request, field.name, None) is None:
            default = _field_default(field)
            if default is not None:
                updates[field.name] = default
    return request.model_copy(update=updates) if updates else request


def compat_type_for(internal_type: type) -> type:
    """Return the compat pydantic model class matching an internal dataclass type."""
    try:
        return _TO_COMPAT[internal_type]
    except KeyError:
        raise TypeError(f"No compat counterpart for {internal_type.__name__!r}") from None


__all__ = [
    "MQTT_STATUS_CODE",
    "BalanceLimitCommandMessage",
    "BalancePaperCommandMessage",
    "ConfigCommandMessage",
    "ExternalEventMessage",
    "HistoryCommandMessage",
    "ImportCommandMessage",
    "InternalEventMessage",
    "LogMessage",
    "NotifyMessage",
    "PubSubMessage",
    "RPCMessage",
    "StartCommandMessage",
    "StatusCommandMessage",
    "StatusUpdateMessage",
    "StopCommandMessage",
    "compat_type_for",
    "normalize_request",
    "to_compat",
    "to_internal",
]
