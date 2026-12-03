"""Parity tests for hb_compat.messages (pydantic) vs upstream shapes and internal dataclasses."""

from __future__ import annotations

import dataclasses

import pytest
from pydantic import BaseModel, ValidationError

from remote_iface.hb_compat import messages as m
from remote_iface.protocols import messages as internal

pytestmark = pytest.mark.unit

RPC_CLASSES = [
    m.StartCommandMessage,
    m.StopCommandMessage,
    m.ConfigCommandMessage,
    m.ImportCommandMessage,
    m.StatusCommandMessage,
    m.HistoryCommandMessage,
    m.BalanceLimitCommandMessage,
    m.BalancePaperCommandMessage,
]
PUBSUB_CLASSES = [
    m.NotifyMessage,
    m.StatusUpdateMessage,
    m.InternalEventMessage,
    m.LogMessage,
    m.ExternalEventMessage,
]

UPSTREAM_DEFAULTS = {
    m.NotifyMessage: {"seq": 0, "timestamp": -1, "msg": ""},
    m.StatusUpdateMessage: {"timestamp": -1, "type": "", "msg": ""},
    m.InternalEventMessage: {"timestamp": -1, "type": "ievent", "data": {}},
    m.LogMessage: {
        "timestamp": 0.0,
        "msg": "",
        "level_no": 0,
        "level_name": "",
        "logger_name": "",
    },
    m.ExternalEventMessage: {"timestamp": -1, "sequence": 0, "type": "eevent", "data": {}},
    m.StartCommandMessage.Request: {
        "log_level": None,
        "script": None,
        "conf": None,
        "is_quickstart": False,
        "async_backend": True,
    },
    m.StartCommandMessage.Response: {"status": 200, "msg": ""},
    m.StopCommandMessage.Request: {"skip_order_cancellation": False, "async_backend": True},
    m.StopCommandMessage.Response: {"status": 200, "msg": ""},
    m.ConfigCommandMessage.Request: {"params": []},
    m.ConfigCommandMessage.Response: {"changes": [], "config": {}, "status": 200, "msg": ""},
    m.ImportCommandMessage.Response: {"status": 200, "msg": ""},
    m.StatusCommandMessage.Request: {"async_backend": True},
    m.StatusCommandMessage.Response: {"status": 200, "msg": "", "data": ""},
    m.HistoryCommandMessage.Request: {
        "days": 0,
        "verbose": False,
        "precision": None,
        "async_backend": True,
    },
    m.HistoryCommandMessage.Response: {"status": 200, "msg": "", "trades": []},
    m.BalanceLimitCommandMessage.Response: {"status": 200, "msg": "", "data": ""},
    m.BalancePaperCommandMessage.Response: {"status": 200, "msg": "", "data": ""},
}


@pytest.mark.parametrize(("cls", "expected"), list(UPSTREAM_DEFAULTS.items()))
def test_default_model_dump_matches_upstream(cls: type[BaseModel], expected: dict) -> None:
    assert cls().model_dump() == expected


def test_status_code_values_match_internal() -> None:
    assert m.MQTT_STATUS_CODE.SUCCESS == internal.MQTTStatusCode.SUCCESS == 200
    assert m.MQTT_STATUS_CODE.ERROR == internal.MQTTStatusCode.ERROR == 400


def test_base_classes_are_pydantic() -> None:
    assert issubclass(m.PubSubMessage, BaseModel)
    assert issubclass(m.RPCMessage, BaseModel)
    assert issubclass(m.RPCMessage.Request, BaseModel)
    assert issubclass(m.RPCMessage.Response, BaseModel)
    for cls in PUBSUB_CLASSES:
        assert issubclass(cls, m.PubSubMessage)
    for cls in RPC_CLASSES:
        assert issubclass(cls, m.RPCMessage)
        assert issubclass(cls.Request, m.RPCMessage.Request)
        assert issubclass(cls.Response, m.RPCMessage.Response)


@pytest.mark.parametrize(
    "cls",
    [
        m.ImportCommandMessage.Request,
        m.BalanceLimitCommandMessage.Request,
        m.BalancePaperCommandMessage.Request,
    ],
)
def test_required_request_fields_validate(cls: type[BaseModel]) -> None:
    with pytest.raises(ValidationError):
        cls()


def test_required_request_fields_accept_values() -> None:
    assert m.ImportCommandMessage.Request(strategy="pmm").model_dump() == {"strategy": "pmm"}
    req = m.BalanceLimitCommandMessage.Request(exchange="binance", asset="BTC", amount="1.5")
    assert req.model_dump() == {"exchange": "binance", "asset": "BTC", "amount": 1.5}
    assert m.BalancePaperCommandMessage.Request(asset="USDT", amount=10).amount == 10.0


def test_config_params_are_tuples_and_validated() -> None:
    req = m.ConfigCommandMessage.Request(params=[["a", 1]])
    assert req.params == [("a", 1)]
    with pytest.raises(ValidationError):
        m.ConfigCommandMessage.Request(params=[["only-one"]])


def test_optional_fields_accept_none() -> None:
    assert m.NotifyMessage(seq=None, timestamp=None, msg=None).model_dump() == {
        "seq": None,
        "timestamp": None,
        "msg": None,
    }
    with pytest.raises(ValidationError):
        m.LogMessage(level_no="x")  # type: ignore[arg-type]


def test_defaults_not_shared_between_instances() -> None:
    a, b = m.ExternalEventMessage(), m.ExternalEventMessage()
    assert a.data is not None
    a.data["k"] = 1
    assert b.data == {}


def _internal_instances() -> list[object]:
    return [
        internal.NotifyMessage(seq=3, timestamp=10, msg="hi"),
        internal.StatusUpdateMessage(timestamp=1, type="s", msg="ok"),
        internal.InternalEventMessage(timestamp=1, type="t", data={"a": 1}),
        internal.LogMessage(
            timestamp=1.5, msg="m", level_no=20, level_name="INFO", logger_name="x"
        ),
        internal.ExternalEventMessage(timestamp=1, sequence=2, type="e", data={"a": 1}),
        internal.StartCommandMessage.Request(log_level="INFO", script="s.py", conf="c.yml"),
        internal.StartCommandMessage.Response(status=200, msg="started"),
        internal.StopCommandMessage.Request(skip_order_cancellation=True, async_backend=True),
        internal.StopCommandMessage.Response(status=400, msg="err"),
        internal.ConfigCommandMessage.Request(params=[("a", 1)]),
        internal.ConfigCommandMessage.Response(changes=[("a", 2)], config={"a": 2}, status=200),
        internal.ImportCommandMessage.Request(strategy="pmm"),
        internal.ImportCommandMessage.Response(status=200, msg="x"),
        internal.StatusCommandMessage.Request(async_backend=True),
        internal.StatusCommandMessage.Response(status=200, msg="x", data="d"),
        internal.HistoryCommandMessage.Request(days=2.0, verbose=True, precision=4),
        internal.HistoryCommandMessage.Response(status=200, trades=[1, 2]),
        internal.BalanceLimitCommandMessage.Request(exchange="b", asset="BTC", amount=1.0),
        internal.BalanceLimitCommandMessage.Response(status=200, data="d"),
        internal.BalancePaperCommandMessage.Request(asset="USDT", amount=5.0),
        internal.BalancePaperCommandMessage.Response(status=200, data="d"),
    ]


@pytest.mark.parametrize("obj", _internal_instances(), ids=lambda o: type(o).__qualname__)
def test_round_trip_internal_compat_internal(obj: object) -> None:
    compat = m.to_compat(obj)
    assert isinstance(compat, BaseModel)
    # Same wire field names on both sides.
    names = {f.name for f in dataclasses.fields(obj)}  # type: ignore[arg-type]
    assert set(compat.model_dump()) == names
    assert m.to_internal(compat) == obj


@pytest.mark.parametrize("cls", list(UPSTREAM_DEFAULTS))
def test_compat_defaults_convert_to_internal_and_back(cls: type[BaseModel]) -> None:
    compat = cls()
    again = m.to_compat(m.to_internal(compat))
    assert again == compat


def test_conversion_rejects_unknown_types() -> None:
    with pytest.raises(TypeError):
        m.to_internal(m.PubSubMessage())
    with pytest.raises(TypeError):
        m.to_compat(object())
