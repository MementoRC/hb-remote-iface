"""Facade contract: ``MQTTGateway(hb_app)`` honours the host's ``mqtt_bridge`` settings.

Upstream builds its gateway purely from ``hb_app.client_config_map.mqtt_bridge``
(``MQTTBridgeConfigMap``). These tests pin that contract with a duck-typed fake host (no
``hummingbot`` import): every connection field, the namespace and every component toggle
must be picked up; explicit constructor overrides win; a disabled toggle means the
component is not installed. Self-contained so the orchestrator can mirror it.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from remote_iface.gateway.commands import MQTTCommands
from remote_iface.gateway.log_handler import MQTTLogHandler
from remote_iface.gateway.market_events import MQTTMarketEventForwarder
from remote_iface.gateway.notifier import MQTTNotifier
from remote_iface.gateway.status import MQTTStatusUpdates
from remote_iface.hb_compat import MQTTGateway
from remote_iface.hb_compat.external_dispatch import ExternalEventDispatcher
from remote_iface.protocols.config import BrokerConfig, GatewayConfig

pytestmark = pytest.mark.unit

#: Upstream ``MQTTBridgeConfigMap`` field names with NON-default values.
_NON_DEFAULT_BRIDGE: dict[str, Any] = {
    "mqtt_host": "broker.example.org",
    "mqtt_port": 8883,
    "mqtt_username": "bridge-user",
    "mqtt_password": "bridge-secret",
    "mqtt_namespace": "custom_ns",
    "mqtt_ssl": True,
    "mqtt_logger": True,
    "mqtt_notifier": True,
    "mqtt_commands": True,
    "mqtt_events": True,
    "mqtt_external_events": True,
    "mqtt_autostart": True,
}

#: toggle -> the component class that must be installed only while it is enabled.
_TOGGLE_COMPONENTS: dict[str, type] = {
    "mqtt_commands": MQTTCommands,
    "mqtt_notifier": MQTTNotifier,
    "mqtt_events": MQTTMarketEventForwarder,
    "mqtt_external_events": ExternalEventDispatcher,
    "mqtt_logger": MQTTLogHandler,
}


def _fake_host(**bridge_overrides: Any) -> SimpleNamespace:
    bridge = SimpleNamespace(**{**_NON_DEFAULT_BRIDGE, **bridge_overrides})
    return SimpleNamespace(
        instance_id="bot-1",
        client_config_map=SimpleNamespace(mqtt_bridge=bridge),
    )


def test_broker_host_comes_from_mqtt_host() -> None:
    assert MQTTGateway(_fake_host()).gateway._broker_config.host == "broker.example.org"


def test_broker_port_comes_from_mqtt_port() -> None:
    assert MQTTGateway(_fake_host()).gateway._broker_config.port == 8883


def test_broker_port_accepts_numeric_string_like_upstream_int_coercion() -> None:
    assert MQTTGateway(_fake_host(mqtt_port="8884")).gateway._broker_config.port == 8884


def test_broker_username_comes_from_mqtt_username() -> None:
    assert MQTTGateway(_fake_host()).gateway._broker_config.username == "bridge-user"


def test_broker_password_comes_from_mqtt_password() -> None:
    assert MQTTGateway(_fake_host()).gateway._broker_config.password == "bridge-secret"


def test_broker_ssl_comes_from_mqtt_ssl() -> None:
    assert MQTTGateway(_fake_host()).gateway._broker_config.ssl is True


def test_namespace_comes_from_mqtt_namespace() -> None:
    gw = MQTTGateway(_fake_host())
    assert gw.namespace == "custom_ns"
    assert gw.gateway._config.namespace == "custom_ns"


def test_namespace_trailing_separator_is_stripped_like_upstream() -> None:
    assert MQTTGateway(_fake_host(mqtt_namespace="custom_ns/")).namespace == "custom_ns"


@pytest.mark.parametrize("toggle", sorted(_TOGGLE_COMPONENTS))
def test_enabled_toggle_installs_its_component(toggle: str) -> None:
    gw = MQTTGateway(_fake_host(**{toggle: True}))
    assert gw.gateway.get_component(_TOGGLE_COMPONENTS[toggle]) is not None


@pytest.mark.parametrize("toggle", sorted(_TOGGLE_COMPONENTS))
def test_disabled_toggle_does_not_install_its_component(toggle: str) -> None:
    gw = MQTTGateway(_fake_host(**{toggle: False}))
    assert gw.gateway.get_component(_TOGGLE_COMPONENTS[toggle]) is None


@pytest.mark.parametrize("toggle", sorted(_TOGGLE_COMPONENTS))
def test_disabling_one_toggle_leaves_the_other_components_installed(toggle: str) -> None:
    gw = MQTTGateway(_fake_host(**{toggle: False}))
    others = [cls for name, cls in _TOGGLE_COMPONENTS.items() if name != toggle]
    assert all(gw.gateway.get_component(cls) is not None for cls in others)


def test_status_updates_stay_installed_because_upstream_has_no_toggle_for_them() -> None:
    all_off = {name: False for name in _TOGGLE_COMPONENTS}
    assert MQTTGateway(_fake_host(**all_off)).gateway.get_component(MQTTStatusUpdates) is not None


def test_host_without_mqtt_bridge_keeps_library_defaults() -> None:
    gw = MQTTGateway(SimpleNamespace(instance_id="bot-1"))
    assert gw.gateway._broker_config == BrokerConfig()
    assert gw.gateway._config.enable_commands is True
    assert gw.namespace == GatewayConfig().namespace


def test_explicit_broker_config_takes_precedence_over_host_settings() -> None:
    explicit = BrokerConfig(host="explicit-host", port=1999, username="u", password="p", ssl=False)
    gw = MQTTGateway(_fake_host(), broker_config=explicit)
    assert gw.gateway._broker_config == explicit


def test_explicit_config_takes_precedence_over_host_namespace_and_toggles() -> None:
    explicit = GatewayConfig(namespace="explicit_ns", enable_commands=False)
    gw = MQTTGateway(_fake_host(mqtt_commands=True), config=explicit)
    assert gw.namespace == "explicit_ns"
    assert gw.gateway.get_component(MQTTCommands) is None


def test_explicit_config_does_not_override_host_broker_settings() -> None:
    gw = MQTTGateway(_fake_host(), config=GatewayConfig(namespace="explicit_ns"))
    assert gw.gateway._broker_config.host == "broker.example.org"
