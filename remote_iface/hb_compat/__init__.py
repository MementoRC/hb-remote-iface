"""Host-side compatibility layer for hb-remote-iface.

This module provides the adapter and factory that wire any object satisfying
``HummingbotAppProtocol`` into the gateway without the sub-package taking a
hard dependency on the host application (no ``hummingbot.*`` imports here).

Pattern mirrors ``strategy_framework.hb_compat.OrchestratorAdapter`` from the
hb-strategy-framework sub-package.

It also re-exports the public names of upstream ``hummingbot.remote_iface.mqtt`` and
``hummingbot.remote_iface.messages`` (messages live in ``hb_compat.messages``).

Typical usage::

    from remote_iface.hb_compat import create_gateway

    gw = create_gateway(app=hb_app_instance)
    await gw.start()
"""

from remote_iface.hb_compat.adapter import HummingbotAppAdapter
from remote_iface.hb_compat.components import (
    MQTTCommands,
    MQTTExternalEvents,
    MQTTLogHandler,
    MQTTMarketEventForwarder,
    MQTTNotifier,
    MQTTStatusUpdates,
)
from remote_iface.hb_compat.event_bus_adapter import EventBusAdapter
from remote_iface.hb_compat.external import (
    CommandTopicSpecs,
    EEventListenerFactory,
    EEventQueueFactory,
    ETopicListener,
    ETopicListenerFactory,
    ETopicQueueFactory,
    ExternalEventFactory,
    ExternalTopicFactory,
    TopicSpecs,
)
from remote_iface.hb_compat.factory import create_gateway
from remote_iface.hb_compat.logging_compat import NETWORK, HummingbotLogger, get_logger
from remote_iface.hb_compat.messages import (
    MQTT_STATUS_CODE,
    BalanceLimitCommandMessage,
    BalancePaperCommandMessage,
    ConfigCommandMessage,
    ExternalEventMessage,
    HistoryCommandMessage,
    ImportCommandMessage,
    InternalEventMessage,
    LogMessage,
    NotifyMessage,
    PubSubMessage,
    RPCMessage,
    StartCommandMessage,
    StatusCommandMessage,
    StatusUpdateMessage,
    StopCommandMessage,
)
from remote_iface.hb_compat.mqtt_gateway import MQTTGateway
from remote_iface.hb_compat.publishers import EMTopicPublisher, ETopicPublisher

__all__ = [
    "MQTT_STATUS_CODE",
    "NETWORK",
    "BalanceLimitCommandMessage",
    "BalancePaperCommandMessage",
    "CommandTopicSpecs",
    "ConfigCommandMessage",
    "EEventListenerFactory",
    "EEventQueueFactory",
    "EMTopicPublisher",
    "ETopicListener",
    "ETopicListenerFactory",
    "ETopicPublisher",
    "ETopicQueueFactory",
    "EventBusAdapter",
    "ExternalEventFactory",
    "ExternalEventMessage",
    "ExternalTopicFactory",
    "HistoryCommandMessage",
    "HummingbotAppAdapter",
    "HummingbotLogger",
    "ImportCommandMessage",
    "InternalEventMessage",
    "LogMessage",
    "MQTTCommands",
    "MQTTExternalEvents",
    "MQTTGateway",
    "MQTTLogHandler",
    "MQTTMarketEventForwarder",
    "MQTTNotifier",
    "MQTTStatusUpdates",
    "NotifyMessage",
    "PubSubMessage",
    "RPCMessage",
    "StartCommandMessage",
    "StatusCommandMessage",
    "StatusUpdateMessage",
    "StopCommandMessage",
    "TopicSpecs",
    "create_gateway",
    "get_logger",
]
