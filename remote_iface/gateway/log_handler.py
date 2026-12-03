"""MQTTLogHandler: logging.Handler that publishes log records to the log MQTT topic."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from remote_iface.hb_compat.logging_compat import get_logger
from remote_iface.protocols.messages import LogMessage

if TYPE_CHECKING:
    from collections.abc import Iterable

    from remote_iface._commlib.wrappers.publisher import Publisher
    from remote_iface.gateway.gateway import MQTTGateway

_TOPIC_LOG = "/log"
_logger = get_logger(__name__)


class MQTTLogHandler(logging.Handler):
    """Gateway component and logging.Handler that forwards log records over MQTT.

    On start(), attaches itself to the root logger. On emit(), builds a LogMessage
    dataclass and publishes it. Exceptions in emit() are suppressed — a broken broker
    must never affect logging infrastructure.
    """

    def __init__(self) -> None:
        super().__init__()
        self._publisher: Publisher | None = None
        # Loggers the handler is attached to right now (cleared by stop()).
        self._attached: set[str] = set()
        # Configured logger names (attach()); survive stop() so a restart re-attaches
        # them instead of silently losing the patch_loggers() configuration.
        self._configured: set[str] = set()

    # ------------------------------------------------------------------
    # Component protocol
    # ------------------------------------------------------------------

    def start(self, gateway: MQTTGateway) -> None:
        """Create Publisher and attach to root logger if enable_log_handler is set."""
        if not gateway._config.enable_log_handler:  # noqa: SLF001
            return
        nc = gateway._node_context  # noqa: SLF001
        prefix = self._topic_prefix(gateway)
        self._publisher = nc.create_publisher(topic=f"{prefix}{_TOPIC_LOG}", msg_type=LogMessage)
        gateway._endpoints.append(self._publisher)  # noqa: SLF001
        if self._attach_root:
            logging.getLogger().addHandler(self)
        # Restore the configured loggers (the root flag is the "" name).
        self.attach(sorted(self._configured))

    #: Attach to the root logger on start() (hook: hb_compat attaches via ``attach()`` only).
    _attach_root: bool = True

    def _topic_prefix(self, gateway: MQTTGateway) -> str:
        """Topic prefix (hook: the hb_compat layer adds the instance id)."""
        return gateway._config.namespace  # noqa: SLF001

    def stop(self, gateway: MQTTGateway) -> None:
        """Remove from root and all attached loggers, and stop Publisher."""
        logging.getLogger().removeHandler(self)
        for name in self._attached:
            logging.getLogger(name).removeHandler(self)
        self._attached.clear()
        if self._publisher is not None:
            try:
                self._publisher.stop()
            except Exception as exc:  # noqa: BLE001
                _logger.debug("MQTTLogHandler: publisher stop raised (ignored): %s", exc)
            if self._publisher in gateway._endpoints:  # noqa: SLF001
                gateway._endpoints.remove(self._publisher)  # noqa: SLF001
            self._publisher = None

    def attach(self, logger_names: Iterable[str]) -> None:
        """Idempotently attach this handler to the named loggers.

        Each logger gets ``removeHandler(self)`` then ``addHandler(self)``, so repeated
        calls never duplicate the handler. Names are detached by stop() and re-attached
        by the next start().
        Allowed before start(): the handler is attached but emit() drops records until
        a publisher exists (start() with enable_log_handler).
        """
        for name in logger_names:
            target = logging.getLogger(name)
            target.removeHandler(self)
            target.addHandler(self)
            self._attached.add(name)
            self._configured.add(name)

    # ------------------------------------------------------------------
    # logging.Handler
    # ------------------------------------------------------------------

    def emit(self, record: logging.LogRecord) -> None:
        """Publish a log record over MQTT. All exceptions are suppressed."""
        try:
            if self._publisher is None:
                return
            payload = LogMessage(
                timestamp=record.created,
                msg=self.format(record),
                level_no=record.levelno,
                level_name=record.levelname,
                logger_name=record.name,
            )
            self._publisher.publish(payload)
        except Exception:  # noqa: BLE001
            pass
