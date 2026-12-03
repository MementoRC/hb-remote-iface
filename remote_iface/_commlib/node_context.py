"""NodeContext: owns a single aiomqtt.Client connection loop.

This is the ONLY file (along with transport.py) permitted to import aiomqtt.
All wrappers receive registration hooks via _bind() and must not import aiomqtt directly.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
import typing
from typing import TYPE_CHECKING, Any

from remote_iface._commlib.serialization import make_primitive, to_data
from remote_iface._commlib.wrappers.publisher import Publisher
from remote_iface._commlib.wrappers.rpc_service import RPCService
from remote_iface._commlib.wrappers.subscriber import Subscriber
from remote_iface.hb_compat.logging_compat import get_logger

if TYPE_CHECKING:
    from collections.abc import Callable

    import aiomqtt

    from remote_iface._commlib.transport import TransportFactory
    from remote_iface._commlib.wrappers.endpoint import Endpoint
    from remote_iface.hb_compat.event_bus_adapter import EventBusAdapter

_logger = get_logger("remote_iface.NodeContext")

_RECONNECT_INTERVAL_S = 5.0
#: Upstream ``MQTT_STATUS_CODE.ERROR`` for replies that cannot be encoded.
_RPC_ERROR_STATUS = 400


class NodeContext:
    """Owns a single aiomqtt connection, creates wrappers, manages shared lifecycle.

    Replaces the commlib-Node-on-a-thread model with a single aiomqtt.Client run as an
    asyncio.Task on the caller's event loop (design mirrors upstream's validated
    MQTTGateway._run(), hummingbot/remote_iface/mqtt.py:540-580).
    """

    def __init__(self, *, node_name: str, transport_factory: TransportFactory) -> None:
        self._node_name: str = node_name
        self._transport_factory: TransportFactory = transport_factory
        self._wrappers: list[Endpoint] = []
        self._started: bool = False
        # Serializes start()/stop() so concurrent transitions cannot interleave.
        self._lifecycle_lock: asyncio.Lock = asyncio.Lock()

        # Deferred import to avoid a circular import: hb_compat/__init__.py ->
        # factory.py -> gateway/gateway.py -> _commlib.node_context (this module). A
        # top-level `from remote_iface.hb_compat.event_bus_adapter import EventBusAdapter`
        # would trigger that cycle whenever this module is imported before hb_compat has
        # finished initializing (e.g. `import remote_iface._commlib.node_context` directly).
        from remote_iface.hb_compat.event_bus_adapter import EventBusAdapter

        self._event_bus: EventBusAdapter = EventBusAdapter()

        self._loop: asyncio.AbstractEventLoop | None = None
        self._run_task: asyncio.Task[None] | None = None
        self._stopped: asyncio.Event = asyncio.Event()
        self._connected: bool = False
        self._outgoing: asyncio.Queue[tuple[str, bytes, int]] = asyncio.Queue()
        # Outgoing enqueues are accepted only between start() and the beginning of stop();
        # the lock makes the accept-check and the enqueue atomic w.r.t. stop().
        self._accepting: bool = False
        self._accept_lock: threading.Lock = threading.Lock()
        # Live aiomqtt client while connected, and the topics already subscribed on it.
        self._client: Any = None
        self._live_topics: set[str] = set()
        self._bg_tasks: set[asyncio.Task[None]] = set()
        # Pub/Sub callbacks keyed by topic pattern (supports +/# wildcards).
        self._sub_callbacks: dict[str, list[Callable[[Any, str], None]]] = {}
        # RPC handlers keyed by exact command topic.
        self._command_table: dict[str, tuple[type, Callable[[Any], Any]]] = {}

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Bind pending wrappers, launch the connection loop as a background task.

        Lifecycle transitions are serialized: a concurrent ``start()`` waits for the one
        in flight and then sees ``_started`` already set, so only one connection task
        ever exists and ``stop()`` always holds the handle of the live one.
        """
        async with self._lifecycle_lock:
            if self._started:
                return
            self._loop = asyncio.get_running_loop()
            self._stopped.clear()
            with self._accept_lock:
                self._accepting = True
            self._run_task = self._loop.create_task(
                self._run(), name=f"mqtt-nodecontext-{self._node_name}"
            )
            await asyncio.sleep(0)
            self._started = True

    async def stop(self) -> None:
        """Cancel the connection loop and wait for it to exit.

        Outgoing enqueues are rejected from the moment shutdown begins, and anything
        still queued is discarded, so nothing is replayed by a later ``start()``.
        """
        async with self._lifecycle_lock:
            await self._stop_locked()

    async def _stop_locked(self) -> None:
        if not self._started:
            return
        with self._accept_lock:
            self._accepting = False
        self._stopped.set()
        if self._run_task is not None:
            self._run_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._run_task
            self._run_task = None
        for task in list(self._bg_tasks):
            task.cancel()
        self._bg_tasks.clear()
        while not self._outgoing.empty():
            self._outgoing.get_nowait()
        self._connected = False
        self._started = False

    async def _run(self) -> None:
        """Connect, subscribe, run drain/dispatch tasks; reconnect on MqttError."""
        import aiomqtt  # aiomqtt import boundary

        while not self._stopped.is_set():
            tasks: list[asyncio.Task[None]] = []
            try:
                assert self._loop is not None, "_run() invoked before start() set self._loop"
                client = typing.cast("aiomqtt.Client", self._transport_factory())
                async with client:
                    self._connected = True
                    self._live_topics.clear()
                    self._client = client
                    for topic in self._desired_subscriptions():
                        await self._ensure_subscribed(topic)
                    tasks = [
                        self._loop.create_task(self._drain_outgoing(client)),
                        self._loop.create_task(self._dispatch_incoming(client)),
                    ]
                    done, _pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
                    for t in done:
                        exc = t.exception()
                        if exc is not None:
                            raise exc
            except asyncio.CancelledError:
                raise
            except aiomqtt.MqttError as exc:
                _logger.warning(
                    "NodeContext(%r): MQTT disconnected: %s — reconnecting in %.1fs",
                    self._node_name,
                    exc,
                    _RECONNECT_INTERVAL_S,
                )
            except Exception as exc:  # noqa: BLE001
                _logger.error(
                    "NodeContext(%r): connection error: %s: %s — reconnecting in %.1fs",
                    self._node_name,
                    type(exc).__name__,
                    exc,
                    _RECONNECT_INTERVAL_S,
                )
            finally:
                self._connected = False
                self._client = None
                self._live_topics.clear()
                for t in tasks:
                    t.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)

            if self._stopped.is_set():
                break
            await asyncio.sleep(_RECONNECT_INTERVAL_S)

    def _desired_subscriptions(self) -> list[str]:
        return list(self._sub_callbacks.keys()) + list(self._command_table.keys())

    async def _ensure_subscribed(self, topic: str) -> None:
        """Subscribe *topic* on the live client once per connection (loop thread only)."""
        client = self._client
        if client is None or topic in self._live_topics:
            return
        self._live_topics.add(topic)
        try:
            # RPC command topics subscribe at QoS 1 (clients publish commands at QoS 1;
            # a QoS 0 subscription would downgrade delivery). Pub/Sub stays at QoS 0.
            qos = 1 if topic in self._command_table else 0
            await client.subscribe(topic, qos=qos)
        except BaseException:
            self._live_topics.discard(topic)
            raise

    def _subscribe_live(self, topic: str) -> None:
        """Apply a newly registered *topic* to the live connection (any thread).

        Registrations made while connected only touch the callback tables; without this
        the broker would not deliver anything until the next reconnect. The subscribe
        runs on the loop that owns the connection. While disconnected this is a no-op:
        ``_run`` subscribes every registered topic on (re)connect.
        """
        loop = self._loop
        if loop is None or self._client is None or loop.is_closed():
            return
        loop.call_soon_threadsafe(self._spawn_subscribe, topic)

    def _spawn_subscribe(self, topic: str) -> None:
        if self._client is None or self._loop is None or topic in self._live_topics:
            return
        task = self._loop.create_task(self._ensure_subscribed(topic))
        self._bg_tasks.add(task)
        task.add_done_callback(self._on_subscribe_done)

    def _on_subscribe_done(self, task: asyncio.Task[None]) -> None:
        self._bg_tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            _logger.warning(
                "NodeContext(%r): live subscribe failed (retried on reconnect): %s",
                self._node_name,
                task.exception(),
            )

    async def _drain_outgoing(self, client: Any) -> None:
        while True:
            topic, payload, qos = await self._outgoing.get()
            await client.publish(topic, payload=payload, qos=qos)

    async def _dispatch_incoming(self, client: Any) -> None:
        async for message in client.messages:
            topic = str(message.topic)
            try:
                data = json.loads(message.payload)
            except (ValueError, TypeError):
                _logger.debug(
                    "NodeContext(%r): dropping malformed JSON payload on %r",
                    self._node_name,
                    topic,
                    exc_info=True,
                )
                continue

            if topic in self._command_table:
                # Dispatch inline on the event loop thread — cheap (dict lookups + type
                # coercion). The actual handler call is submitted onto RPCService's OWN
                # bounded executor by handler() below, so this never blocks the loop and
                # never routes through the process-wide default executor (avoids the
                # double-hop where a default-executor thread sits blocked on .result()
                # while the real work runs on a second, unrelated pool).
                self._dispatch_rpc(topic, data)
                continue

            # Fan out to EVERY matching subscription: an exact-topic listener must not
            # shadow an overlapping wildcard one (e.g. the external-events dispatcher).
            callbacks = [
                cb
                for pattern, registered in list(self._sub_callbacks.items())
                if self._topic_matches(pattern, topic)
                for cb in registered
            ]
            for cb in callbacks:
                try:
                    cb(data, topic)
                except Exception:  # noqa: BLE001
                    _logger.error(
                        "NodeContext(%r): subscriber callback raised on %r",
                        self._node_name,
                        topic,
                        exc_info=True,
                    )

    def _dispatch_rpc(self, topic: str, payload: dict[str, Any]) -> None:
        """Runs inline on the event loop thread — request coercion is cheap, and the
        handler call itself is offloaded to RPCService's own bounded executor via
        `handler(request)`, which returns a concurrent.futures.Future immediately rather
        than blocking (see RPCService._dispatch). Reply-publishing happens in
        _on_rpc_future_done, invoked from the executor thread once the handler completes.
        """
        msg_type, handler = self._command_table[topic]
        header = payload.get("header", {}) if isinstance(payload, dict) else {}
        data = payload.get("data", {}) if isinstance(payload, dict) else {}
        reply_to = header.get("reply_to") if isinstance(header, dict) else None
        try:
            request = (
                msg_type.model_validate(data or {})
                if hasattr(msg_type, "model_validate")
                else msg_type(**(data or {}))
            )
            future = handler(request)
        except Exception:  # noqa: BLE001
            _logger.error(
                "NodeContext(%r): RPC handler raised on %r", self._node_name, topic, exc_info=True
            )
            return
        if reply_to:
            future.add_done_callback(
                lambda fut, _topic=topic, _reply_to=reply_to: self._on_rpc_future_done(
                    fut, _topic, _reply_to
                )
            )

    def _on_rpc_future_done(self, future: Any, topic: str, reply_to: str) -> None:
        """Completion callback for an RPC handler Future — runs on the RPCService's OWN
        executor thread (not the event loop thread), so _enqueue_outgoing's thread-safe
        call_soon_threadsafe path is required here.
        """
        try:
            response = future.result()
        except Exception:  # noqa: BLE001
            _logger.error(
                "NodeContext(%r): RPC handler raised on %r", self._node_name, topic, exc_info=True
            )
            return
        try:
            body = self._wrap_response(response)
        except Exception as exc:  # noqa: BLE001
            # Never leave the client waiting: answer with a structured error instead.
            _logger.error(
                "NodeContext(%r): RPC reply on %r not encodable: %s", self._node_name, topic, exc
            )
            body = self._wrap_response(
                {"status": _RPC_ERROR_STATUS, "msg": f"reply not encodable: {exc}"}
            )
        try:
            self._enqueue_outgoing(reply_to, body, qos=1)
        except RuntimeError as exc:
            _logger.debug(
                "NodeContext(%r): RPC reply to %r dropped: %s", self._node_name, topic, exc
            )

    def _wrap_response(self, response: Any) -> bytes:
        """Build the reply envelope. Milliseconds timestamp matches upstream exactly
        (hummingbot/remote_iface/mqtt.py:647-658) — see decision-d9106708.

        Reuses serialization.to_data()'s pydantic/dataclass/dict extraction, then
        normalizes values (Decimal -> float, unknown -> str) to upstream's wire format
        via make_primitive().
        """
        data = make_primitive(to_data(response))
        body = {
            "header": {
                "reply_to": "",
                "timestamp": int(time.time() * 1000),
                "content_type": "json",
                "encoding": "utf8",
                "agent": "aiomqtt",
            },
            "data": data,
        }
        return json.dumps(body).encode("utf-8")

    @staticmethod
    def _topic_matches(pattern: str, topic: str) -> bool:
        if "+" not in pattern and "#" not in pattern:
            return pattern == topic
        p_parts = pattern.split("/")
        t_parts = topic.split("/")
        for i, p in enumerate(p_parts):
            if p == "#":
                return True
            if i >= len(t_parts):
                return False
            if p != "+" and p != t_parts[i]:
                return False
        return len(p_parts) == len(t_parts)

    def _enqueue_outgoing(self, topic: str, payload: bytes, qos: int) -> None:
        """Thread-safe enqueue — callable from the event loop thread or a worker thread
        (RPC handlers run in RPCService's owned ThreadPoolExecutor, a different thread).

        Raises ``RuntimeError`` once ``stop()`` has begun (or before ``start()``): the
        accept-check and the hand-off to the loop are atomic w.r.t. ``stop()``.
        """
        assert self._loop is not None
        with self._accept_lock:
            if not self._accepting:
                raise RuntimeError(
                    f"NodeContext({self._node_name!r}) is not accepting outgoing messages "
                    f"(stopping or stopped): dropped {topic!r}"
                )
            self._loop.call_soon_threadsafe(self._put_outgoing, (topic, payload, qos))

    def _put_outgoing(self, item: tuple[str, bytes, int]) -> None:
        """Loop-thread half of the enqueue; drops items that raced with stop()."""
        if self._accepting:
            self._outgoing.put_nowait(item)

    # ------------------------------------------------------------------
    # Factory methods (API unchanged from the commlib-based version)
    # ------------------------------------------------------------------

    def create_publisher(self, *, topic: str, msg_type: type) -> Publisher:
        wrapper = Publisher(topic=topic, msg_type=msg_type)
        wrapper._bind(self)  # noqa: SLF001
        self._wrappers.append(wrapper)
        wrapper.start()
        return wrapper

    def create_subscriber(
        self,
        *,
        topic: str,
        on_message: Callable[[Any], None],
        msg_type: type | None = None,
    ) -> Subscriber:
        wrapper = Subscriber(topic=topic, on_message=on_message, msg_type=msg_type)

        def _edge_callback(raw: Any, topic: str) -> None:
            if isinstance(raw, dict) and msg_type is not None:
                msg = (
                    msg_type.model_validate(raw)
                    if hasattr(msg_type, "model_validate")
                    else msg_type(**raw)
                )
            else:
                msg = raw
            # Expose the ACTUAL incoming topic (distinct from wrapper.topic's registered
            # pattern for wildcard subscribers) before invoking on_message.
            wrapper.last_topic = topic
            # Read the wrapper's LIVE callback (not the closed-over on_message param) so
            # Subscriber.set_callback() calls after start() actually take effect.
            wrapper.on_message(msg)

        wrapper._bind(self, _edge_callback)  # noqa: SLF001
        self._wrappers.append(wrapper)
        wrapper.start()
        return wrapper

    def create_rpc(
        self,
        *,
        rpc_name: str,
        msg_type: type,
        on_request: Callable[[Any], Any],
    ) -> RPCService:
        wrapper = RPCService(rpc_name=rpc_name, msg_type=msg_type, on_request=on_request)
        wrapper._bind(self)  # noqa: SLF001
        self._wrappers.append(wrapper)
        wrapper.start()
        return wrapper

    def is_healthy(self) -> bool:
        return self._connected

    # ------------------------------------------------------------------
    # In-process event bus (issue #13 PR1 — foundational, no call-site migration yet)
    # ------------------------------------------------------------------

    def subscribe_event(self, event_type: str, handler: Callable[[Any], None]) -> None:
        """Register ``handler`` for ``event_type`` on the internal in-process event bus.

        Pure ``EventBusAdapter`` registration — does not touch ``_sub_callbacks`` and
        creates no MQTT subscription.
        """
        self._event_bus.subscribe(event_type, handler)

    def publish_event(self, event_type: str, payload: Any) -> None:
        """Publish ``payload`` for ``event_type`` on the internal in-process event bus."""
        self._event_bus.publish(event_type, payload)

    def unsubscribe_event(self, event_type: str, handler: Callable[[Any], None]) -> None:
        """Deregister ``handler`` for ``event_type`` from the internal in-process event bus.

        Pure ``EventBusAdapter`` deregistration — does not touch ``_sub_callbacks``.
        """
        self._event_bus.unsubscribe(event_type, handler)
