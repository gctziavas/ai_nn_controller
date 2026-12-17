# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""One AIC's end of the east-west messages: requests, replies, status and events.

Publish/subscribe has no replies, and loses what is published before a peer
subscribes. So an ``Endpoint`` adds them:

- A request is sent again, with the same idempotency key, every ``retry`` s
  until a reply comes or its ``timeout`` is up.
- The receiver answers a repeat from its cache of replies, without handling
  the request twice.
- A ``long`` operation is answered ``{"ok": True, "ack": True}`` at once, and
  with its result when done. Meanwhile the requester asks every ``ack_retry``
  s, so a lost result is sent again from the cache.

Every message carries the ``lineage_id`` of the decision behind it. A request
made while handling another, or within ``bind_context(lineage_id=...)``,
carries that one's.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from ..observability import (
    GLOBAL_METRICS,
    MetricRegistry,
    bind_context,
    current_context,
    structured_log,
)
from ..protocol import EnvelopeValidationError, MessageEnvelope
from ..protocol.envelope import validate_envelope
from .bus import Bus, Message, check_name

Payload = Dict[str, Any]
HandlerResult = Union[Payload, None, "Future[Optional[Payload]]"]
Handler = Callable[[str, Payload], HandlerResult]  # (requesting AIC, payload) -> reply

RETRY_SECONDS = 1.0
ACK_RETRY_SECONDS = 5.0
CACHED_REPLIES = 500
DEFAULT_TIMEOUT = 5.0


class EastWestError(Exception):
    """A request to a peer AIC did not succeed."""


class Refused(EastWestError):
    """A handler raises it to refuse a request; ``call`` raises it on a refusal.

    ``counter``: the terms on which the handler would accept instead (a counter-offer),
    e.g. ``{"not_before": <epoch s>}``. They travel in the reply as ``counter``.
    """

    def __init__(
        self, reason: str, peer: str = "", op: str = "", counter: Optional[Payload] = None
    ):
        super().__init__(reason)
        self.reason, self.peer, self.op = reason, peer, op
        self.counter = dict(counter) if counter else None


class NoReply(EastWestError, TimeoutError):
    """No reply came in time. ``acked``: the peer acknowledged it and may still be at it."""

    def __init__(self, peer: str, op: str, timeout: float, acked: bool):
        detail = " (it acknowledged it, and may still be at it)" if acked else ""
        super().__init__(f"{peer} didn't answer {op} within {timeout:g} s{detail}")
        self.peer, self.op, self.timeout, self.acked = peer, op, timeout, acked


@dataclass
class _Pending:
    target: str
    op: str
    message: Message
    future: "Future[Payload]"
    timeout: float
    started: float
    deadline: float
    next_send: float
    acked: bool = False


class Endpoint:
    """One AIC's end of the east-west messages.

    ``name`` is the AIC's name, used in topics. ``dispatch(fn)`` runs a handler
    call; by default a thread pool of ``workers`` threads does. ``clock`` dates
    the peers' status; the waits for replies are in real time.
    """

    def __init__(
        self,
        name: str,
        bus: Bus,
        *,
        retry: float = RETRY_SECONDS,
        ack_retry: float = ACK_RETRY_SECONDS,
        cached_replies: int = CACHED_REPLIES,
        workers: int = 4,
        dispatch: Optional[Callable[[Callable[[], None]], Any]] = None,
        clock: Callable[[], float] = time.monotonic,
        metrics: MetricRegistry = GLOBAL_METRICS,
    ) -> None:
        self.name = check_name(name)
        self.bus = bus
        self._retry, self._ack_retry, self._cached_replies = retry, ack_retry, cached_replies
        self._clock = clock
        self._metrics = metrics
        self._pool: Optional[ThreadPoolExecutor] = None
        if dispatch is None:
            self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix=f"ew-{name}")
            dispatch = self._pool.submit
        self._dispatch = dispatch

        self._handlers: Dict[str, Tuple[Handler, bool, Optional[Callable[[], bool]]]] = {}
        self._status_receivers: List[Callable[[str, Payload], None]] = []
        self._event_receivers: List[Callable[[str, Payload], None]] = []

        self._lock = threading.Condition()
        self._pending: Dict[str, _Pending] = {}  # correlation id -> request awaiting its reply
        self._replies: "OrderedDict[Tuple[str, str], Payload]" = (
            OrderedDict()
        )  # (peer, key) -> reply
        self._running: Dict[Tuple[str, str], bool] = {}  # (peer, key) -> long
        self._status: Dict[str, Tuple[float, Payload]] = {}  # peer -> (when, its last status)

        self._started = False
        self._closed = False
        self._retry_thread: Optional[threading.Thread] = None
        bus.subscribe([f"to.{self.name};", "status.", "event."], self._receive)

    # ---- life ---------------------------------------------------------------

    def start(self) -> "Endpoint":
        """Start the bus and the thread that sends requests again and times them out."""
        with self._lock:
            if self._started:
                return self
            self._started = True
        self.bus.start()
        self._retry_thread = threading.Thread(
            target=self._resend_loop, name=f"ew-{self.name}-retry", daemon=True
        )
        self._retry_thread.start()
        return self

    def close(self) -> None:
        """Stop. Requests still waiting fail with NoReply."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            pending = list(self._pending.values())
            self._pending.clear()
            self._lock.notify_all()
        for request in pending:
            self._fail(request)
        if self._retry_thread is not None:
            self._retry_thread.join(timeout=2)
        if self._pool is not None:
            self._pool.shutdown(wait=False, cancel_futures=True)
        self.bus.close()

    def __enter__(self) -> "Endpoint":
        return self.start()

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # ---- requests -----------------------------------------------------------

    def request(
        self,
        target: str,
        op: str,
        payload: Optional[Payload] = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        lineage_id: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> "Future[Payload]":
        """Send ``op`` to ``target``. Returns at once with a future.

        The future's result is the reply: ``{"ok": True, ...}``, or ``{"ok":
        False, "reason": ...}`` if the peer refused (with ``"counter": {...}`` if it
        made a counter-offer). It fails with NoReply if no
        reply comes within ``timeout`` s. Its callbacks run on the bus's thread,
        so they must return quickly. Cancelling it stops the resends.
        """
        check_name(target)
        if "op" in (payload or {}):
            raise ValueError("'op' is reserved in a request's payload")
        message = self._envelope(
            "request",
            target,
            {"op": op, **(payload or {})},
            lineage_id=lineage_id or current_context().get("lineage_id"),
            idempotency_key=idempotency_key,
        )
        future: "Future[Payload]" = Future()
        future.set_running_or_notify_cancel()
        now = time.monotonic()
        request = _Pending(
            target, op, message, future, timeout, now, now + timeout, now + self._retry
        )
        with self._lock:
            if not self._started or self._closed:
                raise RuntimeError(f"east-west endpoint {self.name} is not running")
            self._pending[message["correlation_id"]] = request
            self._lock.notify_all()
        self._send(f"to.{target}", message)
        return future

    def call(
        self,
        target: str,
        op: str,
        payload: Optional[Payload] = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        lineage_id: Optional[str] = None,
    ) -> Payload:
        """``request``, waiting for the reply. Raises Refused or NoReply."""
        reply = self.request(target, op, payload, timeout=timeout, lineage_id=lineage_id).result()
        if not reply.get("ok"):
            raise Refused(
                reply.get("reason") or f"{target} refused {op}", target, op, reply.get("counter")
            )
        return reply

    # ---- status and events --------------------------------------------------

    def publish_status(self, payload: Payload) -> None:
        """Tell the peers this AIC's status. Not resent: publish it periodically."""
        self._send(f"status.{self.name}", self._envelope("status", "*", dict(payload)))

    def publish_event(self, kind: str, payload: Optional[Payload] = None) -> None:
        """Tell the peers something happened. Not resent: a peer that isn't listening misses it."""
        message = self._envelope(
            "event",
            "*",
            {"kind": kind, **(payload or {})},
            lineage_id=current_context().get("lineage_id"),
        )
        self._send(f"event.{self.name}", message)

    def on_status(self, receiver: Callable[[str, Payload], None]) -> None:
        """``receiver(peer, status)`` for every status a peer publishes. It must return quickly."""
        self._status_receivers.append(receiver)

    def on_event(self, receiver: Callable[[str, Payload], None]) -> None:
        """``receiver(peer, event)`` for every event a peer publishes. It must return quickly."""
        self._event_receivers.append(receiver)

    def status(self, peer: str, max_age: Optional[float] = None) -> Optional[Payload]:
        """``peer``'s last status. None if none came, or it is older than ``max_age`` s."""
        with self._lock:
            entry = self._status.get(peer)
        if entry is None or (max_age is not None and self._clock() - entry[0] > max_age):
            return None
        return dict(entry[1])

    def peers(self) -> Dict[str, float]:
        """Every peer heard from, and how many seconds ago its last status came."""
        now = self._clock()
        with self._lock:
            return {peer: now - when for peer, (when, _) in self._status.items()}

    # ---- handling requests --------------------------------------------------

    def handle(
        self,
        op: str,
        handler: Handler,
        *,
        long: bool = False,
        ready: Optional[Callable[[], bool]] = None,
    ) -> None:
        """Handle requests for ``op``.

        ``handler(requesting AIC, payload)`` returns the reply's fields (or None),
        or a Future of them, or raises Refused to refuse. A ``long`` operation is
        acknowledged at once and answered when the handler is done.

        While ``ready()`` is false, requests for ``op`` get no answer at all, as
        if this AIC weren't up yet: the requester sends them again.
        """
        if not op:
            raise ValueError("an operation needs a name")
        self._handlers[op] = (handler, long, ready)

    # ---- internals ----------------------------------------------------------

    def _envelope(
        self,
        message_type: str,
        target: str,
        payload: Payload,
        *,
        correlation_id: str = "",
        lineage_id: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> Message:
        return MessageEnvelope(
            message_type=message_type,
            source=self.name,
            target=target,
            correlation_id=correlation_id,
            lineage_id=lineage_id or "",
            idempotency_key=idempotency_key or "",
            payload=payload,
        ).to_dict()

    def _send(self, topic: str, message: Message) -> None:
        self._metrics.increment(
            "aic_ew_messages_total", aic=self.name, direction="out", type=message["message_type"]
        )
        self.bus.publish(topic, message)

    def _receive(self, topic: str, message: Message) -> None:
        try:
            validate_envelope(message)
        except EnvelopeValidationError as error:
            structured_log(
                "ew_message_invalid", level="WARN", aic=self.name, topic=topic, error=str(error)
            )
            return
        source, kind = message.get("source"), message.get("message_type")
        if source == self.name or not isinstance(source, str):
            return
        if kind in ("request", "reply") and message.get("target") != self.name:
            return
        self._metrics.increment(
            "aic_ew_messages_total", aic=self.name, direction="in", type=str(kind)
        )
        payload = message.get("payload") or {}
        if kind == "reply":
            self._on_reply(message, payload)
        elif kind == "request":
            self._serve(message, payload)
        elif kind == "status":
            with self._lock:
                self._status[source] = (self._clock(), payload)
            self._tell(self._status_receivers, source, payload)
        elif kind == "event":
            self._tell(self._event_receivers, source, payload)

    def _tell(
        self, receivers: List[Callable[[str, Payload], None]], source: str, payload: Payload
    ) -> None:
        for receiver in list(receivers):
            try:
                receiver(source, dict(payload))
            except Exception as error:  # one receiver's failure mustn't stop the others
                structured_log(
                    "ew_receiver_failed",
                    level="ERROR",
                    aic=self.name,
                    peer=source,
                    error=repr(error),
                )

    def _on_reply(self, message: Message, payload: Payload) -> None:
        with self._lock:
            request = self._pending.get(message.get("correlation_id"))
            if request is None:  # a repeat, or one that timed out
                return
            if payload.get("ack"):
                if not request.acked:
                    request.acked = True
                    request.next_send = time.monotonic() + self._ack_retry
                return
            del self._pending[message["correlation_id"]]
        outcome = "ok" if payload.get("ok") else "refused"
        self._count_request(request, outcome)
        if not request.future.done():
            request.future.set_result(payload)

    def _resend_loop(self) -> None:
        while True:
            to_send: List[_Pending] = []
            expired: List[_Pending] = []
            with self._lock:
                if self._closed:
                    return
                now = time.monotonic()
                for cid, request in list(self._pending.items()):
                    if request.future.cancelled():
                        del self._pending[cid]
                    elif now >= request.deadline:
                        del self._pending[cid]
                        expired.append(request)
                    elif now >= request.next_send:
                        request.next_send = now + (
                            self._ack_retry if request.acked else self._retry
                        )
                        to_send.append(request)
                wake = min(
                    (min(r.next_send, r.deadline) for r in self._pending.values()),
                    default=now + 1.0,
                )
            for request in expired:
                self._fail(request)
            for request in to_send:
                self._send(f"to.{request.target}", request.message)
            with self._lock:
                if not self._closed:
                    self._lock.wait(max(0.0, wake - time.monotonic()))

    def _fail(self, request: _Pending) -> None:
        self._count_request(request, "no_reply")
        structured_log(
            "ew_request_unanswered",
            level="WARN",
            aic=self.name,
            peer=request.target,
            op=request.op,
            acked=request.acked,
            lineage_id=request.message.get("lineage_id"),
        )
        if not request.future.done():
            request.future.set_exception(
                NoReply(request.target, request.op, request.timeout, request.acked)
            )

    def _count_request(self, request: _Pending, outcome: str) -> None:
        labels = dict(aic=self.name, peer=request.target, op=request.op)
        self._metrics.increment("aic_ew_requests_total", outcome=outcome, **labels)
        self._metrics.timing("aic_ew_request_seconds", time.monotonic() - request.started, **labels)

    def _serve(self, message: Message, payload: Payload) -> None:
        source = message["source"]
        key = (source, message.get("idempotency_key") or message.get("correlation_id") or "")
        op = payload.get("op")
        handler, long, ready = (
            self._handlers.get(op, (None, False, None))
            if isinstance(op, str)
            else (None, False, None)
        )
        not_ready = handler is not None and ready is not None and not ready()
        with self._lock:
            cached = self._replies.get(key)
            running = self._running.get(key)
            if cached is None and running is None and handler is not None and not not_ready:
                self._running[key] = long
        if cached is not None:  # a repeat: the same answer, not handled again
            self._reply(message, cached)
            return
        if running is not None:  # a repeat of one still being handled
            if running:
                self._reply(message, {"ok": True, "ack": True})
            return
        if not_ready:  # no answer: the requester sends it again
            self._metrics.increment(
                "aic_ew_handled_total", aic=self.name, op=op, outcome="not_ready"
            )
            return
        if handler is None:
            self._metrics.increment(
                "aic_ew_handled_total", aic=self.name, op=str(op), outcome="unknown"
            )
            self._reply(message, {"ok": False, "reason": f"{self.name} doesn't handle {op!r}"})
            return
        if long:
            self._reply(message, {"ok": True, "ack": True})
        arguments = {k: v for k, v in payload.items() if k != "op"}
        try:
            self._dispatch(lambda: self._run(message, key, op, handler, arguments))
        except RuntimeError:  # closing: the pool takes no more work
            with self._lock:
                self._running.pop(key, None)

    def _run(
        self, message: Message, key: Tuple[str, str], op: str, handler: Handler, arguments: Payload
    ) -> None:
        source = message["source"]
        with bind_context(lineage_id=message.get("lineage_id") or None, ew_peer=source, ew_op=op):
            try:
                result = handler(source, arguments)
            except Exception as error:
                self._finish(message, key, op, error=error)
                return
        if isinstance(result, Future):
            result.add_done_callback(lambda done: self._finish_future(message, key, op, done))
        else:
            self._finish(message, key, op, result=result)

    def _finish_future(
        self, message: Message, key: Tuple[str, str], op: str, done: "Future"
    ) -> None:
        if done.cancelled():
            self._finish(message, key, op, error=Refused(f"{self.name} cancelled {op}"))
        elif done.exception() is not None:
            self._finish(message, key, op, error=done.exception())
        else:
            self._finish(message, key, op, result=done.result())

    def _finish(
        self,
        message: Message,
        key: Tuple[str, str],
        op: str,
        result: Optional[Payload] = None,
        error: Optional[BaseException] = None,
    ) -> None:
        if error is None and result is not None and not isinstance(result, dict):
            error = TypeError(f"the handler returned {type(result).__name__}, not a dict")
        if error is None:
            reply, outcome = {**(result or {}), "ok": True}, "ok"
            reply.pop("ack", None)
        elif isinstance(error, Refused):
            reply, outcome = {"ok": False, "reason": error.reason}, "refused"
            if error.counter:
                reply["counter"], outcome = dict(error.counter), "countered"
        else:  # a bug in the handler: the requester still gets an answer
            reply, outcome = {
                "ok": False,
                "reason": f"{self.name} failed to handle {op}: {error!r}",
            }, "failed"
            structured_log(
                "ew_handler_failed",
                level="ERROR",
                aic=self.name,
                peer=message["source"],
                op=op,
                error=repr(error),
                lineage_id=message.get("lineage_id"),
            )
        with self._lock:
            self._running.pop(key, None)
            self._replies[key] = reply
            self._replies.move_to_end(key)
            while len(self._replies) > self._cached_replies:
                self._replies.popitem(last=False)
        self._metrics.increment("aic_ew_handled_total", aic=self.name, op=op, outcome=outcome)
        self._reply(message, reply)

    def _reply(self, request: Message, payload: Payload) -> None:
        reply = self._envelope(
            "reply",
            request["source"],
            payload,
            correlation_id=request["correlation_id"],
            lineage_id=request.get("lineage_id"),
        )
        self._send(f"to.{request['source']}", reply)
