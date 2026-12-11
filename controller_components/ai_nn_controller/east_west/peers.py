# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""The apps' side of east-west: ``cls.peers``, ``@peer_handler`` and ``on_peer_event``.

``Peers`` is what an app sees: requests to peer AICs, its status and events,
and the peers' status. ``EastWestHost`` is the controller's plumbing: it
queues each peer request for the app that handles it, so the handler runs on
the app's control-loop thread, and answers it when the handler, or the
background job it started, is done.
"""

from __future__ import annotations

from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional

from ..decorators.peer_handler import collect_peer_handlers
from ..jobs import Job
from ..observability import bind_context, current_context, structured_log
from .endpoint import DEFAULT_TIMEOUT, Endpoint, Payload, Refused

NOT_CONFIGURED = (
    "east-west is not configured for this controller: give it a name "
    "(AIC_EW_NAME, or AicController(ew_name=...)) and its peers (AIC_EW_PEERS)"
)


class Peers:
    """The peer AICs, as an app sees them: ``cls.peers``.

    In ``process()``, use ``request``, which returns at once, and look at its
    future on a later tick. ``call`` waits for the reply: use it in a
    background job, not on the control-loop thread.
    """

    def __init__(self, endpoint: Optional[Endpoint] = None) -> None:
        self._endpoint = endpoint

    @property
    def enabled(self) -> bool:
        return self._endpoint is not None

    @property
    def name(self) -> Optional[str]:
        """This AIC's name, as its peers address it."""
        return self._endpoint.name if self._endpoint is not None else None

    def _require(self) -> Endpoint:
        if self._endpoint is None:
            raise RuntimeError(NOT_CONFIGURED)
        return self._endpoint

    def request(
        self,
        peer: str,
        op: str,
        payload: Optional[Payload] = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        lineage_id: Optional[str] = None,
    ) -> "Future[Payload]":
        """Send ``op`` to ``peer``; returns a future of the reply (see ``Endpoint.request``)."""
        return self._require().request(peer, op, payload, timeout=timeout, lineage_id=lineage_id)

    def call(
        self,
        peer: str,
        op: str,
        payload: Optional[Payload] = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        lineage_id: Optional[str] = None,
    ) -> Payload:
        """Send ``op`` to ``peer`` and wait for the reply. Raises Refused or NoReply."""
        return self._require().call(peer, op, payload, timeout=timeout, lineage_id=lineage_id)

    def publish_status(self, payload: Payload) -> None:
        self._require().publish_status(payload)

    def publish_event(self, kind: str, payload: Optional[Payload] = None) -> None:
        self._require().publish_event(kind, payload)

    def status(self, peer: str, max_age: Optional[float] = None) -> Optional[Payload]:
        """``peer``'s last status; None if none came, or it is older than ``max_age`` s."""
        return self._require().status(peer, max_age)

    def known(self) -> Dict[str, float]:
        """Every peer heard from, and how many seconds ago its last status came."""
        return self._require().peers()


@dataclass
class PeerRequest:
    """A peer's request, queued for the app's control loop."""

    op: str
    method: str
    peer: str
    payload: Payload
    lineage_id: Optional[str]
    future: "Future[Optional[Payload]]" = field(default_factory=Future)


def _prepare(app_class: type) -> None:
    """Give an app class its own east-west queues (``@aic_app`` does too)."""
    for attribute, empty in (
        ("peer_requests", deque),
        ("peer_events", deque),
        ("_peer_jobs", dict),
    ):
        if attribute not in vars(app_class):
            setattr(app_class, attribute, empty())


def consumes_peer_events(app_class: type) -> bool:
    """Whether the app opted in to peer events, by defining ``on_peer_event`` on its own class."""
    return "on_peer_event" in vars(app_class)


class EastWestHost:
    """Connects one controller's apps to its endpoint.

    ``apps`` maps app names to app classes. ``app_state(name)`` gives an app's
    state: requests for an app that isn't running are refused at once, once
    the app has been started or stopped (``app_started``, ``app_stopped``).
    Before that, as the controller comes up, they get no answer, so that a
    peer's request outlives this AIC restarting. ``max_queue`` bounds each
    app's queue of requests and of events.
    """

    def __init__(
        self,
        endpoint: Endpoint,
        apps: Dict[str, type],
        app_state: Callable[[str], str],
        max_queue: int = 500,
    ) -> None:
        self.endpoint = endpoint
        self._app_state = app_state
        self._max_queue = max_queue
        self._apps = dict(apps)
        self._settled: set = set()  # apps started or stopped since the controller came up
        owners: Dict[str, str] = {}
        for app_name, app_class in self._apps.items():
            _prepare(app_class)
            app_class.peers = Peers(endpoint)
            for op, (method, long) in collect_peer_handlers(app_class).items():
                if op in owners:
                    raise ValueError(
                        f"the peer request '{op}' is handled by two apps: {owners[op]} and {app_name}"
                    )
                owners[op] = app_name
                endpoint.handle(
                    op,
                    self._enqueuer(app_name, app_class, op, method),
                    long=long,
                    ready=self._readiness(app_name),
                )
        self.handled_ops = dict(owners)
        self._event_apps = [app for app in self._apps.values() if consumes_peer_events(app)]
        endpoint.on_event(self._deliver_event)

    def start(self) -> None:
        self.endpoint.start()

    def close(self) -> None:
        for app_class in self._apps.values():
            self.app_stopped(app_class, "the controller is shutting down")
        self.endpoint.close()

    # ---- endpoint side (its threads) ------------------------------------------

    def _readiness(self, app_name: str) -> Callable[[], bool]:
        def ready() -> bool:
            return app_name in self._settled or self._app_state(app_name) == "running"

        return ready

    def _enqueuer(self, app_name: str, app_class: type, op: str, method: str):
        def enqueue(peer: str, payload: Payload) -> "Future[Optional[Payload]]":
            state = self._app_state(app_name)
            if state != "running":
                raise Refused(f"{app_name} is {state}")
            if len(app_class.peer_requests) >= self._max_queue:
                raise Refused(f"{app_name} is busy: {len(app_class.peer_requests)} requests queued")
            request = PeerRequest(op, method, peer, payload, current_context().get("lineage_id"))
            app_class.peer_requests.append(request)
            return request.future

        return enqueue

    def _deliver_event(self, peer: str, event: Payload) -> None:
        for app_class in self._event_apps:
            if self._app_state(app_class.u_name) != "running":
                continue
            if len(app_class.peer_events) >= self._max_queue:
                structured_log("peer_event_dropped", level="WARN", app=app_class.u_name, peer=peer)
                continue
            app_class.peer_events.append((peer, event))

    # ---- control-loop side ----------------------------------------------------

    def run_pending(self, app_class: type) -> None:
        """Handle the app's queued peer requests and events. Runs on its control loop."""
        while app_class.peer_requests:
            self._handle(app_class, app_class.peer_requests.popleft())
        while app_class.peer_events:
            peer, event = app_class.peer_events.popleft()
            with bind_context(ew_peer=peer, ew_event=event.get("kind")):
                with app_class.obs.observe("peer_event_callback"):
                    app_class.on_peer_event(peer, event)

    def _handle(self, app_class: type, request: PeerRequest) -> None:
        future = request.future
        if future.done():
            return
        refusal = None
        try:
            with bind_context(
                lineage_id=request.lineage_id, ew_peer=request.peer, ew_op=request.op
            ):
                with app_class.obs.observe("peer_request", op=request.op):
                    try:
                        result = getattr(app_class, request.method)(request.peer, request.payload)
                    except Refused as refused:  # an answer, not a failure of the app
                        refusal = refused
        except Exception as error:  # a bug in the handler: the peer is told it failed
            future.set_exception(error)
            return
        if refusal is not None:
            future.set_exception(refusal)
            return
        if isinstance(result, Job):
            app_class._peer_jobs[result.id] = future
        elif isinstance(result, Future):
            result.add_done_callback(lambda done: _copy_outcome(done, future))
        else:
            future.set_result(result)

    def job_completed(self, app_class: type, job: Job) -> None:
        """Answer the request a finished background job was started for, if any."""
        future = app_class._peer_jobs.pop(job.id, None)
        if future is None or future.done():
            return
        if job.state == "succeeded":
            future.set_result(job.result)
        else:
            future.set_exception(job.exception or RuntimeError(job.error or "the job failed"))

    def app_started(self, app_class: type) -> None:
        """Note that an app was started: from now on, while it isn't running, it refuses."""
        self._settled.add(app_class.u_name)

    def app_stopped(self, app_class: type, reason: Optional[str] = None) -> None:
        """Refuse what an app that stopped will never answer, and what it is asked from now on."""
        self._settled.add(app_class.u_name)
        refusal = Refused(reason or f"{app_class.u_name} stopped")
        pending = list(app_class.peer_requests)
        app_class.peer_requests.clear()
        app_class.peer_events.clear()
        futures = [request.future for request in pending] + list(app_class._peer_jobs.values())
        app_class._peer_jobs.clear()
        for future in futures:
            if not future.done():
                future.set_exception(refusal)


def _copy_outcome(source: Future, target: Future) -> None:
    if target.done():
        return
    if source.cancelled():
        target.set_exception(Refused("cancelled"))
    elif source.exception() is not None:
        target.set_exception(source.exception())
    else:
        target.set_result(source.result())
