# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Apps and east-west: ``cls.peers``, ``@peer_handler`` and ``on_peer_event``.

A controller named "a" runs its apps' control loops; a bare endpoint named "b"
plays the peer AIC, on a LocalBus.
"""

from __future__ import annotations

import sys
import threading
import time
from collections import deque
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "controller_components"))

from ai_nn_controller.AicApp import AicApp  # noqa: E402
from ai_nn_controller.AicController import AicController  # noqa: E402
from ai_nn_controller.command_receipts import CommandReceiptStore  # noqa: E402
from ai_nn_controller.decorators.background_job import background_job  # noqa: E402
from ai_nn_controller.decorators.peer_handler import peer_handler  # noqa: E402
from ai_nn_controller.east_west import Endpoint, LocalBus, Refused  # noqa: E402
from ai_nn_controller.east_west.peers import EastWestHost, Peers  # noqa: E402
from ai_nn_controller.jobs import AppJobRunner  # noqa: E402
from ai_nn_controller.managers.AicManager import AicManager  # noqa: E402
from ai_nn_controller.observability import (  # noqa: E402
    MetricRegistry,
    bind_context,
    current_context,
    observer_for,
)


def app(name, jobs=False):
    """What @aic_app gives an app class, without registering it anywhere."""

    def setup(cls):
        cls.u_name, cls.cell_ids, cls.read_measurements = name, [], {}
        cls.control_loop_update_time = 0.01
        cls.obs = observer_for("app", name)
        cls.command_results, cls.send_commands, cls.agent_requests = deque(), deque(), deque()
        cls._job_runner = AppJobRunner() if jobs else None
        if jobs:
            cls._job_runner.resume()
        return cls

    return setup


def wait_until(condition, timeout=2.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


@pytest.fixture
def site(monkeypatch):
    """Builds controller "a" with the given apps, and the peer "b"."""
    bus = LocalBus()
    made = {}

    def build(*apps):
        monkeypatch.setattr(AicManager, "aic_apps", {cls.u_name: cls for cls in apps})
        controller = AicController.__new__(AicController)
        controller.aic_app_instances = {cls.u_name: cls() for cls in apps}
        controller.app_states = {cls.u_name: "running" for cls in apps}
        controller.app_threads, controller.message_queue = {}, {}
        controller.command_receipts = CommandReceiptStore(max_entries=10, terminal_ttl=60)
        controller.stop_event = threading.Event()
        controller.max_queue_size = 10
        controller.east_west = None
        controller._setup_east_west("a", "unused", [], bus=bus)
        controller.east_west.endpoint._retry = 0.05
        controller.east_west.start()
        peer = Endpoint("b", bus, retry=0.05, ack_retry=0.2, metrics=MetricRegistry()).start()
        made.update(controller=controller, peer=peer, apps=apps)
        return controller, peer

    yield build
    if made:
        for cls in made["apps"]:
            made["controller"].update_app_state(cls.u_name, "stopped")
        for thread in made["controller"].app_threads.values():
            thread.join(timeout=2)
        made["controller"].shutdown()
        made["peer"].close()


def run_loop(controller, app_class):
    instance = controller.aic_app_instances[app_class.u_name]
    thread = threading.Thread(
        target=controller._AicController__execute, args=(instance,), daemon=True
    )
    controller.app_threads[app_class.u_name] = thread
    thread.start()
    return thread


def test_peers_request_each_other_and_handlers_run_on_the_control_loop(site):
    @app("Ran")
    class Ran(AicApp):
        handled_on, replies = [], []

        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            cls.handled_on.append(threading.current_thread())
            return {
                "peer": peer,
                "ues": payload["ues"],
                "lineage": current_context().get("lineage_id"),
            }

        @classmethod
        def process(cls, measurements):
            if not cls.replies:  # asks once, and reads the reply on a later tick
                cls.replies.append(cls.peers.request("b", "ping", {"n": 1}))

    controller, peer = site(Ran)
    peer.handle("ping", lambda source, payload: {"pong": payload["n"], "from": source})
    loop = run_loop(controller, Ran)

    with bind_context(lineage_id="mcp-call-9"):
        reply = peer.call("a", "admit", {"ues": 2}, timeout=2)

    assert reply == {"ok": True, "peer": "b", "ues": 2, "lineage": "mcp-call-9"}
    assert Ran.handled_on == [loop]
    wait_until(lambda: Ran.replies and Ran.replies[0].done())
    assert Ran.replies[0].result() == {"ok": True, "pong": 1, "from": "a"}
    assert Ran.peers.name == "a"


def test_a_long_request_is_answered_by_its_background_job(site):
    @app("Ran", jobs=True)
    class Ran(AicApp):
        release = threading.Event()

        @classmethod
        @peer_handler("enter_off", long=True)
        def enter_off(cls, peer, payload):
            return cls.hand_over(payload["radio"])

        @classmethod
        @background_job
        def hand_over(cls, radio):
            cls.release.wait(2)
            if radio == "corridor":
                raise Refused("corridor is a committed fallback")
            return {"radio": radio, "depth": "mute"}

    controller, peer = site(Ran)
    run_loop(controller, Ran)

    classroom = peer.request("a", "enter_off", {"radio": "classroom"}, timeout=3)
    corridor = peer.request("a", "enter_off", {"radio": "corridor"}, timeout=3)
    time.sleep(0.3)
    assert not classroom.done()  # acknowledged, still at it
    Ran.release.set()

    assert classroom.result(3) == {"ok": True, "radio": "classroom", "depth": "mute"}
    assert corridor.result(3) == {"ok": False, "reason": "corridor is a committed fallback"}


def test_an_app_that_is_not_running_refuses_and_a_stop_refuses_what_is_queued(site):
    @app("Ran")
    class Ran(AicApp):
        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            return {}

    controller, peer = site(Ran)  # running, but its loop isn't: the request waits in the queue
    queued = peer.request("a", "admit", timeout=2)
    wait_until(lambda: len(Ran.peer_requests) == 1)

    controller.update_app_state("Ran", "stopped")

    assert queued.result(2) == {"ok": False, "reason": "Ran stopped"}
    assert peer.request("a", "admit", timeout=2).result(2) == {
        "ok": False,
        "reason": "Ran is stopped",
    }


def test_an_app_not_started_yet_does_not_answer_so_the_request_waits_for_it(site):
    @app("Ran", jobs=True)
    class Ran(AicApp):
        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            return {"ues": payload["ues"]}

        @classmethod
        @peer_handler("enter_off", long=True)
        def enter_off(cls, peer, payload):
            return cls.mute()

        @classmethod
        @background_job
        def mute(cls):
            return {"depth": "mute"}

    controller, peer = site(Ran)
    controller.app_states["Ran"] = "stopped"  # as a controller comes up: never started yet

    admit = peer.request("a", "admit", {"ues": 2}, timeout=3)
    enter_off = peer.request("a", "enter_off", timeout=3)
    time.sleep(0.3)  # resent a few times by now
    assert not admit.done() and not enter_off.done()
    assert not Ran.peer_requests
    assert not any(request.acked for request in peer._pending.values())  # not even acked

    controller.update_app_state("Ran", "running")

    assert admit.result(3) == {"ok": True, "ues": 2}
    assert enter_off.result(3) == {"ok": True, "depth": "mute"}


def test_peer_events_reach_the_apps_that_ask_for_them(site):
    @app("Listener")
    class Listener(AicApp):
        events = []

        @classmethod
        def on_peer_event(cls, peer, event):
            cls.events.append((peer, event, threading.current_thread()))

    @app("Deaf")
    class Deaf(AicApp):
        pass

    controller, peer = site(Listener, Deaf)
    loop = run_loop(controller, Listener)
    run_loop(controller, Deaf)

    peer.publish_event("moved", {"ues": 2})

    wait_until(lambda: Listener.events)
    assert Listener.events == [("b", {"kind": "moved", "ues": 2}, loop)]
    assert not Deaf.peer_events


def test_misuse_is_rejected_and_an_app_without_east_west_is_told_so():
    with pytest.raises(TypeError, match="@classmethod must be above @peer_handler"):

        class Wrong:
            @peer_handler("admit")
            @classmethod
            def admit(cls, peer, payload):
                pass

    @app("One")
    class One(AicApp):
        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            pass

    @app("Two")
    class Two(AicApp):
        @classmethod
        @peer_handler("admit")
        def also_admit(cls, peer, payload):
            pass

    endpoint = Endpoint("a", LocalBus(), metrics=MetricRegistry())
    with pytest.raises(ValueError, match="'admit' is handled by two apps: One and Two"):
        EastWestHost(endpoint, {"One": One, "Two": Two}, lambda name: "running")

    with pytest.raises(RuntimeError, match="AIC_EW_NAME"):
        Peers().request("b", "admit")


def test_the_controller_binds_its_broker_and_shutdown_closes_it():
    controller = AicController.__new__(AicController)
    controller.app_states, controller.max_queue_size, controller.east_west = {}, 10, None
    controller.stop_event = threading.Event()

    controller._setup_east_west("a", "tcp://127.0.0.1:*", [])
    bus = controller.east_west.endpoint.bus
    assert bus.pub_address.startswith("tcp://127.0.0.1:")

    controller.shutdown()

    assert controller.east_west is None
    assert bus._context.closed
    controller._setup_east_west(None, "tcp://127.0.0.1:*", [])  # no name: no east-west
    assert controller.east_west is None
