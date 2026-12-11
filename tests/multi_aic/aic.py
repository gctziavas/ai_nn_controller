# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""One AIC of the multi-container east-west test; AIC_EW_NAME says which.

- operator-a owns the corridor. It answers ``request_profile`` (long: a
  background job of 2.5 s, longer than the 1 s resend), ``admit`` (refused
  unless the corridor runs MOCN) and ``commit_fallback``.
- operator-b owns the classroom. It asks A to admit its UEs, is refused, asks A
  to switch the corridor to MOCN, asks again, then publishes a "moved" event.
  It answers ``enter_off`` (long).
- planner commits A's corridor as the classroom's fallback, asks B to power
  the classroom off, asks A for an operation it doesn't handle, and waits for
  B's event. Then the restart part: once A has gone quiet (the test stops it)
  it asks A to ``ping``, and once answered asks for a slow ``request_profile``
  (the test kills A while its job runs).

Each prints JSON lines ``{"scenario": ...}`` with what it saw; the test
(test_multi_aic.py) checks them. ``boot`` tells one run of a container from
the next.
"""

import json
import os
import threading
import time
import uuid

from ai_nn_controller import (
    AicApp,
    AicController,
    Refused,
    aic_app,
    background_job,
    bind_context,
    current_context,
    peer_handler,
)

NAME = os.environ["AIC_EW_NAME"]
BOOT = uuid.uuid4().hex[:8]


def report(event, **fields):
    line = {"scenario": event, "aic": NAME, "boot": BOOT, **fields}
    print(json.dumps(line, default=str), flush=True)


def outcome(future):
    try:
        return future.result()
    except Exception as error:  # NoReply: recorded, for the test to show
        return {"error": f"{type(error).__name__}: {error}"}


class Base(AicApp):
    aic_app_id = 1
    control_loop_update_time = 0.2
    read_measurements = {}
    status_sent = 0.0

    @classmethod
    def publish_status(cls, **status):
        if time.monotonic() - cls.status_sent >= 1.0:
            cls.peers.publish_status(status)
            cls.status_sent = time.monotonic()


if NAME == "operator-a":

    @aic_app(name="CorridorAic")
    class CorridorAic(Base):
        profile = "normal"
        committed_to = None

        @classmethod
        def process(cls, measurements):
            cls.publish_status(profile=cls.profile, committed_to=cls.committed_to)

        @classmethod
        @peer_handler("request_profile", long=True)
        def request_profile(cls, peer, payload):
            return cls.switch_profile(payload["profile"], payload.get("seconds", 2.5))

        @classmethod
        @background_job
        def switch_profile(cls, profile, seconds):
            report("job_started", profile=profile)
            time.sleep(seconds)
            cls.profile = profile
            lineage = current_context().get("lineage_id")
            return {"profile": profile, "lineage": lineage, "boot": BOOT}

        @classmethod
        @peer_handler("ping")
        def ping(cls, peer, payload):
            return {"boot": BOOT}

        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            if cls.profile != "mocn":
                raise Refused("corridor doesn't serve operator-b's PLMN")
            return {"lease_s": 30, "ues": payload["ues"]}

        @classmethod
        @peer_handler("commit_fallback")
        def commit_fallback(cls, peer, payload):
            cls.committed_to = payload["covers"]
            report("committed", covers=cls.committed_to, by=peer)
            return {"committed": True}

elif NAME == "operator-b":

    @aic_app(name="ClassroomAic")
    class ClassroomAic(Base):
        step, pending, results = "wait_for_a", None, {}

        @classmethod
        def process(cls, measurements):
            cls.publish_status(radio="classroom")
            step, pending = cls.step, cls.pending
            if pending is not None and not pending.done():
                return
            with bind_context(lineage_id="b-offload-1"):
                if step == "wait_for_a" and cls.peers.status("operator-a") is not None:
                    cls.ask("admit_before_mocn", "admit", {"cell": "corridor", "ues": 2})
                elif step == "admit_before_mocn":
                    cls.record()
                    cls.ask("request_profile", "request_profile", {"profile": "mocn"}, 15)
                elif step == "request_profile":
                    cls.record()
                    cls.ask("admit_after_mocn", "admit", {"cell": "corridor", "ues": 2})
                elif step == "admit_after_mocn":
                    cls.record()
                    cls.peers.publish_event("moved", {"ues": 2, "to": "corridor"})
                    cls.step = "done"
                    report("done", results=cls.results)

        @classmethod
        def ask(cls, step, op, payload, timeout=5.0):
            cls.step, cls.pending = step, cls.peers.request(
                "operator-a", op, payload, timeout=timeout
            )

        @classmethod
        def record(cls):
            cls.results[cls.step] = outcome(cls.pending)

        @classmethod
        @peer_handler("enter_off", long=True)
        def enter_off(cls, peer, payload):
            return cls.mute(payload["radio"])

        @classmethod
        @background_job
        def mute(cls, radio):
            time.sleep(1.5)
            return {"radio": radio, "depth": "mute", "lineage": current_context().get("lineage_id")}

elif NAME == "planner":

    @aic_app(name="Planner")
    class Planner(AicApp):
        aic_app_id = 1
        control_loop_update_time = 0.2
        read_measurements = {}
        step, pending, results, events = "wait_for_operators", None, {}, []

        @classmethod
        def on_peer_event(cls, peer, event):
            cls.events.append({"peer": peer, **event})

        @classmethod
        def process(cls, measurements):
            if cls.pending is not None and not cls.pending.done():
                return
            known = cls.peers.known()
            with bind_context(lineage_id="plan-1"):
                if cls.step == "wait_for_operators" and {"operator-a", "operator-b"} <= set(known):
                    cls.ask(
                        "commit_fallback", "operator-a", "commit_fallback", {"covers": "classroom"}
                    )
                elif cls.step == "commit_fallback":
                    cls.record()
                    cls.ask("enter_off", "operator-b", "enter_off", {"radio": "classroom"}, 15)
                elif cls.step == "enter_off":
                    cls.record()
                    cls.ask("unknown_op", "operator-a", "power_off_everything", {})
                elif cls.step == "unknown_op":
                    cls.record()
                    cls.step = "wait_for_event"
                elif cls.step == "wait_for_event" and cls.events:
                    cls.step = "a_down"
                    report(
                        "done",
                        results=cls.results,
                        events=cls.events,
                        peers=sorted(cls.peers.known()),
                    )
            with bind_context(lineage_id="plan-restart"):
                if cls.step == "a_down" and known.get("operator-a", 0.0) > 3.0:
                    cls.ask("ping_while_down", "operator-a", "ping", {}, 60)
                    report("asked_while_down")
                elif cls.step == "ping_while_down":
                    cls.record()
                    payload = {"profile": "rural", "seconds": 8}
                    cls.ask("killed_mid_job", "operator-a", "request_profile", payload, 60)
                elif cls.step == "killed_mid_job":
                    cls.record()
                    cls.step = "restarts_done"
                    restarts = ("ping_while_down", "killed_mid_job")
                    report(
                        "restarts_done",
                        results={k: cls.results[k] for k in restarts},
                        peers=sorted(cls.peers.known()),
                    )

        @classmethod
        def ask(cls, step, peer, op, payload, timeout=5.0):
            cls.step, cls.pending = step, cls.peers.request(peer, op, payload, timeout=timeout)

        @classmethod
        def record(cls):
            cls.results[cls.step] = outcome(cls.pending)


if __name__ == "__main__":
    controller = AicController()
    threading.Thread(target=controller.run, daemon=True).start()
    while not controller.app_states:
        time.sleep(0.1)
    for app_name in list(controller.app_states):
        controller.update_app_state(app_name, "running")
    report("started", apps=sorted(controller.app_states))
    threading.Event().wait()
