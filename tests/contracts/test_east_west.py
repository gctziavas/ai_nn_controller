# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""East-west requests, replies, status and events between AICs.

Most tests run on ``LocalBus``, which can lose chosen messages; the last one
runs two AICs over real ZeroMQ.
"""

from __future__ import annotations

import sys
import threading
import time
from collections import Counter
from concurrent.futures import Future
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "controller_components"))

from ai_nn_controller.east_west import Endpoint, LocalBus, NoReply, Refused, ZmqBus  # noqa: E402
from ai_nn_controller.observability import (  # noqa: E402
    MetricRegistry,
    bind_context,
    current_context,
)


def counters(endpoint, name):
    return {
        tuple(sorted(s["labels"].items())): s["value"]
        for s in endpoint._metrics.snapshot()["series"]
        if s["name"] == name
    }


def wait_until(condition, timeout=2.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


@pytest.fixture
def bus():
    return LocalBus()


@pytest.fixture
def make(bus):
    endpoints = []

    def make(name, **options):
        options.setdefault("retry", 0.05)
        options.setdefault("ack_retry", 0.2)
        endpoint = Endpoint(name, bus, metrics=MetricRegistry(), **options).start()
        endpoints.append(endpoint)
        return endpoint

    yield make
    for endpoint in endpoints:
        endpoint.close()


def test_a_request_is_answered_and_its_lineage_follows_it(make):
    a, b, c = make("a"), make("b"), make("c")
    c.handle("echo", lambda peer, payload: {"lineage": current_context().get("lineage_id")})
    b.handle(
        "admit",
        lambda peer, payload: {
            "peer": peer,
            "ues": payload["ues"],
            "lineage": current_context().get("lineage_id"),
            "downstream": b.call("c", "echo", timeout=2)[
                "lineage"
            ],  # a request made while handling one
        },
    )

    with bind_context(lineage_id="mcp-call-1"):
        reply = a.call("b", "admit", {"ues": 2}, timeout=2)

    assert reply == {
        "ok": True,
        "peer": "a",
        "ues": 2,
        "lineage": "mcp-call-1",
        "downstream": "mcp-call-1",
    }
    assert counters(a, "aic_ew_requests_total") == {
        (("aic", "a"), ("op", "admit"), ("outcome", "ok"), ("peer", "b")): 1.0
    }


def test_an_aic_gets_only_the_requests_addressed_to_it(make):
    a, ab, c = make("a"), make("ab"), make("c")
    handled = []
    for endpoint in (a, ab):
        endpoint.handle(
            "who", lambda peer, payload, name=endpoint.name: handled.append(name) or {"me": name}
        )

    assert c.call("a", "who", timeout=2)["me"] == "a"
    assert handled == ["a"]  # "to.a;" doesn't match "to.ab;"


def test_refusals_failures_and_unknown_operations_are_answered(make):
    a, b = make("a"), make("b")

    def refuse(peer, payload):
        raise Refused("corridor is committed as a fallback")

    b.handle("admit", refuse)
    b.handle("rebalance", lambda peer, payload: 1 / 0)

    assert a.request("b", "admit").result(2) == {
        "ok": False,
        "reason": "corridor is committed as a fallback",
    }
    with pytest.raises(Refused, match="committed") as refused:
        a.call("b", "admit", timeout=2)
    assert (refused.value.peer, refused.value.op) == ("b", "admit")
    assert (
        "failed to handle rebalance: ZeroDivisionError"
        in a.request("b", "rebalance").result(2)["reason"]
    )
    assert a.request("b", "nope").result(2) == {"ok": False, "reason": "b doesn't handle 'nope'"}
    assert {dict(k)["outcome"]: v for k, v in counters(b, "aic_ew_handled_total").items()} == {
        "refused": 2.0,
        "failed": 1.0,
        "unknown": 1.0,
    }


def test_a_refusal_may_carry_a_counter_offer(make):
    a, b = make("a"), make("b")

    def counter(peer, payload):
        raise Refused("an exam in the classroom until 12:00", counter={"not_before": 1200.0})

    b.handle("enter_off", counter)

    assert a.request("b", "enter_off").result(2) == {
        "ok": False,
        "reason": "an exam in the classroom until 12:00",
        "counter": {"not_before": 1200.0},
    }
    with pytest.raises(Refused, match="exam") as refused:
        a.call("b", "enter_off", timeout=2)
    assert refused.value.counter == {"not_before": 1200.0}
    assert {dict(k)["outcome"]: v for k, v in counters(b, "aic_ew_handled_total").items()} == {
        "countered": 2.0
    }


def test_lost_messages_are_sent_again_and_handled_once(bus, make):
    a, b = make("a"), make("b")
    calls = []
    b.handle("admit", lambda peer, payload: calls.append(peer) or {"handled": len(calls)})
    lost = Counter()

    def lose_the_first_request_and_reply(topic, message):
        kind = message["message_type"]
        if kind in ("request", "reply") and not lost[kind]:
            lost[kind] += 1
            return True
        return False

    bus.drop = lose_the_first_request_and_reply

    assert a.call("b", "admit", timeout=2) == {"ok": True, "handled": 1}
    assert calls == ["a"]  # the third copy was answered from the cache
    assert lost == {"request": 1, "reply": 1}


def test_a_long_operation_is_acknowledged_then_answered(bus, make):
    a, b = make("a"), make("b")
    work = Future()
    calls = []
    b.handle("enter_off", lambda peer, payload: calls.append(payload) or work, long=True)
    replies = []
    bus.drop = lambda topic, message: (
        replies.append(message["payload"]) if topic == "to.a" else False
    )

    future = a.request("b", "enter_off", {"radio": "classroom"}, timeout=3)
    wait_until(lambda: replies.count({"ok": True, "ack": True}) >= 2)  # repeats get the ack again
    assert not future.done()

    work.set_result({"depth": "mute"})

    assert future.result(2) == {"ok": True, "depth": "mute"}
    assert calls == [{"radio": "classroom"}]


def test_a_request_nobody_answers_fails_with_no_reply(make):
    a, b = make("a"), make("b")
    stuck = threading.Event()
    b.handle("exit_off", lambda peer, payload: stuck.wait(5) and None, long=True)

    try:
        with pytest.raises(NoReply) as nobody:
            a.request("nobody", "admit", timeout=0.3).result(2)
        assert not nobody.value.acked
        with pytest.raises(NoReply, match="may still be at it") as busy:
            a.call("b", "exit_off", timeout=0.3)
        assert busy.value.acked
    finally:
        stuck.set()
    outcomes = {dict(k)["peer"]: dict(k)["outcome"] for k in counters(a, "aic_ew_requests_total")}
    assert outcomes == {"nobody": "no_reply", "b": "no_reply"}


def test_status_and_events_reach_the_peers(make):
    now = [100.0]
    a, b = make("a", clock=lambda: now[0]), make("b")
    events = []
    a.on_event(lambda peer, event: events.append((peer, event)))

    b.publish_status({"load": 0.4})
    with bind_context(lineage_id="plan-7"):
        b.publish_event("moved", {"ues": 2})

    assert a.status("b") == {"load": 0.4}
    assert a.peers() == {"b": 0.0}
    now[0] += 10
    assert a.status("b", max_age=5) is None  # too old
    assert events == [("b", {"kind": "moved", "ues": 2})]
    assert b.status("b") is None  # an AIC doesn't hear itself


def test_two_aics_over_zeromq():
    a = Endpoint("a", ZmqBus("tcp://127.0.0.1:*"), retry=0.1, metrics=MetricRegistry())
    b = Endpoint("b", ZmqBus("tcp://127.0.0.1:*"), retry=0.1, metrics=MetricRegistry())
    a.bus.connect(b.bus.pub_address)
    b.bus.connect(a.bus.pub_address)
    a.handle("request_profile", lambda peer, payload: {"profile": payload["profile"]})
    b.handle("admit", lambda peer, payload: {"reserved": payload["ues"]})

    with a, b:
        assert a.call("b", "admit", {"ues": 2}, timeout=5) == {"ok": True, "reserved": 2}
        assert b.call("a", "request_profile", {"profile": "mocn"}, timeout=5) == {
            "ok": True,
            "profile": "mocn",
        }

        def status_arrives():
            b.publish_status({"load": 0.85})
            return a.status("b") == {"load": 0.85}

        wait_until(status_arrives)
