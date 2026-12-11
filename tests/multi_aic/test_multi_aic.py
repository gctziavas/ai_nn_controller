# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Three AICs in containers, talking east-west (compose.yml, aic.py).

Needs Docker; runs only with AIC_DOCKER_TESTS=1, as it builds an image and
starts 12 containers (about a minute):

    AIC_DOCKER_TESTS=1 pytest tests/multi_aic

AIC_DOCKER_KEEP=1 leaves the stack running afterwards, to look at its logs.

The tests share one stack and run in order: the restart test stops and kills
operator-a after the first has finished.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("AIC_DOCKER_TESTS") != "1", reason="set AIC_DOCKER_TESTS=1 to run the Docker tests"
)

HERE = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-f", str(HERE / "compose.yml")]
AICS = ("aic-operator-a", "aic-operator-b", "aic-planner")


def compose(*args: str) -> None:
    subprocess.run(COMPOSE + list(args), check=True, capture_output=True, timeout=120)


def scenario_lines(service: str) -> list:
    logs = subprocess.run(
        COMPOSE + ["logs", "--no-log-prefix", service], capture_output=True, text=True, timeout=60
    ).stdout
    lines = []
    for line in logs.splitlines():
        if line.startswith('{"scenario"'):
            lines.append(json.loads(line))
    return lines


@pytest.fixture(scope="module")
def stack():
    subprocess.run(COMPOSE + ["down", "-v", "--remove-orphans"], capture_output=True, timeout=120)
    subprocess.run(COMPOSE + ["up", "-d", "--build"], check=True, timeout=1200)
    try:
        yield
    finally:
        if os.getenv("AIC_DOCKER_KEEP") != "1":
            subprocess.run(COMPOSE + ["down", "-v", "--remove-orphans"], timeout=300)


def wait_for(service: str, scenario: str, count: int = 1, timeout: float = 120.0) -> list:
    """The service's scenario lines once ``count`` of them are ``scenario``."""
    deadline = time.monotonic() + timeout
    while True:
        lines = scenario_lines(service)
        if sum(line["scenario"] == scenario for line in lines) >= count:
            return lines
        if time.monotonic() > deadline:
            raise AssertionError(f"{service} didn't report {scenario!r} in {timeout:g} s: {lines}")
        time.sleep(1)


def wait_for_scenarios(timeout: float = 120.0) -> dict:
    wait_for("aic-operator-b", "done", timeout=timeout)
    wait_for("aic-planner", "done", timeout=timeout)
    return {service: scenario_lines(service) for service in AICS}


def only(lines: list, scenario: str) -> list:
    """The lines of one scenario, without the fields every line has."""
    drop = ("scenario", "aic", "boot")
    return [
        {k: v for k, v in line.items() if k not in drop}
        for line in lines
        if line["scenario"] == scenario
    ]


def test_three_aics_negotiate_east_west(stack):
    seen = wait_for_scenarios()

    for service in AICS:
        assert any(line["scenario"] == "started" for line in seen[service]), service
    (a_started,) = [line for line in seen["aic-operator-a"] if line["scenario"] == "started"]

    (b,) = [line for line in seen["aic-operator-b"] if line["scenario"] == "done"]
    assert b["results"] == {
        "admit_before_mocn": {"ok": False, "reason": "corridor doesn't serve operator-b's PLMN"},
        # a 2.5 s background job: acknowledged, sent again, then answered once
        "request_profile": {
            "ok": True,
            "profile": "mocn",
            "lineage": "b-offload-1",
            "boot": a_started["boot"],
        },
        "admit_after_mocn": {"ok": True, "lease_s": 30, "ues": 2},
    }

    (planner,) = [line for line in seen["aic-planner"] if line["scenario"] == "done"]
    assert planner["results"] == {
        "commit_fallback": {"ok": True, "committed": True},
        "enter_off": {"ok": True, "radio": "classroom", "depth": "mute", "lineage": "plan-1"},
        "unknown_op": {"ok": False, "reason": "operator-a doesn't handle 'power_off_everything'"},
    }
    assert planner["events"] == [
        {"peer": "operator-b", "kind": "moved", "ues": 2, "to": "corridor"}
    ]
    assert planner["peers"] == ["operator-a", "operator-b"]

    committed = only(seen["aic-operator-a"], "committed")
    assert committed == [
        {"covers": "classroom", "by": "planner"}
    ]  # once, though the planner may have sent it more than once


def test_requests_survive_a_restart(stack):
    wait_for_scenarios()

    # 1. operator-a is down when the planner asks: the request is sent again
    #    until operator-a is back, and the new operator-a answers it.
    compose("stop", "aic-operator-a")
    wait_for("aic-planner", "asked_while_down", timeout=30)
    time.sleep(3)  # a few resends go nowhere
    compose("start", "aic-operator-a")

    # 2. operator-a is killed while its job for the planner runs, after it has
    #    acknowledged: the planner's resend reaches the new operator-a, which
    #    knows nothing of the request and runs the job again.
    a = wait_for("aic-operator-a", "job_started", count=2, timeout=60)
    first, second = [line for line in a if line["scenario"] == "started"]
    rural = [line for line in a if line["scenario"] == "job_started" and line["profile"] == "rural"]
    assert [line["boot"] for line in rural] == [second["boot"]]
    compose("kill", "aic-operator-a")
    compose("start", "aic-operator-a")

    planner = wait_for("aic-planner", "restarts_done", timeout=90)
    a = scenario_lines("aic-operator-a")
    boots = [line["boot"] for line in a if line["scenario"] == "started"]
    assert len(boots) == 3 and boots[0] == first["boot"]
    (done,) = only(planner, "restarts_done")
    assert done["results"] == {
        "ping_while_down": {"ok": True, "boot": boots[1]},
        "killed_mid_job": {
            "ok": True,
            "profile": "rural",
            "lineage": "plan-restart",
            "boot": boots[2],
        },
    }
    # the job ran in the killed operator-a and again in the new one
    rural = [
        line["boot"]
        for line in a
        if line["scenario"] == "job_started" and line["profile"] == "rural"
    ]
    assert rural == boots[1:]
    assert done["peers"] == ["operator-a", "operator-b"]
