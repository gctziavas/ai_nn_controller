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


def wait_for_scenarios(timeout: float = 120.0) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        seen = {service: scenario_lines(service) for service in AICS}
        done = {s: [l for l in lines if l["scenario"] == "done"] for s, lines in seen.items()}
        if done["aic-operator-b"] and done["aic-planner"]:
            return seen
        if time.monotonic() > deadline:
            raise AssertionError(f"the scenario didn't finish in {timeout:g} s: {seen}")
        time.sleep(1)


def test_three_aics_negotiate_east_west(stack):
    seen = wait_for_scenarios()

    for service in AICS:
        assert any(line["scenario"] == "started" for line in seen[service]), service

    (b,) = [line for line in seen["aic-operator-b"] if line["scenario"] == "done"]
    assert b["results"] == {
        "admit_before_mocn": {"ok": False, "reason": "corridor doesn't serve operator-b's PLMN"},
        # a 2.5 s background job: acknowledged, sent again, then answered once
        "request_profile": {"ok": True, "profile": "mocn", "lineage": "b-offload-1"},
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

    committed = [line for line in seen["aic-operator-a"] if line["scenario"] == "committed"]
    assert committed == [
        {"scenario": "committed", "aic": "operator-a", "covers": "classroom", "by": "planner"}
    ]  # once, though the planner may have sent it more than once
