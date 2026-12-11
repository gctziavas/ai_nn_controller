# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Long operations: ``cls.send_command`` waits for a command's outcome, and
``@agent_controlled(long_running=True)`` runs an operation as a background job.

A controller runs one app's control loop with no register or broker: commands go to a
socket that keeps them, and the test plays the node, acknowledging them.
"""

from __future__ import annotations

import asyncio
import json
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
from ai_nn_controller.arbitration import CommandArbitrator  # noqa: E402
from ai_nn_controller.command_receipts import CommandReceiptStore  # noqa: E402
from ai_nn_controller.command_results import CommandWaiters  # noqa: E402
from ai_nn_controller.decorators.agent_controlled import (  # noqa: E402
    agent_controlled,
    has_long_running_operations,
    register_app_agent_operations,
)
from ai_nn_controller.decorators.command_validator import command_validator, register_app_validators  # noqa: E402
from ai_nn_controller.jobs import AppJobRunner  # noqa: E402
from ai_nn_controller.managers.AicManager import AicManager  # noqa: E402
from ai_nn_controller.mcp.tool_generator import MCPToolGenerator  # noqa: E402
from ai_nn_controller.mcp.tool_registry import MCPToolRegistry  # noqa: E402
from ai_nn_controller.observability import observer_for  # noqa: E402
from ai_nn_controller.registry import register_command  # noqa: E402
from ai_nn_controller.safety import SafetyPolicyEngine  # noqa: E402

NODE = 7
register_command("LONG_OPS_SET", lambda node_id, value: json.dumps(value),
                 {"properties": {"node_id": {"type": "integer"}, "level": {"type": "integer"}}})


class Socket:
    """The controller's command socket: keeps what it sends, by command id."""

    def __init__(self):
        self.sent = deque()

    def send_string(self, message):
        topic, payload = message.split(";", 1)
        self.sent.append((int(topic), json.loads(payload)))


def app(name):
    """What @aic_app gives an app class, without registering it anywhere."""

    def setup(cls):
        cls.u_name, cls.read_measurements = name, {}
        cls.control_functions = {NODE: ["LONG_OPS_SET"]}
        cls.cell_ids = [NODE]
        cls.control_loop_update_time = 0.01
        cls.command_acknowledgments = True
        cls.obs = observer_for("app", name)
        cls.command_results, cls.send_commands, cls.agent_requests = deque(), deque(), deque()
        cls._job_runner = AppJobRunner()
        cls._job_runner.resume()
        register_app_validators(cls, name)
        register_app_agent_operations(cls, name)
        return cls

    return setup


def wait_until(condition, timeout=2.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


@pytest.fixture
def controller(monkeypatch):
    """Builds a controller for one app and runs its control loop; the node acknowledges
    commands if ``acks`` (its capabilities say so)."""
    made = {}

    def build(app_class, acks=True):
        monkeypatch.setattr(AicManager, "aic_apps", {app_class.u_name: app_class})
        c = AicController.__new__(AicController)
        c.aic_app_instances = {app_class.u_name: app_class()}
        c.app_states = {app_class.u_name: "running"}
        c.app_threads, c.message_queue = {}, {}
        c.command_receipts = CommandReceiptStore(max_entries=10, terminal_ttl=60)
        c.command_waiters = CommandWaiters()
        c.command_ack_timeout = 1.0
        c.node_capabilities = {NODE: {"command_acknowledgments": acks}}
        c.policy_engine = SafetyPolicyEngine()
        c.arbitrator = CommandArbitrator(strategy="last_write_wins")
        c.stop_event = threading.Event()
        c.command_pusher = Socket()
        monkeypatch.setattr(AicManager, "controller_instance", c)
        thread = threading.Thread(target=c._AicController__execute,
                                  args=(c.aic_app_instances[app_class.u_name],), daemon=True)
        c.app_threads[app_class.u_name] = thread
        thread.start()
        made.update(controller=c, app=app_class)
        return c

    yield build
    if made:
        made["controller"].update_app_state(made["app"].u_name, "stopped")
        made["controller"].stop_event.set()
        made["app"]._job_runner.shutdown()


def answer(c, status="acknowledged", reason=None, details=None):
    """Play the node: answer the next command sent, as NodeRunner would."""
    wait_until(lambda: c.command_pusher.sent)
    _, envelope = c.command_pusher.sent.popleft()
    receipt = c.command_receipts.complete(envelope["correlation_id"], status, reason, details or {})
    c._queue_command_result(receipt)
    return envelope


def in_thread(function):
    """Run ``function`` in a thread, as a background job would; its result, when it ends."""
    box = {}
    thread = threading.Thread(target=lambda: box.update(result=function()), daemon=True)
    thread.start()
    return lambda: (thread.join(3), box["result"])[1]


def test_a_job_gets_the_nodes_answer_to_its_command(controller):
    @app("Acks")
    class Acks(AicApp):
        pass

    c = controller(Acks)
    result = in_thread(lambda: Acks.send_command("LONG_OPS_SET", NODE, {"level": 3}))
    envelope = answer(c, "acknowledged", details={"applied": 3})
    assert envelope["payload"] == {"level": 3}
    outcome = result()
    assert (outcome.status, outcome.details, outcome.node_id) == ("acknowledged", {"applied": 3}, NODE)
    assert outcome.command_id == envelope["correlation_id"]  # the receipt it can be looked up by

    result = in_thread(lambda: Acks.send_command("LONG_OPS_SET", NODE, {"level": 4}))
    answer(c, "nacked", reason="busy")
    assert (result().status, result().reason) == ("nacked", "busy")


def test_a_command_the_controller_refuses_comes_back_rejected_with_why(controller):
    @app("Validated")
    class Validated(AicApp):
        @classmethod
        @command_validator("LONG_OPS_SET")
        def at_most_five(cls, params):
            return (params["level"] <= 5, "level above 5")

    c = controller(Validated)
    outcome = Validated.send_command("LONG_OPS_SET", NODE, {"level": 9})
    assert (outcome.status, outcome.reason) == ("rejected", "level above 5")
    assert not c.command_pusher.sent

    outcome = Validated.send_command("NO_SUCH_COMMAND", NODE, {})
    assert (outcome.status, outcome.reason) == ("rejected", "Unknown command: NO_SUCH_COMMAND")


def test_without_acknowledgments_sending_is_the_outcome(controller):
    @app("Unacked")
    class Unacked(AicApp):
        pass

    c = controller(Unacked, acks=False)
    outcome = Unacked.send_command("LONG_OPS_SET", NODE, {"level": 1})
    assert outcome.status == "sent"
    assert c.command_pusher.sent


def test_a_node_that_never_answers_times_out(controller):
    @app("Silent")
    class Silent(AicApp):
        pass

    controller(Silent)
    outcome = Silent.send_command("LONG_OPS_SET", NODE, {"level": 1}, timeout=0.2)
    assert outcome.status == "timed_out"


def test_the_control_loop_may_not_wait_on_a_command(controller):
    errors = []

    @app("Looping")
    class Looping(AicApp):
        @classmethod
        def process(cls, measurements):
            if not errors:
                try:
                    cls.send_command("LONG_OPS_SET", NODE, {"level": 1})
                except RuntimeError as e:
                    errors.append(str(e))

    controller(Looping)
    wait_until(lambda: errors)
    assert "not from the control loop" in errors[0]


class Manager:
    states = {}

    @classmethod
    def get_app_state(cls, app_name):
        return cls.states.get(app_name, "running")

    @classmethod
    def get_job(cls, app_name, job_id):
        return AicManager.aic_apps[app_name]._job_runner.get(job_id)


def tool(app_name, app_class, name):
    MCPToolRegistry.clear()
    tools = MCPToolGenerator.generate_tools_for_app(app_name, app_class, Manager)
    return {t.name: t for t in tools}[f"{app_name}_{name}"]


def test_a_long_operation_sends_and_waits_and_its_tool_returns_the_result(controller):
    @app("Operator")
    class Operator(AicApp):
        @classmethod
        @agent_controlled(name="apply", description="Apply a level",
                          schema={"properties": {"level": {"type": "integer"}}, "required": ["level"]},
                          long_running=True)
        def apply(cls, request):
            outcome = cls.send_command("LONG_OPS_SET", NODE, {"level": request["level"]})
            return {"status": outcome.status}

    c = controller(Operator)
    t = tool("Operator", Operator, "apply")
    assert t.description.endswith("(runs as a background job)")
    node = threading.Thread(target=lambda: answer(c), daemon=True)
    node.start()
    reply = asyncio.run(t.handler({"level": 2}))
    assert reply["result"] == {"status": "acknowledged"} and reply["job_id"]
    assert Operator._job_runner.get(reply["job_id"])["state"] == "succeeded"


def test_a_long_operation_past_its_wait_returns_its_job_and_errors_come_back(controller):
    release = threading.Event()

    @app("Slow")
    class Slow(AicApp):
        @classmethod
        @agent_controlled(name="slow", description="Slow", schema={"properties": {}}, long_running=True,
                          wait_s=0.1)
        def slow(cls, request):
            release.wait(2)
            return "done"

        @classmethod
        @agent_controlled(name="fails", description="Fails", schema={"properties": {}}, long_running=True)
        def fails(cls, request):
            raise ValueError("no such cell")

    controller(Slow)
    reply = asyncio.run(tool("Slow", Slow, "slow").handler({}))
    assert reply["state"] in ("queued", "running")
    assert "call Slow_get_job with this job_id" in reply["note"]
    release.set()
    wait_until(lambda: Slow._job_runner.get(reply["job_id"])["state"] == "succeeded")
    assert Slow._job_runner.get(reply["job_id"])["result"] == "done"

    reply = asyncio.run(tool("Slow", Slow, "fails").handler({}))
    assert reply["error"] == "ValueError: no such cell"


def test_an_app_with_only_long_operations_has_a_job_pool_and_get_job():
    class OnlyLong(AicApp):
        @classmethod
        @agent_controlled(name="go", description="Go", schema={"properties": {}}, long_running=True)
        def go(cls, request):
            return None

    class Quick(AicApp):
        @classmethod
        @agent_controlled(name="go", description="Go", schema={"properties": {}})
        def go(cls, request, measurements):
            return None

    assert has_long_running_operations(OnlyLong)
    assert not has_long_running_operations(Quick)


def test_a_long_operation_of_a_stopped_app_is_refused(controller):
    @app("Stopped")
    class Stopped(AicApp):
        @classmethod
        @agent_controlled(name="go", description="Go", schema={"properties": {}}, long_running=True)
        def go(cls, request):
            return None

    controller(Stopped)
    Manager.states["Stopped"] = "stopped"
    try:
        reply = asyncio.run(tool("Stopped", Stopped, "go").handler({}))
    finally:
        Manager.states.clear()
    assert "is not running" in reply["error"]
