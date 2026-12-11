# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""The controller's command policy sees every command, knows who sent it, and may refuse it."""

import json
from collections import deque
from pathlib import Path
import sys
import types

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "controller_components"))
try:
    import zmq  # noqa: F401
except ImportError:
    sys.modules.setdefault("zmq", types.ModuleType("zmq"))

from ai_nn_controller.AicApp import AicApp
from ai_nn_controller.arbitration import CommandArbitrator
from ai_nn_controller.command_policy import CommandPolicy, PolicyCommand, origin_of, refusal
from ai_nn_controller.decorators.agent_controlled import AgentRequest
from ai_nn_controller.observability import bind_context, observer_for
from ai_nn_controller.registry import register_command
from ai_nn_controller.safety import SafetyPolicyEngine

COMMAND = "POLICY_DEMO_SET"
NODE = 41


def _command(**fields):
    base = dict(app="A", node_id=NODE, command=COMMAND, payload={}, origin="app")
    base.update(fields)
    return PolicyCommand(**base)


def test_no_policy_and_the_base_class_allow_everything():
    assert refusal(None, _command()) is None
    assert refusal(CommandPolicy(), _command()) is None


def test_a_reason_or_false_refuses_and_none_or_true_allows():
    assert refusal(lambda c: "frozen", _command()) == "frozen"
    assert refusal(lambda c: False, _command()) == "Refused by the command policy"
    assert refusal(lambda c: True, _command()) is None
    assert refusal(lambda c: None, _command()) is None


def test_a_policy_that_raises_refuses():
    def broken(command):
        raise KeyError("cell")

    assert "KeyError" in refusal(broken, _command())


def test_origin_comes_from_the_context_the_command_was_queued_in():
    assert origin_of({}) == {"origin": "app", "operation": None, "peer": None}
    assert origin_of({"agent_op": "drain"}) == {"origin": "agent", "operation": "drain", "peer": None}


class _Recorder(CommandPolicy):
    def __init__(self, refuse=()):
        self.seen = []
        self.refuse = set(refuse)

    def check(self, command):
        self.seen.append(command)
        return "refused for the test" if command.payload.get("gain") in self.refuse else None


@pytest.fixture
def controller(monkeypatch):
    from ai_nn_controller.AicController import AicController
    from ai_nn_controller.managers.AicManager import AicManager

    register_command(COMMAND, lambda node_id, value: json.dumps({"set": value}),
                     {"properties": {"node_id": {"type": "integer"}, "gain": {"type": "number"}},
                      "required": ["node_id"]})

    class App(AicApp):
        u_name = "PolicyApp"
        obs = observer_for("app", u_name)
        send_commands = deque()
        agent_requests = deque()
        cell_ids = [NODE]

        @classmethod
        def act(cls, request, measurements):
            cls.add_command((COMMAND, {"node_id": NODE, "value": {"gain": request["gain"]}}))
            return {"queued": True}

    App._agent_handlers = {"act": App.act}
    monkeypatch.setattr(AicManager, "aic_apps", {App.u_name: App})

    ctrl = AicController.__new__(AicController)
    ctrl.app_states = {App.u_name: "running"}
    ctrl.aic_app_instances = {App.u_name: App()}
    ctrl.policy_engine = SafetyPolicyEngine()
    ctrl.arbitrator = CommandArbitrator()
    ctrl.policy = None
    ctrl.sent = []

    ctrl.lineages = []

    def send_command(node_id, payload, **kwargs):
        ctrl.sent.append((node_id, json.loads(payload)["set"]))
        ctrl.lineages.append(kwargs.get("lineage_id"))
        return {"receipt_id": kwargs.get("correlation_id"), "node_id": node_id,
                "command_name": kwargs.get("command_name"), "status": "sent"}

    ctrl.send_command = send_command
    ctrl.App = App
    return ctrl


def test_app_commands_reach_the_policy_and_only_allowed_ones_are_sent(controller):
    policy = _Recorder(refuse={-200})
    controller.set_policy(policy)
    App = controller.App
    App.add_command((COMMAND, {"node_id": NODE, "value": {"gain": -10}}))
    App.add_command((COMMAND, {"node_id": NODE, "value": {"gain": -200}}))

    controller.process_commands(App())

    assert [(c.app, c.node_id, c.command, c.payload, c.origin) for c in policy.seen] == [
        ("PolicyApp", NODE, COMMAND, {"gain": -10}, "app"),
        ("PolicyApp", NODE, COMMAND, {"gain": -200}, "app"),
    ]
    assert controller.sent == [(NODE, {"gain": -10})]


def test_commands_queued_by_an_agent_operation_carry_its_name(controller):
    policy = _Recorder()
    controller.set_policy(policy)
    App = controller.App
    request = AgentRequest(operation_name="act", arguments={"gain": -3})
    App.agent_requests.append(request)

    controller.process_agent_requests(App(), {})
    controller.process_commands(App())

    assert request.error is None
    assert [(c.origin, c.operation) for c in policy.seen] == [("agent", "act")]
    assert controller.sent == [(NODE, {"gain": -3})]


def test_the_queued_context_reaches_the_policy(controller):
    policy = _Recorder()
    controller.set_policy(policy)
    with bind_context(lineage_id="plan-7"):
        controller.App.add_command((COMMAND, {"node_id": NODE, "value": {"gain": 0}}))

    controller.process_commands(controller.App())

    assert policy.seen[0].context["lineage_id"] == "plan-7"


def test_manual_control_reaches_the_policy_and_a_refusal_is_reported(controller):
    policy = _Recorder(refuse={-200})
    controller.set_policy(policy)

    refused = controller.send_manual_control("PolicyApp", NODE, {"command": COMMAND, "payload": {"gain": -200}})
    sent = controller.send_manual_control("PolicyApp", NODE, {"command": COMMAND, "payload": {"gain": -5}})

    assert refused == {"status": "rejected", "reason": "refused for the test",
                       "command": {"command": COMMAND, "payload": {"gain": -200}}}
    assert sent["status"] == "sent"
    assert [c.origin for c in policy.seen] == ["manual", "manual"]
    assert controller.sent == [(NODE, {"gain": -5})]


# ---- the MCP surface: an app hides the raw command tools and set_state ----------------------

def _tool_names(**options):
    from ai_nn_controller.mcp.tool_generator import MCPToolGenerator
    from ai_nn_controller.mcp.tool_registry import MCPToolRegistry

    MCPToolRegistry.clear()
    app = type("SurfaceApp", (), {"read_measurements": {NODE: ["gain"]},
                                  "control_functions": {NODE: [COMMAND]},
                                  "_agent_handlers": {}, **options})
    names = {tool.name for tool in MCPToolGenerator.generate_tools_for_app("Surface", app, object)}
    MCPToolGenerator.refresh_control_tools("Surface", app, object)  # as the controller does at start
    registered = {tool["name"] for tool in MCPToolRegistry.list_tools_by_app("Surface")}
    MCPToolRegistry.clear()
    assert registered == names
    return names


def test_an_app_shows_every_generated_tool_by_default():
    assert _tool_names() >= {"Surface_policy_demo_set", "Surface_set_state", "Surface_get_state",
                             "Surface_get_measurements", "Surface_get_command_result"}


def test_an_app_can_hide_its_raw_command_tools_and_set_state():
    names = _tool_names(mcp_command_tools=False, mcp_set_state_tool=False)

    assert "Surface_policy_demo_set" not in names
    assert "Surface_set_state" not in names
    assert {"Surface_get_state", "Surface_get_measurements", "Surface_get_command_result",
            "Surface_list_command_results"} <= names


# ---- on uc2: east-west requests, long operations, and the refusal a waiting job gets --------

def test_commands_sent_to_answer_a_peer_request_come_from_the_peer():
    assert origin_of({"ew_peer": "aic-b", "ew_op": "admit"}) == {
        "origin": "peer", "operation": "admit", "peer": "aic-b"}
    # A peer's event is not a request: what the app does about it is its own
    assert origin_of({"ew_peer": "aic-b", "ew_event": "load"})["origin"] == "app"


def test_a_peer_request_reaches_the_policy_with_the_peer(controller):
    policy = _Recorder()
    controller.set_policy(policy)
    with bind_context(ew_peer="aic-b", ew_op="admit"):
        controller.App.add_command((COMMAND, {"node_id": NODE, "value": {"gain": -1}}))

    controller.process_commands(controller.App())

    assert [(c.origin, c.operation, c.peer) for c in policy.seen] == [("peer", "admit", "aic-b")]


def test_a_job_waiting_on_a_refused_command_is_told_why_at_once(controller):
    from ai_nn_controller.command_results import CommandWaiters

    controller.command_waiters = CommandWaiters()
    controller.command_waiters.add("cmd-1")
    controller.set_policy(lambda command: "held by the test")
    controller.App.add_command((COMMAND, {"node_id": NODE, "value": {"gain": -1}, "command_id": "cmd-1"}))

    controller.process_commands(controller.App())

    result = controller.command_waiters.wait("cmd-1", 0.1)
    assert (result.status, result.reason) == ("rejected", "held by the test")
    assert controller.sent == []
