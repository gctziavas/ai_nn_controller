# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Each MCP call has an id: the lineage of the commands it causes, and its line in the call log."""

import asyncio
import json

from test_command_policy import COMMAND, NODE, controller  # noqa: F401  (the fixture)

from ai_nn_controller.decorators.agent_controlled import AgentRequest
from ai_nn_controller.mcp.tool_registry import MCPTool, MCPToolRegistry
from ai_nn_controller.observability import bind_context, current_context


def _register(name, handler):
    MCPToolRegistry.register_tool(MCPTool(name=name, description="test", input_schema={},
                                          handler=handler, app_name="LogApp", tool_type="test"))


def test_a_call_binds_its_id_as_lineage_and_logs_one_line(tmp_path, monkeypatch):
    log = tmp_path / "calls.jsonl"
    monkeypatch.setenv("AIC_CALL_LOG", str(log))
    MCPToolRegistry.clear()
    seen = {}

    async def look(arguments):
        seen.update(current_context())
        return {"looked": arguments["cell"]}

    async def fail(arguments):
        return {"error": "no such cell"}

    _register("LogApp_look", look)
    _register("LogApp_fail", fail)
    response = asyncio.run(MCPToolRegistry.call_tool("LogApp_look", {"cell": "west", "api_key": "s3cret"}))
    asyncio.run(MCPToolRegistry.call_tool("LogApp_fail", {}))
    MCPToolRegistry.clear()

    assert response["success"] and response["result"] == {"looked": "west"}
    assert seen["lineage_id"] == seen["mcp_call_id"] == response["call_id"]
    first, second = [json.loads(line) for line in log.read_text().splitlines()]
    assert (first["call_id"], first["tool"], first["app"], first["ok"]) == (
        response["call_id"], "LogApp_look", "LogApp", True)
    assert first["result"] == {"looked": "west"}
    assert first["arguments"]["cell"] == "west" and first["arguments"]["api_key"] != "s3cret"
    assert (second["tool"], second["ok"]) == ("LogApp_fail", False)


def test_without_a_log_path_nothing_is_written(tmp_path, monkeypatch):
    monkeypatch.delenv("AIC_CALL_LOG", raising=False)
    monkeypatch.chdir(tmp_path)
    MCPToolRegistry.clear()

    async def ok(arguments):
        return {}

    _register("LogApp_ok", ok)
    assert "call_id" in asyncio.run(MCPToolRegistry.call_tool("LogApp_ok", {}))
    MCPToolRegistry.clear()
    assert list(tmp_path.iterdir()) == []


def test_an_agent_operation_runs_in_its_call_lineage_and_so_do_its_commands(controller):  # noqa: F811
    App = controller.App
    with bind_context(lineage_id="call-1"):
        request = AgentRequest(operation_name="act", arguments={"gain": -3})
    App.agent_requests.append(request)

    controller.process_agent_requests(App(), {})
    controller.process_commands(App())

    assert controller.lineages == ["call-1"]


def test_a_manual_command_carries_its_call_lineage(controller):  # noqa: F811
    with bind_context(lineage_id="call-2"):
        controller.send_manual_control("PolicyApp", NODE, {"command": COMMAND, "payload": {"gain": -1}})

    assert controller.lineages == ["call-2"]


def test_the_lineage_goes_into_the_command_envelope_and_receipt(monkeypatch):
    from ai_nn_controller.AicController import AicController
    from ai_nn_controller.command_receipts import CommandReceiptStore
    from ai_nn_controller.protocol import decode_message

    ctrl = AicController.__new__(AicController)
    ctrl.command_receipts = CommandReceiptStore(max_entries=10, terminal_ttl=60)
    ctrl.command_ack_timeout = 5.0
    ctrl.node_capabilities = {}
    wire = []
    ctrl.command_pusher = type("Pusher", (), {"send_string": lambda self, message: wire.append(message)})()

    receipt = ctrl.send_command(NODE, {"x": 1}, lineage_id="call-3", command_name=COMMAND)

    assert receipt["lineage_id"] == "call-3"
    assert decode_message(wire[0].split(";", 1)[1])["lineage_id"] == "call-3"
