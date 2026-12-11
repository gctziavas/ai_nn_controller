# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""The controller's command policy: one object that sees every command before it is sent.

An app's ``@command_validator`` sees only that app's commands. A policy sees the commands of
every app, those an agent operation sends, those sent to answer a peer AIC's request
(east-west), and those an operator sends by hand through MCP or REST (manual control), and may
refuse any of them with a reason. Pass it to
``AicController(policy=...)`` or ``controller.set_policy(...)``:

.. code-block:: python

    from ai_nn_controller import AicController, CommandPolicy

    class NoGainDuringMaintenance(CommandPolicy):
        def check(self, command):
            if command.command == "SET_GAIN" and maintenance_window():
                return "maintenance window: gains are frozen"
            return None

    AicController(with_api=True, policy=NoGainDuringMaintenance())

``check`` runs on the sending app's control-loop thread (or, for manual control, on the API's),
after the app's validators and the safety blocklist and before the arbitrator. A policy shared
by several apps is called from several threads.
"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Mapping, Optional, Union

ORIGIN_APP = "app"
ORIGIN_AGENT = "agent"
ORIGIN_MANUAL = "manual"
ORIGIN_PEER = "peer"


@dataclass(frozen=True)
class PolicyCommand:
    """A command the controller is about to send, as its policy sees it."""

    app: str
    node_id: int
    command: str
    payload: Dict[str, Any]
    # Who asked for it: "app" (its control logic or a background job), "agent" (an
    # @agent_controlled operation), "peer" (a @peer_handler answering a peer AIC's request,
    # or a job it started) or "manual" (a raw command tool or the REST API).
    origin: str
    # The agent operation that sent it (origin "agent"), or the peer's request (origin "peer").
    operation: Optional[str] = None
    # The peer AIC whose request it answers, when origin is "peer".
    peer: Optional[str] = None
    # The observation context it was queued in (see ``bind_context``).
    context: Mapping[str, object] = field(default_factory=dict)


class CommandPolicy:
    """Base class for a command policy. Any object with a ``check`` method will do, and so
    will a plain function of a :class:`PolicyCommand`."""

    def check(self, command: PolicyCommand) -> Optional[str]:
        """``None`` to send the command; otherwise why it is refused."""
        return None


Policy = Union[CommandPolicy, Callable[[PolicyCommand], Optional[Union[str, bool]]]]


def origin_of(context: Mapping[str, object]) -> Dict[str, Any]:
    """Who queued a command, from the observation context it was queued in."""
    if context.get("ew_op"):  # bound while a @peer_handler answers a request
        return {"origin": ORIGIN_PEER, "operation": str(context["ew_op"]), "peer": context.get("ew_peer")}
    operation = context.get("agent_op")
    if operation:
        return {"origin": ORIGIN_AGENT, "operation": str(operation), "peer": None}
    return {"origin": ORIGIN_APP, "operation": None, "peer": None}


def refusal(policy: Optional[Policy], command: PolicyCommand) -> Optional[str]:
    """Why ``policy`` refuses ``command``, or ``None`` if it may be sent.

    ``check`` may return ``None`` or ``True`` to allow, and a reason or ``False`` to refuse. A
    policy that raises refuses: a broken policy does not let commands through.
    """
    if policy is None:
        return None
    check = getattr(policy, "check", policy)
    try:
        verdict = check(command)
    except Exception as error:
        return f"Command policy failed ({type(error).__name__}: {error}): command refused"
    if verdict is None or verdict is True:
        return None
    if verdict is False:
        return "Refused by the command policy"
    return str(verdict)
