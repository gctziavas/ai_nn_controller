# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Typed command result delivered to applications that opt in."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class CommandResult:
    """Terminal ACK, NACK, or timeout for one tracked command.

    ``command_id`` equals the receipt id returned by the REST/MCP command
    receipt API.  Mapping-style access (``result["status"]``) reads the full
    receipt for callbacks written against the receipt dictionary.
    """

    command_id: str
    node_id: int
    command_name: str | None
    status: str
    reason: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    receipt: Mapping[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_receipt(cls, receipt: Mapping[str, Any]) -> "CommandResult":
        return cls(
            receipt["receipt_id"], receipt["node_id"], receipt.get("command_name"),
            receipt["status"], receipt.get("reason"), dict(receipt.get("details") or {}),
            dict(receipt),
        )

    def __getitem__(self, key):
        return self.receipt[key]

    def get(self, key, default=None):
        return self.receipt.get(key, default)


def app_consumes_command_results(app_class) -> bool:
    """Return whether an app opted in to ACK tracking and result callbacks.

    An app opts in by setting ``command_acknowledgments = True`` or by
    defining ``on_command_result`` on its own class.
    """
    return bool(app_class and (
        getattr(app_class, "command_acknowledgments", False)
        or "on_command_result" in app_class.__dict__
    ))


class CommandWaiters:
    """Commands an app sent with ``send_command`` and waits on, by command id.

    The controller resolves each one with its terminal result: the node's ACK or NACK, a
    timeout, ``sent`` for a command nobody acknowledges, or ``rejected`` when the
    controller refused to send it.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._waiting: dict[str, list] = {}  # command id -> [event, result]

    def add(self, command_id: str) -> None:
        with self._lock:
            self._waiting[command_id] = [threading.Event(), None]

    def resolve(self, result: CommandResult) -> bool:
        """Hand ``result`` to whoever waits on its command; whether anyone did."""
        with self._lock:
            entry = self._waiting.get(result.command_id)
            if entry is None or entry[1] is not None:
                return False
            entry[1] = result
        entry[0].set()
        return True

    def wait(self, command_id: str, timeout: float) -> CommandResult | None:
        """The command's result, or None if none came within ``timeout`` seconds."""
        with self._lock:
            entry = self._waiting.get(command_id)
        if entry is None:
            raise KeyError(command_id)
        entry[0].wait(timeout)
        with self._lock:
            self._waiting.pop(command_id, None)
        return entry[1]
