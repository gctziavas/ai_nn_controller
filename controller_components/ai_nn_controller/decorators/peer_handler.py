# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""Decorator for app methods that answer east-west requests from peer AICs.

Usage::

    @aic_app(name="RanAic")
    class RanAic(AicApp):

        # IMPORTANT: @classmethod must be ABOVE @peer_handler
        @classmethod
        @peer_handler("admit")
        def admit(cls, peer, payload):
            if cls.load(payload["cell"]) > payload["max_load"]:
                raise Refused("no room")      # the peer gets {"ok": False, "reason": "no room"}
            return {"lease_s": 30}            # the peer gets {"ok": True, "lease_s": 30}

        @classmethod
        @peer_handler("enter_off", long=True)
        def enter_off(cls, peer, payload):
            return cls.hand_over_and_mute(payload["radio"])   # a @background_job: its result is the reply

The method runs on the app's control-loop thread, as ``on_command_result``
does. It returns the reply's fields (a dict, or None), raises ``Refused`` to
refuse, or returns a background ``Job`` or a ``Future`` whose result is the
reply. A ``long`` operation is acknowledged at once and answered when done.
"""

from typing import Callable, Dict, Tuple


def peer_handler(op: str, *, long: bool = False) -> Callable:
    """Answer the east-west request ``op`` with this class method."""
    if not isinstance(op, str) or not op:
        raise ValueError("@peer_handler needs the operation's name")

    def mark(function: Callable) -> Callable:
        if isinstance(function, classmethod):
            raise TypeError("@classmethod must be above @peer_handler")
        function._peer_handler = (op, long)
        return function

    return mark


def collect_peer_handlers(app_class: type) -> Dict[str, Tuple[str, bool]]:
    """The app's handlers: operation -> (method name, long). Raises on misuse."""
    handlers: Dict[str, Tuple[str, bool]] = {}
    for klass in reversed(app_class.__mro__):
        for name, attribute in vars(klass).items():
            function = getattr(attribute, "__func__", attribute)
            marked = getattr(function, "_peer_handler", None)
            if marked is None:
                continue
            if not isinstance(attribute, classmethod):
                raise TypeError(
                    f"@peer_handler method '{name}' on {app_class.__name__} must also use "
                    "@classmethod as the outer decorator"
                )
            op, long = marked
            previous = handlers.get(op)
            if previous is not None and previous[0] != name:
                raise ValueError(
                    f"{app_class.__name__} handles the peer request '{op}' twice: "
                    f"'{previous[0]}' and '{name}'"
                )
            handlers[op] = (name, long)
    return handlers
