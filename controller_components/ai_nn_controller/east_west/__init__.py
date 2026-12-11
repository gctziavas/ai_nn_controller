# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""East-west messages between AICs: requests, replies, status and events.

``Endpoint`` is one AIC's end; a ``Bus`` carries the messages: ``ZmqBus``
between processes, ``LocalBus`` within one (tests). See DESIGN.md §5 in the
UC2 repository.
"""

from .bus import Bus, LocalBus, ZmqBus, check_name
from .endpoint import EastWestError, Endpoint, NoReply, Refused

__all__ = [
    "Bus",
    "EastWestError",
    "Endpoint",
    "LocalBus",
    "NoReply",
    "Refused",
    "ZmqBus",
    "check_name",
]
