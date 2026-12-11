# Copyright (c) 2026 Trinity College Dublin
#
# This file is dual-licensed:
# - under the AGPL (see LICENSE)
# - under a commercial licence (contact infoknex@tcd.ie)

"""The MCP call log: one JSON line per tool call, and the call's id as its lineage.

Every MCP tool call gets an id, ``call_id``, returned with its result. While the call runs,
the id is bound as ``lineage_id`` (and ``mcp_call_id``) in the observation context, so the
commands the call causes carry it: in their envelopes to the nodes, in their receipts and in
the logs, whether the call sends them itself (manual control), through an agent operation, or
from a background job it starts. A call's effects are then found by its id.

With ``AIC_CALL_LOG`` set to a file path, each call is appended to it as one JSON line: when it
started, its id, the tool and app, the arguments, whether it succeeded, the result or error, and
how long it took. Secrets are redacted as in the structured logs.
"""

import json
import os
import threading
import time
from typing import Any, Dict, Optional

from ..observability import current_context, structured_log
from ..plugin_framework.secrets import redact_for_log

CALL_LOG_ENV = "AIC_CALL_LOG"

_lock = threading.Lock()


def _ok(response: Dict[str, Any]) -> bool:
    """Whether a call succeeded: a handler may report failure as ``{"error": ...}``."""
    if not response.get("success"):
        return False
    result = response.get("result")
    return not (isinstance(result, dict) and result.get("error"))


def record_call(call_id: str, tool: str, app: Optional[str], arguments: Dict[str, Any],
                response: Dict[str, Any], started: float) -> None:
    """Append one call to the call log, if ``AIC_CALL_LOG`` names one. Never raises."""
    path = os.getenv(CALL_LOG_ENV)
    if not path:
        return
    entry = {
        "ts": started,
        "call_id": call_id,
        "tool": tool,
        "app": app,
        "correlation_id": current_context().get("correlation_id"),
        "arguments": arguments,
        "ok": _ok(response),
        "duration_s": round(time.time() - started, 6),
    }
    if response.get("success"):
        entry["result"] = response.get("result")
    else:
        entry["error"] = response.get("error")
    try:
        line = json.dumps(redact_for_log(entry), default=str)
        with _lock, open(path, "a", encoding="utf-8") as log:
            log.write(line + "\n")
    except Exception as error:  # the log must not fail the call
        structured_log("call_log_failed", level="WARN", path=path,
                       exception={"type": type(error).__name__, "message": str(error)})
