from __future__ import annotations

import json
import logging
from typing import Any

logger = logging.getLogger("zidane.ws")


async def send_ws_json(ws: Any, payload: dict[str, Any]) -> bool:
    """Send a frame, swallowing a dead socket.

    A closed socket is normal (the agent went away); it must not raise into the caller,
    which is usually the scheduler holding an execution's lock.
    """
    try:
        await ws.send_text(json.dumps(payload, default=str))
        return True
    except Exception as exc:  # noqa: BLE001 - transport is best-effort
        logger.debug("send failed (%s): %s", type(exc).__name__, payload.get("type"))
        return False
