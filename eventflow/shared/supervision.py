"""Keep background tasks from failing silently.

Each service runs its Kafka consumer and outbox relay as asyncio tasks next to the HTTP
server. If one of those tasks crashes (Kafka unreachable at startup, a bug in the loop),
asyncio only reports it when the task is garbage collected, so the HTTP side keeps
answering "ok" while no events are processed.

``supervise`` makes that failure loud: it logs the error and asks the process to shut
down, so the container exits and Docker or Kubernetes restarts it. ``is_running`` lets
the health endpoint report the same thing.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from collections.abc import Callable

logger = logging.getLogger(__name__)


def _request_shutdown() -> None:
    os.kill(os.getpid(), signal.SIGTERM)


def supervise(
    task: asyncio.Task,
    *,
    service_name: str,
    task_name: str,
    on_failure: Callable[[], None] = _request_shutdown,
) -> asyncio.Task:
    """Call ``on_failure`` (default: stop this process) if ``task`` ends with an exception."""

    def _done(finished: asyncio.Task) -> None:
        if finished.cancelled():
            return
        error = finished.exception()
        if error is None:
            logger.error(
                "Background task stopped unexpectedly",
                extra={"service": service_name, "status": task_name},
            )
        else:
            logger.critical(
                "Background task crashed; shutting down so the container restarts",
                exc_info=(type(error), error, error.__traceback__),
                extra={"service": service_name, "status": task_name},
            )
        on_failure()

    task.add_done_callback(_done)
    return task


def is_running(task: asyncio.Task | None) -> bool:
    """True when the task exists and has not finished."""
    return task is not None and not task.done()
