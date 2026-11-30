"""Tell "the system is down" apart from "this message is bad".

A worker that gets an exception from its handler has two very different situations to
handle:

- **Transient:** a dependency is unavailable (PostgreSQL restarting, a dropped connection,
  a full connection pool, a deadlock). Every message would fail the same way right now and
  succeed later, so the right move is to wait and retry the *same* message without
  committing its Kafka offset.
- **Permanent:** the message itself cannot be processed (bad payload, unknown order, a bug).
  Retrying will not help, so after a few attempts it goes to the dead-letter queue and the
  partition moves on.

Sending transient failures to the DLQ was a real bug: a 3-second PostgreSQL restart parked
every in-flight event there, and those orders were never paid.
"""

from __future__ import annotations

from collections.abc import Iterator

from sqlalchemy import exc as sa_exc

# PostgreSQL SQLSTATE classes that describe the environment, not the message:
#   08 connection exception          28 invalid authorization (bad credentials / config)
#   40 transaction rollback          53 insufficient resources (too many connections, disk full)
#   57 operator intervention         58 system error (I/O error)
#      (admin shutdown, server starting up)
TRANSIENT_SQLSTATE_CLASSES = frozenset({"08", "28", "40", "53", "57", "58"})


def _causes(exc: BaseException) -> Iterator[BaseException]:
    """The exception and everything it wraps: SQLAlchemy's ``.orig``, ``__cause__``, ``__context__``."""
    seen: set[int] = set()
    stack: list[BaseException | None] = [exc]
    while stack:
        current = stack.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        stack.extend([getattr(current, "orig", None), current.__cause__, current.__context__])


def is_transient(exc: BaseException) -> bool:
    """True when ``exc`` means a dependency is temporarily unavailable."""
    for error in _causes(exc):
        # Refused or reset connections, a missing Unix socket while the server is down, timeouts.
        if isinstance(error, OSError):
            return True
        # Connection pool exhausted.
        if isinstance(error, sa_exc.TimeoutError):
            return True
        # SQLAlchemy noticed the connection died mid-operation.
        if isinstance(error, sa_exc.DBAPIError) and error.connection_invalidated:
            return True
        sqlstate = getattr(error, "sqlstate", None)
        if isinstance(sqlstate, str) and sqlstate[:2] in TRANSIENT_SQLSTATE_CLASSES:
            return True
    return False
