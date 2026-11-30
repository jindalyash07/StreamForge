from __future__ import annotations

import asyncio

import pytest

from shared.supervision import is_running, supervise


async def _crash() -> None:
    raise RuntimeError("broker unreachable")


async def _wait_forever() -> None:
    await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_crashed_task_triggers_failure_hook() -> None:
    calls: list[str] = []
    task = supervise(
        asyncio.create_task(_crash()), service_name="test", task_name="consumer", on_failure=lambda: calls.append("x")
    )
    with pytest.raises(RuntimeError):
        await task
    await asyncio.sleep(0)  # let the done-callback run
    assert calls == ["x"]
    assert not is_running(task)


@pytest.mark.asyncio
async def test_cancelled_task_is_a_normal_shutdown() -> None:
    calls: list[str] = []
    task = supervise(
        asyncio.create_task(_wait_forever()),
        service_name="test",
        task_name="consumer",
        on_failure=lambda: calls.append("x"),
    )
    assert is_running(task)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0)
    assert calls == []


def test_missing_task_is_not_running() -> None:
    assert not is_running(None)
