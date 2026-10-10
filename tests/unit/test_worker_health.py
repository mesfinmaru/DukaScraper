import asyncio

import pytest

from workers.health import HealthServer


def test_worker_activity_tracks_active_tasks():
    health = HealthServer(worker_name="surface")

    assert health.activity == "ready"
    health.task_started()
    health.task_started()
    assert health.activity == "working"
    assert health.active_tasks == 2

    health.task_finished()
    assert health.activity == "working"
    health.task_finished()
    assert health.activity == "ready"


def test_worker_activity_does_not_go_negative():
    health = HealthServer(worker_name="parser")

    health.task_finished()

    assert health.active_tasks == 0
    assert health.activity == "ready"


@pytest.mark.asyncio
async def test_tracked_task_returns_worker_to_ready_after_failure():
    health = HealthServer(worker_name="deep")

    async def fail():
        raise RuntimeError("processing failed")

    task = health.track_task(asyncio.create_task(fail()))
    assert health.activity == "working"
    with pytest.raises(RuntimeError):
        await task
    await asyncio.sleep(0)

    assert health.activity == "ready"