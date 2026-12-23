"""The advert-driven refresh: every advert from the clock calls
connect_if_needed(), so a clock that cannot be reached must not turn a
stream of adverts into a stream of connection attempts."""
import asyncio
import time
from types import SimpleNamespace

import pytest

import custom_components.qingping_alarm_clock.qingping.qingping as qingping_module
from custom_components.qingping_alarm_clock.qingping.qingping import Qingping

BURST = 50


@pytest.fixture
def clock():
    return Qingping(hass=object(), mac="AA:BB:CC:DD:EE:FF", name="Test Clock")


@pytest.fixture
def attempts(monkeypatch):
    """Count connection attempts; each one is held until released, then fails."""
    state = {"count": 0, "release": asyncio.Event()}

    async def failing_establish(*args, **kwargs):
        state["count"] += 1
        await state["release"].wait()
        raise RuntimeError("Connection Failed to be Established")

    monkeypatch.setattr(qingping_module, "async_ble_device_from_address", lambda *a, **k: object())
    monkeypatch.setattr(qingping_module, "establish_connection", failing_establish)
    return state


@pytest.fixture
def clock_time(monkeypatch):
    """A monotonic clock the test moves by hand."""
    state = {"now": 1000.0}
    fake_time = SimpleNamespace(monotonic=lambda: state["now"], time=time.time)
    monkeypatch.setattr(qingping_module, "time", fake_time)
    return state


async def advert_burst(clock, n=BURST):
    """What n adverts do: one connect_if_needed() task each."""
    tasks = [asyncio.create_task(clock.connect_if_needed()) for _ in range(n)]
    await asyncio.sleep(0)
    return tasks


async def test_burst_of_adverts_during_a_refresh_makes_one_attempt(clock, attempts):
    tasks = await advert_burst(clock)

    attempts["release"].set()
    await asyncio.gather(*tasks)

    assert attempts["count"] == 1


async def test_burst_of_adverts_after_a_failed_refresh_makes_no_attempt(clock, attempts):
    attempts["release"].set()
    assert await clock.connect_if_needed() is False
    assert attempts["count"] == 1

    await asyncio.gather(*await advert_burst(clock))

    assert attempts["count"] == 1


async def test_first_advert_after_the_back_off_makes_one_attempt(clock, attempts, clock_time):
    attempts["release"].set()
    await clock.connect_if_needed()
    assert attempts["count"] == 1

    clock_time["now"] += 59
    await asyncio.gather(*await advert_burst(clock))
    assert attempts["count"] == 1

    clock_time["now"] += 2
    await asyncio.gather(*await advert_burst(clock))
    assert attempts["count"] == 2


async def test_back_off_doubles_after_each_failed_refresh_up_to_thirty_minutes(clock, attempts, clock_time):
    attempts["release"].set()
    await clock.connect_if_needed()

    # Seconds after a failure that the next attempt waits for: 60 s doubling,
    # never more than the 30 minutes a configuration is valid for
    for wait in (60, 120, 240, 480, 960, 1800, 1800):
        before = attempts["count"]
        clock_time["now"] += wait - 1
        await clock.connect_if_needed()
        assert attempts["count"] == before, f"attempted {wait - 1} s into a {wait} s back-off"
        clock_time["now"] += 1
        await clock.connect_if_needed()
        assert attempts["count"] == before + 1, f"no attempt after a {wait} s back-off"


async def test_a_successful_refresh_resets_the_back_off(clock, attempts, clock_time):
    attempts["release"].set()
    await clock.connect_if_needed()
    clock_time["now"] += 60
    await clock.connect_if_needed()
    assert attempts["count"] == 2

    # The clock is reachable again: the next refresh succeeds
    clock_time["now"] += 120
    clock.client = SimpleNamespace(is_connected=True)
    assert await clock.connect_if_needed() is True

    # and when it is lost again, the back-off starts from 60 s
    clock.client = None
    await clock.connect_if_needed()
    assert attempts["count"] == 3
    clock_time["now"] += 60
    await clock.connect_if_needed()
    assert attempts["count"] == 4
