"""Tests for the step meter the complexity bounds count with."""

import contextlib
import math

import pytest

from aiomobilitydatabase.feeds.geo import great_circle_m, polygon_is_valid
from aiomobilitydatabase.feeds.transit import _IndexGuard

from tests.feeds._steps import OverBudgetError, steps_taken


def _ring(vertices: int) -> list[tuple[float, float]]:
    points = [
        (math.cos(2 * math.pi * i / vertices), math.sin(2 * math.pi * i / vertices))
        for i in range(vertices)
    ]
    return [*points, points[0]]


def _hop() -> float:
    return great_circle_m(34.0537, -118.2428, 34.0562, -118.2365)


def test_the_library_after_a_count_is_neither_counted_nor_stopped() -> None:
    """A count ends when its call returns: library code run afterwards,
    past the budget, neither counts nor raises."""
    _, steps = steps_taken(_hop, budget=1_000)
    assert 0 < steps < 1_000
    # Thousands of steps: still counted, one would be the step past 1,000.
    assert polygon_is_valid([_ring(1_000)])
    assert steps_taken(_hop, budget=steps) == (_hop(), steps)


def test_the_budget_stops_the_library_once() -> None:
    """Past its budget the call fails once, then runs unmetered: the
    library's own cleanup on the way out runs, rather than failing at its
    first line."""
    guard = _IndexGuard()

    async def read() -> None:
        async with guard.reader():
            polygon_is_valid([_ring(1_000)])

    with pytest.raises(OverBudgetError, match="past 100 steps"):
        steps_taken(lambda: read().send(None), budget=100)
    assert guard._readers == 0


def test_a_swallowed_budget_raise_still_fails_the_count() -> None:
    """The one raise past the budget can land where it is swallowed; the
    count, past the budget, still fails the call."""

    def swallowing() -> None:
        with contextlib.suppress(OverBudgetError):
            polygon_is_valid([_ring(64)])

    with pytest.raises(OverBudgetError, match="past 10 steps"):
        steps_taken(swallowing, budget=10)
