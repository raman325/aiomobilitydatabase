"""A call's work counted in the library's steps, not timed by the clock.

A shared machine's clock flakes; the steps the library takes don't. A
step is a line of the library's code started, or a jump back in it: one
turn of a loop, a comprehension's included, which counting lines alone
misses (a loop on one line is one line). Work inside C -- a builtin such
as ``list.count``, the regex engine, SQLite -- is not seen, so a bound
here guards only the library's own Python; :func:`sql_ops_taken` counts
SQLite's own work beside it.
"""

from __future__ import annotations

import contextlib
import itertools
import os
import sqlite3
import sys
import types
from collections.abc import Callable
from pathlib import Path

import aiomobilitydatabase

_LIBRARY = str(Path(aiomobilitydatabase.__file__).parent) + os.sep


class OverBudgetError(BaseException):
    """A call took more steps than its budget allows.

    Raised once, in the library's own code at the step past the budget, so
    no ``except Exception`` there stops it: work that would run for hours
    fails at once instead. Counting stops with it, so the library's cleanup
    on the way out runs unmetered.
    """


def steps_taken[T](call: Callable[[], T], budget: int) -> tuple[T, int]:
    """Return ``call()`` and the library steps it took, at most ``budget``.

    Steps in every thread count (a query run in an executor too).
    """
    monitoring = sys.monitoring
    tool = next(i for i in (3, 4) if monitoring.get_tool(i) is None)
    counter = itertools.count(1)  # next() is atomic: threads lose no step
    events = monitoring.events.LINE | monitoring.events.JUMP

    # Run as a monitoring callback, where no event fires: coverage sees none
    # of it, though every count runs it.
    def step(code: types.CodeType, *_where: int) -> object:  # pragma: no cover
        if not code.co_filename.startswith(_LIBRARY):
            return monitoring.DISABLE
        # Only one step, in whichever thread, is the one past the budget.
        if next(counter) == budget + 1:
            monitoring.set_events(tool, 0)
            raise OverBudgetError(f"past {budget} steps")
        return None

    monitoring.use_tool_id(tool, "library steps")
    try:
        monitoring.register_callback(tool, monitoring.events.LINE, step)
        monitoring.register_callback(tool, monitoring.events.JUMP, step)
        monitoring.restart_events()  # no location left disabled by a past count
        monitoring.set_events(tool, events)
        result = call()
    finally:
        # Before 3.14, freeing an id leaves its events and callbacks live.
        monitoring.set_events(tool, 0)
        monitoring.register_callback(tool, monitoring.events.LINE, None)
        monitoring.register_callback(tool, monitoring.events.JUMP, None)
        monitoring.free_tool_id(tool)
    taken = next(counter) - 1
    # The one raise can land where the library or asyncio swallows it (a
    # loop callback, a thread's excepthook): the count still tells.
    if taken > budget:
        raise OverBudgetError(f"past {budget} steps")
    return result, taken


def sql_ops_taken[T](
    connection: sqlite3.Connection, call: Callable[[], T], budget: int
) -> tuple[T, int]:
    """Return ``call()`` and the SQLite VM ops it ran on ``connection``.

    Counted a hundred at a time by a progress handler, in every thread
    the connection serves -- which SQLite calls every hundred ops of each
    prepared statement (over its runs while sqlite3 keeps it cached), not
    of them all: so each statement's ops, short by under a hundred. Enough
    for a budget; not an exact count. Past ``budget``, the count fails
    once the call returns: an interrupted query would raise in the
    library, and its rows were read by then anyway.
    """
    every = 100
    ticks = itertools.count(1)

    def tick() -> int:
        next(ticks)
        return 0

    connection.set_progress_handler(tick, every)
    try:
        result = call()
    finally:
        # A call that closed the connection took its handler with it.
        with contextlib.suppress(sqlite3.ProgrammingError):
            connection.set_progress_handler(None, every)
    taken = (next(ticks) - 1) * every
    if taken > budget:
        raise OverBudgetError(f"past {budget} SQLite ops")
    return result, taken
