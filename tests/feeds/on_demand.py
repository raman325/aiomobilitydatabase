"""Expanding an on-demand answer back into one entry per repetition.

An oracle written apart from the library: it reads only the public fields
of :class:`OnDemandService` and walks every start each frequencies.txt row
makes, so it suits small feeds only. It is how the library answered before
a frequency-based trip's call became one entry carrying its rows.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta

from aiomobilitydatabase.feeds.models import OnDemandService
from aiomobilitydatabase.feeds.static_index import OnDemandRow

_SECOND = timedelta(seconds=1)


def _moved(window: timedelta | None, shift: timedelta) -> timedelta | None:
    """A template window on a repetition: None before its day starts."""
    if window is None or window + shift < timedelta(0):
        return None
    return window + shift


def repetitions_of(service: OnDemandService) -> list[OnDemandService]:
    """Return the call on each repetition of its trip, by start; itself if none.

    Each start a row makes, made once -- by the row listed first -- with
    that row's exact_times.
    """
    if not service.frequencies:
        return [service]
    assert service.template_departure is not None
    made: dict[timedelta, bool | None] = {}
    for frequency in service.frequencies:
        assert frequency.start_time is not None
        assert frequency.end_time is not None
        start = frequency.start_time
        while start < frequency.end_time:
            made.setdefault(start, frequency.exact_times)
            start += frequency.headway_secs * _SECOND
    return [
        replace(
            service,
            trip_id=f"{service.trip_id}#{start // _SECOND}",
            start_pickup_drop_off_window=_moved(
                service.start_pickup_drop_off_window,
                start - service.template_departure,
            ),
            end_pickup_drop_off_window=_moved(
                service.end_pickup_drop_off_window,
                start - service.template_departure,
            ),
            exact_times=exact_times,
            frequencies=(),
            template_departure=None,
        )
        for start, exact_times in sorted(made.items())
    ]


def expanded(services: list[OnDemandService]) -> list[OnDemandService]:
    """Return every call on every repetition, sorted as the library sorts."""
    return sorted(
        (repetition for service in services for repetition in repetitions_of(service)),
        key=lambda service: (service.route_id, service.trip_id, service.stop_sequence),
    )


def _moved_secs(secs: int | None, shift: int) -> int | None:
    return None if secs is None or secs + shift < 0 else secs + shift


def repeated_rows(rows: list[OnDemandRow]) -> list[OnDemandRow]:
    """Return the index's on-demand rows with each repetition's row written out.

    As :func:`repetitions_of`, on :meth:`StaticIndex.on_demand_rows`'s rows.
    """
    found: list[OnDemandRow] = []
    for row in rows:
        if not row.frequencies:
            found.append(row)
            continue
        assert row.template_departure_secs is not None
        made: dict[int, int | None] = {}
        for frequency in row.frequencies:
            for start in range(frequency.start, frequency.end, frequency.headway):
                made.setdefault(start, frequency.exact_times)
        for start, exact_times in sorted(made.items()):
            shift = start - row.template_departure_secs
            found.append(
                row._replace(
                    trip_id=f"{row.trip_id}#{start}",
                    start_window_secs=_moved_secs(row.start_window_secs, shift),
                    end_window_secs=_moved_secs(row.end_window_secs, shift),
                    exact_times=None if exact_times is None else exact_times == 1,
                    frequencies=(),
                    template_departure_secs=None,
                )
            )
    return found
