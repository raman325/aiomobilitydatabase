"""Lists a frequency trip's repetitions whole, as tests check them.

The library never lists them (a trip may repeat billions of times): it
answers for the starts a query reads, from
:meth:`StaticIndex.frequency_templates`. A test feed repeats a trip a
few times, so a test can list them all and compare.
"""

from collections.abc import Iterable, Mapping

from aiomobilitydatabase.feeds.static_index import StaticIndex, repetition_trip_id


def concrete_trip_ids(
    index: StaticIndex, source_trip_ids: Iterable[str]
) -> dict[str, list[str]]:
    """Map each producer-facing trip id to its concrete instances, sorted.

    A plain trip is its own only instance; a frequency trip is its own row
    and every repetition. Ids naming no trip are left out.
    """
    ids = list(source_trip_ids)
    found = {trip_id: [trip_id] for trip_id in index.routes_for_trips(ids)}
    for trip_id, template in index.frequency_templates(found).items():
        found[trip_id].extend(
            repetition_trip_id(trip_id, start)
            for start, _row in template.repetitions.starts()
        )
        found[trip_id].sort()
    return found


def start_slots(
    index: StaticIndex, source_trip_ids: Iterable[str]
) -> dict[str, dict[int, tuple[int, int]]]:
    """Map each frequency trip's repetitions to the starts naming each.

    By listing them all: a realtime start names the repetition at or
    before it whose slot holds it -- an exact_times=0 one's, its headway
    up to the next repetition; any other's, its own start alone -- as
    ``[lo, hi)``.
    """
    found: dict[str, dict[int, tuple[int, int]]] = {}
    for trip_id, template in index.frequency_templates(list(source_trip_ids)).items():
        listed = template.repetitions.starts()
        slots = found[trip_id] = {}
        for n, (start, row) in enumerate(listed):
            following = listed[n + 1][0] if n + 1 < len(listed) else None
            end = start + 1 if row.exact_times != 0 else start + row.headway
            if following is not None:
                end = min(end, following)
            slots[start] = (start, end)
    return found


def run_slot(
    slots: Mapping[str, Mapping[int, tuple[int, int]]],
    plain_starts: Mapping[str, int],
    source_trip_id: str,
    start_secs: int | None,
) -> tuple[int, int] | None:
    """Return the starts naming one run: a repetition's slot (see
    :func:`start_slots`), a plain trip's first departure alone."""
    if start_secs is not None:
        return slots[source_trip_id][start_secs]
    plain = plain_starts.get(source_trip_id)
    return None if plain is None else (plain, plain + 1)
