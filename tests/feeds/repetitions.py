"""Lists a frequency trip's repetitions whole, as tests check them.

The library never lists them (a trip may repeat billions of times): it
answers for the starts a query reads, from
:meth:`StaticIndex.frequency_templates`. A test feed repeats a trip a
few times, so a test can list them all and compare.
"""

from collections.abc import Iterable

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
