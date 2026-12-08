"""Boarding stops grouped into logical stations.

Kept apart from ``transit`` (which needs protobuf for GTFS Realtime) so a
GBFS-only install can import it: it reads only :class:`~.models.Stop`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from .models import StationGroup, Stop, StopLocationType


def group_stations(
    stops: Sequence[Stop], parents: Mapping[str, Stop] | None = None
) -> list[StationGroup]:
    """Group boarding stops into logical stations, sorted by name then id.

    GTFS models stations as hierarchies: platforms (location_type 0, or
    empty) may link to a parent station (1), while entrances (2), pathway
    nodes (3+) and stops of unknown type are never boarding stops and are
    dropped. Boarding stops sharing a parent station are grouped so
    consumers can offer "Metro Center" instead of every platform; a stop
    without one is a station of its own -- GTFS relates stops only through
    ``parent_station``, so two stops that merely share a name stay apart.

    A group is named after its parent station, looked up in ``parents``
    (every stop of the dataset, so the name doesn't depend on whether the
    station's own coordinates fall in a zone, or exist), or among
    ``stops`` when None; a parent not found there, not a station, or
    without a name gives the first platform's name, else the parent id.
    """
    lookup = {stop.id: stop for stop in stops} if parents is None else parents
    names: dict[str, str] = {}
    members: dict[str, list[str]] = {}
    for stop in stops:
        if stop.location_type is not StopLocationType.STOP:
            continue
        if stop.parent_station:
            key = stop.parent_station
            parent = lookup.get(key)
            if parent is not None and parent.location_type is StopLocationType.STATION:
                name = parent.name or stop.name or key
            else:
                name = stop.name or key
        else:
            key = stop.id
            name = stop.name or stop.id
        names.setdefault(key, name)
        members.setdefault(key, []).append(stop.id)
    return sorted(
        (
            StationGroup(id=key, name=names[key], stop_ids=tuple(stop_ids))
            for key, stop_ids in members.items()
        ),
        key=lambda group: (group.name, group.id),
    )
