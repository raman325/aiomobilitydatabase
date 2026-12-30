"""Public snapshot models returned by feed handles."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from enum import IntEnum, StrEnum
from typing import Any

from ..models import BoundingBox, EntityType, FeedStatus, Redirect, SourceInfo
from ._frozen import FrozenDict


def _freeze_mappings(model: object, *names: str) -> None:
    """Store each named mapping field as a :class:`FrozenDict`.

    Library-built models already hold one; this covers models a consumer
    builds or ``dataclasses.replace``s with a plain ``dict`` (a test
    fixture, say), which would otherwise be mutable and unhashable.
    """
    for name in names:
        value = getattr(model, name)
        if value is not None and not isinstance(value, FrozenDict):
            object.__setattr__(model, name, FrozenDict(value))


def _require_aware(at: datetime) -> None:
    """Refuse a naive ``at``: it names no instant to compare with."""
    if at.utcoffset() is None:
        raise ValueError(f"at must be timezone-aware, got {at!r}")


def _effective_departure(
    predicted_departure: datetime | None,
    scheduled_departure: datetime | None,
    predicted_arrival: datetime | None,
) -> datetime | None:
    """Return the predicted departure, else the later of the other two."""
    if predicted_departure is not None:
        return predicted_departure
    known = [
        when for when in (scheduled_departure, predicted_arrival) if when is not None
    ]
    return max(known) if known else None


class WheelchairAccess(IntEnum):
    """Wheelchair support, as GTFS's shared 0/1/2 vocabulary.

    One enum for BOTH ``trips.wheelchair_accessible`` (can the vehicle carry
    a rider in a wheelchair?) and ``stops.wheelchair_boarding`` (is boarding
    possible at the stop?): the spec defines the identical value shape for
    the two columns, and POSSIBLE/NOT_POSSIBLE reads naturally in either
    position. Values match the spec ints, so ``int(...)``/``.value``
    comparisons keep working for consumers who want the raw number. A
    blank or absent cell is UNKNOWN, GTFS's "0 or empty".
    """

    UNKNOWN = 0
    POSSIBLE = 1
    NOT_POSSIBLE = 2


class BikesAllowed(IntEnum):
    """GTFS ``trips.bikes_allowed`` vocabulary (values match the spec ints).

    A blank or absent cell is UNKNOWN, GTFS's "0 or empty".
    """

    UNKNOWN = 0
    ALLOWED = 1
    NOT_ALLOWED = 2


class PickupDropOffType(IntEnum):
    """GTFS ``stop_times.pickup_type``/``drop_off_type`` shared vocabulary.

    The spec defines the identical value shape for both columns, so one
    enum serves the two fields (values match the spec ints). A blank or
    absent cell is REGULAR, GTFS's "0 or empty".
    """

    REGULAR = 0
    NONE = 1
    PHONE_AGENCY = 2
    COORDINATE_WITH_DRIVER = 3


class StopLocationType(IntEnum):
    """GTFS ``stops.location_type`` vocabulary (values match the spec ints).

    Named ``StopLocationType`` because the catalog-side
    :class:`aiomobilitydatabase.models.LocationType` (a StrEnum of catalog
    location kinds) is an unrelated vocabulary. A blank or absent cell is
    STOP, GTFS's "0 (or empty)".
    """

    STOP = 0
    STATION = 1
    ENTRANCE_EXIT = 2
    GENERIC_NODE = 3
    BOARDING_AREA = 4


class BookingType(IntEnum):
    """How far ahead a GTFS-Flex ride can be booked (booking_rules.txt)."""

    REAL_TIME = 0
    SAME_DAY = 1
    PRIOR_DAYS = 2


class AlertCause(StrEnum):
    """GTFS-RT ``Alert.Cause`` vocabulary.

    Member values are the protobuf enum NAMES (the strings the previous
    untyped surface exposed), so ``alert.cause == "CONSTRUCTION"`` keeps
    working while ``alert.cause is AlertCause.CONSTRUCTION`` becomes
    available. A protobuf value this library doesn't know (a future spec
    addition) degrades to None rather than raising -- same leniency as
    every other closed vocabulary at the model boundary.
    """

    UNKNOWN_CAUSE = "UNKNOWN_CAUSE"
    OTHER_CAUSE = "OTHER_CAUSE"
    TECHNICAL_PROBLEM = "TECHNICAL_PROBLEM"
    STRIKE = "STRIKE"
    DEMONSTRATION = "DEMONSTRATION"
    ACCIDENT = "ACCIDENT"
    HOLIDAY = "HOLIDAY"
    WEATHER = "WEATHER"
    MAINTENANCE = "MAINTENANCE"
    CONSTRUCTION = "CONSTRUCTION"
    POLICE_ACTIVITY = "POLICE_ACTIVITY"
    MEDICAL_EMERGENCY = "MEDICAL_EMERGENCY"
    SPECIAL_EVENT = "SPECIAL_EVENT"


class AlertEffect(StrEnum):
    """GTFS-RT ``Alert.Effect`` vocabulary (values are the protobuf names)."""

    NO_SERVICE = "NO_SERVICE"
    REDUCED_SERVICE = "REDUCED_SERVICE"
    SIGNIFICANT_DELAYS = "SIGNIFICANT_DELAYS"
    DETOUR = "DETOUR"
    ADDITIONAL_SERVICE = "ADDITIONAL_SERVICE"
    MODIFIED_SERVICE = "MODIFIED_SERVICE"
    OTHER_EFFECT = "OTHER_EFFECT"
    UNKNOWN_EFFECT = "UNKNOWN_EFFECT"
    STOP_MOVED = "STOP_MOVED"
    NO_EFFECT = "NO_EFFECT"
    ACCESSIBILITY_ISSUE = "ACCESSIBILITY_ISSUE"


class AlertSeverity(StrEnum):
    """GTFS-RT ``Alert.SeverityLevel`` vocabulary (protobuf names)."""

    UNKNOWN_SEVERITY = "UNKNOWN_SEVERITY"
    INFO = "INFO"
    WARNING = "WARNING"
    SEVERE = "SEVERE"


class VehicleStopStatus(StrEnum):
    """GTFS-RT ``VehiclePosition.VehicleStopStatus`` vocabulary (protobuf names).

    Describes the vehicle's relationship to its current stop
    (:attr:`VehiclePosition.stop_id` / ``current_stop_sequence``). The
    protobuf field defaults to IN_TRANSIT_TO; see
    :attr:`VehiclePosition.current_status` for exactly when that default is
    surfaced versus None.
    """

    INCOMING_AT = "INCOMING_AT"
    STOPPED_AT = "STOPPED_AT"
    IN_TRANSIT_TO = "IN_TRANSIT_TO"


class CongestionLevel(StrEnum):
    """GTFS-RT ``VehiclePosition.CongestionLevel`` vocabulary (protobuf names)."""

    UNKNOWN_CONGESTION_LEVEL = "UNKNOWN_CONGESTION_LEVEL"
    RUNNING_SMOOTHLY = "RUNNING_SMOOTHLY"
    STOP_AND_GO = "STOP_AND_GO"
    CONGESTION = "CONGESTION"
    SEVERE_CONGESTION = "SEVERE_CONGESTION"


class OccupancyStatus(StrEnum):
    """GTFS-RT ``VehiclePosition.OccupancyStatus`` vocabulary (protobuf names)."""

    EMPTY = "EMPTY"
    MANY_SEATS_AVAILABLE = "MANY_SEATS_AVAILABLE"
    FEW_SEATS_AVAILABLE = "FEW_SEATS_AVAILABLE"
    STANDING_ROOM_ONLY = "STANDING_ROOM_ONLY"
    CRUSHED_STANDING_ROOM_ONLY = "CRUSHED_STANDING_ROOM_ONLY"
    FULL = "FULL"
    NOT_ACCEPTING_PASSENGERS = "NOT_ACCEPTING_PASSENGERS"
    NO_DATA_AVAILABLE = "NO_DATA_AVAILABLE"
    NOT_BOARDABLE = "NOT_BOARDABLE"


class GbfsFormFactor(StrEnum):
    """GBFS ``vehicle_types[].form_factor``: the vehicle's general form factor.

    ``SCOOTER`` is v2.x's, replaced in v3.0 by the standing and seated kinds.
    """

    BICYCLE = "bicycle"
    CARGO_BICYCLE = "cargo_bicycle"
    CAR = "car"
    MOPED = "moped"
    SCOOTER = "scooter"
    SCOOTER_STANDING = "scooter_standing"
    SCOOTER_SEATED = "scooter_seated"
    OTHER = "other"


class GbfsPropulsionType(StrEnum):
    """GBFS ``vehicle_types[].propulsion_type``: the primary propulsion."""

    HUMAN = "human"
    ELECTRIC_ASSIST = "electric_assist"
    ELECTRIC = "electric"
    COMBUSTION = "combustion"
    COMBUSTION_DIESEL = "combustion_diesel"
    HYBRID = "hybrid"
    PLUG_IN_HYBRID = "plug_in_hybrid"
    HYDROGEN_FUEL_CELL = "hydrogen_fuel_cell"


class GbfsAlertType(StrEnum):
    """GBFS ``alerts[].type``.

    v1.0 to v2.0 spell the same values in upper case (``SYSTEM_CLOSURE``),
    v2.1 on in lower case: either spelling is the member.
    """

    SYSTEM_CLOSURE = "system_closure"
    STATION_CLOSURE = "station_closure"
    STATION_MOVE = "station_move"
    OTHER = "other"

    @classmethod
    def _missing_(cls, value: object) -> GbfsAlertType | None:
        if isinstance(value, str) and value.isupper():
            return cls.__members__.get(value)
        return None


class StaticBuildPhase(StrEnum):
    """Which step of a static dataset acquisition a progress report is for."""

    DOWNLOAD = "download"
    INDEX = "index"


@dataclass(frozen=True)
class Stop:
    """A transit stop from the static GTFS index.

    ``latitude``/``longitude`` are its ``stop_lat``/``stop_lon``; a stop
    stating only one of them has no position (both None), as one stating
    neither. ``description``/``url``/``zone_id`` are the verbatim ``stop_desc``/
    ``stop_url``/``zone_id`` cells (empty -> None). ``wheelchair_boarding``
    and ``timezone`` are the values GTFS resolves for the stop, not its raw
    cells: a stop under a parent station takes the parent's
    ``wheelchair_boarding`` when its own is 0 or empty, and always takes
    the parent's timezone; a stop without one uses its ``stop_timezone``,
    or the agency's when that is empty. ``timezone`` is DISPLAY METADATA
    ONLY: every stop_times value is expressed in the AGENCY timezone
    regardless of any stop_timezone, so no time computation in this library
    reads it -- it exists so consumers can render "local time at this
    stop". It is None only for a stop a realtime feed defines without one.
    """

    id: str
    name: str | None
    latitude: float | None
    longitude: float | None
    parent_station: str | None
    location_type: StopLocationType | None
    stop_code: str | None
    platform_code: str | None
    wheelchair_boarding: WheelchairAccess | None
    description: str | None
    url: str | None
    zone_id: str | None
    timezone: str | None


@dataclass(frozen=True)
class Agency:
    """A transit agency from the static GTFS index (agency.txt).

    ``id`` is None for single-agency feeds that omit the optional
    ``agency_id`` column. Route rows reference agencies through
    :attr:`Route.agency_id`.
    """

    id: str | None
    name: str | None
    url: str | None
    timezone: str | None
    lang: str | None
    phone: str | None
    fare_url: str | None
    email: str | None


@dataclass(frozen=True)
class StationGroup:
    """A logical station: boarding stops grouped for presentation.

    Boarding stops sharing a GTFS ``parent_station`` form one group; a
    stop without one is a group of its own. ``id`` is the parent station id,
    or the stop's own id; it is stable across rebuilds of the same feed.
    """

    id: str
    name: str
    stop_ids: tuple[str, ...]


@dataclass(frozen=True)
class NearbyStation:
    """A station near a point: its nearest boarding stop and how far it is.

    ``station`` is the group :meth:`TransitFeedHandle.stations_in` returns
    for the same zone (its ``stop_ids`` are the boarding stops inside it;
    the whole station is ``TransitFeedHandle.stations_by_id[station.id]``);
    from :meth:`TransitFeedHandle.stations_nearest`, which has no zone, it
    is what a circle holding the whole globe would give: every boarding
    stop of the station with coordinates. ``stop_id`` is the one of them
    nearest the centre (ties by stop id); ``distance_m`` its great-circle
    distance from the centre, in meters, as :func:`great_circle_m`
    measures it (never past a zone's radius).
    """

    station: StationGroup
    stop_id: str
    distance_m: float


@dataclass(frozen=True)
class Route:
    """A transit route from the static GTFS index.

    ``type`` stays a raw int (not an enum): Google's extended route types
    (e.g. 103) are an open vocabulary a closed enum could not represent.
    ``color``/``text_color`` are the raw GTFS hex strings without a leading
    ``#`` (e.g. ``"FFD700"``), defaulting to ``"FFFFFF"``/``"000000"`` when
    omitted or empty, as the spec does; ``agency_id`` resolves against
    :class:`Agency` records exposed on the handle/index. ``description``
    is the verbatim ``route_desc`` cell; ``sort_order`` is
    ``route_sort_order`` parsed leniently (blank/garbage -> None, any
    parseable int kept verbatim -- an open ordering key, not a closed
    vocabulary).
    """

    id: str
    short_name: str | None
    long_name: str | None
    type: int | None
    agency_id: str | None
    color: str | None
    text_color: str | None
    url: str | None
    description: str | None
    sort_order: int | None

    @property
    def display_name(self) -> str:
        """Best human-readable name for the route."""
        if self.short_name and self.long_name:
            return f"{self.short_name} {self.long_name}"
        return self.short_name or self.long_name or self.id


@dataclass(frozen=True)
class ArrivalsQuery:
    """One stop-board request inside a :meth:`TransitFeedHandle.get_arrivals` batch.

    ``stop_ids`` is the set of GTFS stops the board covers (a station's
    platforms, a direction pair); it is required (None is a ``TypeError``).
    ``route_ids`` and ``headsigns`` narrow the rows; ``None``, their
    default, is no filter. An empty sequence, in any of the three, matches
    nothing: the board is empty, answered
    without a read, and leaves the other boards of its batch as they
    would be without it. That is the library's one rule for id/name
    filters, the catalog clients' list filters included (see
    ``docs/behavior.md``). ``headsigns``
    matches the headsign shown at the stop -- the stop_time's
    ``stop_headsign`` where set, else the trip's headsign; the same values
    :meth:`TransitFeedHandle.get_headsigns_serving` offers -- so a realtime-only
    trip passes one only by the headsign its update gives
    (``TripProperties.trip_headsign``, or a replaced trip's own), or, for a
    DUPLICATED copy with no headsign of its own, by its original's trip and
    stop headsigns.
    ``limit``
    caps the merged, filtered result for this query as a whole,
    nearest effective departure first; zero asks for an empty board
    (answered without a read, as an empty filter is) and ``None`` means
    unlimited (only allowed with an explicit ``end``).
    """

    stop_ids: Sequence[str]
    route_ids: Sequence[str] | None = None
    headsigns: Sequence[str] | None = None
    limit: int | None = 10

    def __post_init__(self) -> None:
        """Validate, then copy each id sequence into a tuple.

        The copy is what makes the frozen query actually immutable: storing
        the caller's list by reference would let a later ``append`` on that
        list change a query already handed to the library.
        """
        for name in ("stop_ids", "route_ids", "headsigns"):
            value = getattr(self, name)
            if isinstance(value, str):
                raise TypeError(f"{name} must be a sequence of ids, not a str")
            if value is not None:
                object.__setattr__(self, name, tuple(value))
            elif name == "stop_ids":
                # Required: None is no board, unlike the optional filters'
                # None (no filter).
                raise TypeError("stop_ids must be a sequence of ids, not None")
        # A negative limit would slice rows off the END of the board.
        if self.limit is not None and self.limit < 0:
            raise ValueError(f"limit must be non-negative, got {self.limit}")


@dataclass(frozen=True)
class AlertsQuery:
    """One board inside a :meth:`TransitFeedHandle.get_board_alerts` batch.

    ``stop_ids`` and ``route_ids`` describe the board as
    :meth:`TransitFeedHandle.get_alerts` takes them: ``None``, their
    default, is no filter, and an empty sequence matches nothing (the
    board's alerts are ``[]``, by the library's one rule for id filters).
    ``AlertsQuery()`` asks for every alert of the feed. A bare string is a
    ``TypeError``.
    """

    stop_ids: Sequence[str] | None = None
    route_ids: Sequence[str] | None = None

    def __post_init__(self) -> None:
        """Validate, then copy each id sequence into a tuple (see ArrivalsQuery)."""
        for name in ("stop_ids", "route_ids"):
            value = getattr(self, name)
            if isinstance(value, str):
                raise TypeError(f"{name} must be a sequence of ids, not a str")
            if value is not None:
                object.__setattr__(self, name, tuple(value))


@dataclass(frozen=True)
class TripQuery:
    """One origin->destination request in a ``get_upcoming_trips`` batch.

    Each end is one stop (``origin_stop_id``, ``destination_stop_id``) or a
    set of stops (``origin_stop_ids``, ``destination_stop_ids``: a
    station's platforms, say), exactly one form per end. With sets, every
    origin-destination pair is queried and the journeys merged: nearest
    effective origin departure first, then earliest arrival. One boarding
    (a run -- ``trip_id`` and ``service_date`` -- at one origin call) that
    reaches several destination stops is one row, its earliest arrival;
    two boardings of one run (a loop trip calling at the origins twice)
    are two rows, as in a single-id query. The origin call is the origin
    stop and scheduled departure; a realtime-only call without a
    scheduled time is named by its own predicted times. A row with no
    ``service_date`` (a NEW trip realtime names no day for) merges only
    with the other undated rows of its trip, never with a dated one; a
    row with no ``trip_id`` has no identity and is never merged. An empty
    set asks for nothing: ``[]``, adding no read and no request of its own
    to the batch (the filter rule). A query whose sets give one pair
    answers exactly as the single-id query.

    ``limit`` caps this query's result, nearest effective origin departure
    first; ``None`` means unlimited (only allowed with an explicit ``end``)
    and zero asks for an empty result, answered as an empty set is.
    """

    origin_stop_id: str | None = None
    destination_stop_id: str | None = None
    limit: int | None = 10
    origin_stop_ids: Sequence[str] | None = None
    destination_stop_ids: Sequence[str] | None = None

    def __post_init__(self) -> None:
        """Check each end's form and the limit; copy the stop sets to tuples.

        The copy is what makes the frozen query actually immutable, as in
        :class:`ArrivalsQuery`.
        """
        for end in ("origin", "destination"):
            one = getattr(self, f"{end}_stop_id")
            many = getattr(self, f"{end}_stop_ids")
            if isinstance(many, str):
                raise TypeError(f"{end}_stop_ids must be a sequence of ids, not a str")
            if (one is None) == (many is None):
                raise ValueError(
                    f"give exactly one of {end}_stop_id and {end}_stop_ids"
                )
            if many is not None:
                object.__setattr__(self, f"{end}_stop_ids", tuple(many))
        # A negative limit would slice rows off the end.
        if self.limit is not None and self.limit < 0:
            raise ValueError(f"limit must be non-negative, got {self.limit}")


@dataclass(frozen=True)
class StopArrival:
    """An upcoming (or realtime-added) arrival/departure at a stop.

    The trailing descriptive fields come from the static schedule:
    ``wheelchair_accessible``/``bikes_allowed`` describe the trip
    (``wheelchair_accessible`` as its TripUpdate's VehicleDescriptor
    states it where it does, which "will overwrite the value from the
    GTFS"; an attached ``vehicle`` carries its own),
    ``pickup_type``/``drop_off_type``/``timepoint_exact``/``stop_headsign``
    describe this stop's stop_time row (``stop_headsign`` is the per-stop
    override of the trip-level ``headsign``). ``timepoint_exact`` is True
    when the scheduled times are exact (GTFS's default when the column is
    absent or blank), False for approximate times -- including every
    repetition of headway-based (``exact_times`` 0) frequency service, which
    "does not follow a fixed schedule" -- and None when the value is outside
    the 0/1 vocabulary. A call the feed times by only its arrival or only
    its departure reports that time as both. ``trip_short_name``/``block_id`` are the
    trip's verbatim ``trip_short_name``/``block_id`` cells -- ``block_id``
    is raw string exposure only (no block-continuation computation).
    ``vehicle`` is the live position of the vehicle serving this call,
    present only when the query asked for vehicles AND exactly one
    vehicle could be pinned to the row; it stays None when the feed
    publishes no positions, when none matches, or when the match would be
    a guess. ``vehicle_id`` is the id the TripUpdates feed named, and is
    independent of whether a position for it was found.
    ``stop`` and ``route`` are the whole static records rather than a
    handful of copied columns, so platform codes, coordinates, route
    colours and the rest are reachable without a second lookup; use
    ``route.display_name``/``stop.name`` for the human-readable strings.
    ``stop_id``/``route_id`` stay the ids a feed referenced (read trimmed), which
    is what RT rows and filters key on, and a ``route_id`` naming a route
    absent from routes.txt leaves ``route`` None rather than inventing
    one. ``direction_id`` stays a raw int (0/1 with feed-defined meaning),
    matching :attr:`UpcomingTrip.direction_id`.
    Rows of a realtime-only trip (NEW, ADDED, or a REPLACEMENT
    run, whose static schedule "isn't used") have no stop_times row: their
    scheduled times are the update's own ``scheduled_time`` (None where it
    gives none) and their predictions its times. ``service_id``, the
    stop_time descriptors, ``bikes_allowed`` and ``block_id`` are None,
    and ``wheelchair_accessible`` too unless the update states it (a
    replacement's is its trip's unless the update states one);
    ``route_id``, ``direction_id``,
    ``headsign`` and ``trip_short_name`` are what the update gives
    (TripProperties for the last two) -- a replacement shows under the
    trip it replaces (its ``trip_id``, a frequency repetition's own -- a
    headway-based run's, its own start's -- route
    and direction; its headsign where the update gives none). A
    DUPLICATED copy is its original moved to the copy's start: its own
    ``trip_id`` (``TripProperties.trip_id``), the original's schedule
    shifted -- or, where its updates state ``scheduled_time``, those
    updates' stops and times -- and the original's descriptors (headsign
    and short name unless TripProperties gives them), but no
    ``service_id`` and no ``block_id``: a block is the vehicle's sequence
    of scheduled trips, which a copy at another time is not part of. A
    realtime run of headway-based (``exact_times`` 0) frequency service is
    built the same way: its trip moved to the run's own start, under the
    ``{trip_id}#{start_secs}`` id of that start, in place of the repetition
    whose headway slot holds it; it keeps its trip's ``service_id``, only
    its updates' times predict it, and its ``delay_seconds`` is None (such
    service "does not follow a fixed schedule"). A run a TripModifications
    detour rebuilds is shown the same way, as realtime's: still its own
    trip -- id, descriptors, ``service_id`` and ``block_id`` -- on its
    rebuilt calls, a replacement stop with stop_times' defaults and no
    prediction, and a kept stop's ``delay_seconds`` only where the detour
    left its schedule alone.

    ``predicted_arrival``/``predicted_departure`` are each event's own
    prediction; ``delay_seconds`` is the delay realtime gives this stop --
    its own update's departure delay, else its arrival delay (an event's
    time against the schedule, else its delay; None if the update states
    neither), or, for a stop with no update of its own, the delay
    propagated from an earlier stop or the trip-level one. With different
    arrival and
    departure delays it is the departure's, so read the arrival's lateness
    off ``predicted_arrival``, not ``delay_seconds``. An event a stop's own
    update does not give is not predicted (None), even when the other event
    is; :attr:`effective_departure` is when the vehicle leaves as the board
    orders it.

    ``canceled`` marks a scheduled run realtime says will not operate
    (GTFS-RT CANCELED): the row stays on the board, at its scheduled time,
    so riders see the cancellation, with no prediction and no vehicle;
    ``realtime`` is True, a cancellation being realtime information. A run
    realtime DELETES "must not be shown to users" and has no row at all.

    ``alerts`` are the service alerts that apply to this row, only with
    ``with_alerts``: those with a selector matching its run (its trip, the
    repetition's start or a plain trip's first departure, and service
    day), route, route type, agency, direction, and this stop or its
    parent station (see :meth:`ServiceAlert.applies_to`). An alert's trip
    names its run as a TripUpdate's does: without a trip_id, the one trip
    its route, direction and start resolve to; a plain trip without a
    date, the run its trip_id names at the alert feed's time. Every period
    is kept: :meth:`ServiceAlert.is_active` says which apply now.

    ``service_date`` is the GTFS service day of the run the row belongs
    to: past midnight a trip runs on the previous day's service (a 25:31
    departure is the next clock day at 01:31), so it tells two runs of one
    trip apart. A realtime-only trip's is the day of the run it is (the
    run it replaces, a detoured or headway-based run's, or its own
    TripDescriptor ``start_date``); None when realtime names no day.
    """

    stop_id: str
    stop: Stop | None
    route_id: str | None
    route: Route | None
    trip_id: str | None
    service_id: str | None
    headsign: str | None
    scheduled_arrival: datetime | None
    scheduled_departure: datetime | None
    predicted_arrival: datetime | None
    predicted_departure: datetime | None
    delay_seconds: int | None
    realtime: bool
    canceled: bool
    vehicle_id: str | None
    vehicle: VehiclePosition | None
    wheelchair_accessible: WheelchairAccess | None
    bikes_allowed: BikesAllowed | None
    direction_id: int | None
    pickup_type: PickupDropOffType | None
    drop_off_type: PickupDropOffType | None
    timepoint_exact: bool | None
    stop_headsign: str | None
    trip_short_name: str | None
    block_id: str | None
    alerts: tuple[ServiceAlert, ...] = ()
    service_date: date | None = None

    @property
    def effective_departure(self) -> datetime | None:
        """When the vehicle leaves this stop, as boards are ordered and kept.

        The predicted departure if realtime gives one; else the later of
        the scheduled departure and the predicted arrival -- a vehicle does
        not leave before it arrives, so a late terminus whose update gives
        only its arrival is shown at that arrival. None for a row with no
        time at all.
        """
        return _effective_departure(
            self.predicted_departure, self.scheduled_departure, self.predicted_arrival
        )


@dataclass(frozen=True)
class UpcomingTrip:
    """An upcoming origin-to-destination journey on one trip.

    The shape Home Assistant's legacy ``gtfs`` sensor needs: the next
    departure from an origin stop on a trip that later serves the
    destination stop. A scheduled trip always has both scheduled times; a
    realtime-only trip (NEW, or a REPLACEMENT run, whose static
    schedule "isn't used") has only the ones its update gives
    (``scheduled_time``), a DUPLICATED copy or a run of headway-based
    frequency service its trip's moved to its start (a copy's updates'
    own, where they state ``scheduled_time``), and its other fields as on
    :class:`StopArrival`.
    Realtime predicts the events its updates give:
    ``predicted_departure``/``origin_predicted_arrival`` at the origin and
    ``predicted_arrival`` at the destination, each None when realtime says
    nothing about that event (a feed sending only arrivals predicts no
    departure). ``delay_seconds`` is the origin's delay -- its update's
    departure delay, else its arrival delay (None if the origin's own
    update states neither); an origin with no update of its own takes the
    carried or trip-level delay. A trip
    is offered only where the rider can board and alight: never from a call
    with no pickup (``pickup_type`` 1) or to one with no drop-off
    (``drop_off_type`` 1).

    ``wheelchair_accessible``/``bikes_allowed``/``direction_id`` describe
    the trip (``wheelchair_accessible`` overridden by realtime as on
    :class:`StopArrival`; ``direction_id`` stays a raw int: 0/1 with
    feed-defined meaning), as do ``trip_short_name``/``block_id`` (verbatim cells;
    ``block_id`` is raw string exposure only -- no block-continuation
    computation). The ``origin_*``/``destination_*`` descriptors come from the
    stop_time rows at each end, with the same semantics as the matching
    :class:`StopArrival` fields (``timepoint_exact`` defaults to True when
    the GTFS column is absent or blank).

    ``route``/``origin_stop``/``destination_stop`` are the whole static
    records, matching :class:`StopArrival`: route colours, platform codes
    and coordinates are reachable without a second lookup, and
    ``route.display_name``/``stop.name`` give the human-readable strings.
    The ``*_stop_id`` fields stay as the ids the query named, which is
    what callers passed in and what RT rows key on.

    ``alerts`` are those that apply to the journey, only with
    ``with_alerts``: as on :class:`StopArrival`, at the origin or the
    destination.

    ``is_first``/``is_last`` mark whether this departure is the first/last
    scheduled departure OF ITS SERVICE DAY for this origin->destination
    pair -- legacy ``gtfs`` sensor parity; they describe the static
    schedule, so a realtime-only trip is neither. A
    past-midnight departure (>24:00:00) is flagged relative to the
    service day it belongs to, not the clock day it happens on, and
    frequencies.txt repetitions count as ordinary trips (the day's
    first repetition is the first departure).

    ``vehicle_id``/``vehicle`` identify the vehicle running this trip, as
    on :class:`StopArrival`: the id from the origin's realtime prediction,
    and the live :class:`VehiclePosition` when the query asked for
    vehicles and one could be pinned to this trip instance.

    ``canceled`` marks a run realtime says will not operate, kept and
    ordered at its scheduled departure with no prediction and no vehicle,
    as on :class:`StopArrival`; it counts toward a query's ``limit``.

    ``service_date`` is the GTFS service day of the run the journey
    rides: past midnight a trip runs on the previous day's service (a 25:31
    departure is the next clock day at 01:31), so it tells two runs of one
    trip apart. A realtime-only trip's is the day of the run it is (the
    run it replaces, a detoured or headway-based run's, or its own
    TripDescriptor ``start_date``); None when realtime names no day.
    """

    trip_id: str
    route_id: str | None
    service_id: str | None
    route: Route | None
    headsign: str | None
    origin_stop_id: str
    origin_stop: Stop | None
    destination_stop_id: str
    destination_stop: Stop | None
    scheduled_departure: datetime | None
    predicted_departure: datetime | None
    origin_predicted_arrival: datetime | None
    scheduled_arrival: datetime | None
    predicted_arrival: datetime | None
    delay_seconds: int | None
    realtime: bool
    canceled: bool
    vehicle_id: str | None
    vehicle: VehiclePosition | None
    wheelchair_accessible: WheelchairAccess | None
    bikes_allowed: BikesAllowed | None
    direction_id: int | None
    origin_pickup_type: PickupDropOffType | None
    origin_drop_off_type: PickupDropOffType | None
    origin_timepoint_exact: bool | None
    origin_stop_headsign: str | None
    destination_pickup_type: PickupDropOffType | None
    destination_drop_off_type: PickupDropOffType | None
    destination_timepoint_exact: bool | None
    destination_stop_headsign: str | None
    is_first: bool
    is_last: bool
    trip_short_name: str | None
    block_id: str | None
    alerts: tuple[ServiceAlert, ...] = ()
    service_date: date | None = None

    @property
    def effective_departure(self) -> datetime | None:
        """When the trip leaves its origin, as journeys are ordered and kept.

        The predicted departure if realtime gives one; else the later of
        the scheduled departure and the origin's predicted arrival -- a
        vehicle does not leave before it arrives. Never None for a journey
        a query returns.
        """
        return _effective_departure(
            self.predicted_departure,
            self.scheduled_departure,
            self.origin_predicted_arrival,
        )


@dataclass(frozen=True)
class CarriageDetail:
    """One carriage of a multi-carriage vehicle (GTFS-RT 2.1).

    ``occupancy_percentage`` is -1 in the protobuf when unset; that
    sentinel becomes None here rather than surfacing as a negative
    percentage. An unset ``occupancy_status`` is the proto's declared
    default, NO_DATA_AVAILABLE (None only for a value outside the
    vocabulary). ``carriage_sequence`` numbers the carriages 1 to n from
    the vehicle's front: a vehicle whose carriages are not numbered so
    reports none (the spec says to discard them all).
    """

    id: str | None
    label: str | None
    occupancy_status: OccupancyStatus | None
    occupancy_percentage: int | None
    carriage_sequence: int


@dataclass(frozen=True)
class AlertImage:
    """One localized variant of an alert's image."""

    url: str
    media_type: str | None
    language: str | None


@dataclass(frozen=True)
class VehiclePosition:
    """A live vehicle position from a GTFS-RT feed.

    ``latitude``/``longitude`` are None for a vehicle that reports no
    position -- it may say only which trip it runs and where along it, as
    a docked :class:`GbfsVehicle` may -- or one with a coordinate that
    isn't finite or a latitude past a pole, which is no place (both None,
    as GBFS drops such a position). A zone filter never includes a
    vehicle without a position. ``bearing``, ``speed`` and ``odometer``
    are each None when unset or not finite, and kept otherwise, with a
    position or without: the spec doesn't tie them to the fix.

    ``stop_id``/``current_stop_sequence`` identify the vehicle's current
    stop as the producer sent them (read trimmed, unresolved). ``current_status``
    describes the vehicle's relationship to the stop
    ``current_stop_sequence`` names: it is "Ignored if
    current_stop_sequence is missing" (None), and with one an unset status
    is IN_TRANSIT_TO, which "is assumed".
    ``timestamp`` is when the position was measured, or, for a vehicle
    that does not say, when the message was built (the spec has consumers
    "use the message timestamp"); None when neither says, and when the
    vehicle's own can't be read (listed in ``unreadable_fields``).
    ``congestion_level`` is None when unset (its protobuf default,
    UNKNOWN_CONGESTION_LEVEL, carries no information to synthesize);
    ``license_plate`` is the vehicle descriptor's plate.

    ``route``/``stop`` are the whole static records, matching
    :class:`StopArrival`; ``route_id``/``stop_id`` are the ids the
    producer sent (read trimmed, as a static cell is), which may name
    something the static dataset does not have (leaving the record None).

    ``trip_start_date``/``trip_start_time`` are the parsed
    ``TripDescriptor.start_date``/``start_time`` (a GTFS time: since the
    start of the service day, as GTFS-Flex windows are) -- the pair that pins
    WHICH instance of a trip this vehicle is running. Without them a
    frequency-based trip's concurrent repetitions cannot be told apart.
    Both are None when absent or blank, and when stated but unreadable.

    ``unreadable_fields`` names the fields the vehicle states but that
    can't be read, spelled as the spec's fields of the VehiclePosition
    message, in this record's order: ``position.latitude`` and
    ``position.longitude`` (a position that is no place: both listed,
    both None), ``position.bearing`` and ``position.speed`` (not finite),
    ``trip.start_date`` and ``trip.start_time`` (they don't parse, or a
    time past what a duration holds: the vehicle then rides no run),
    ``position.odometer`` (not finite), and ``timestamp`` (no datetime
    holds it: None, where the message's stands in only for a vehicle that
    sends none). None there means unknown, not absent.
    """

    vehicle_id: str | None
    label: str | None
    latitude: float | None
    longitude: float | None
    bearing: float | None
    speed: float | None
    route_id: str | None
    route: Route | None
    trip_id: str | None
    trip_start_date: date | None
    trip_start_time: timedelta | None
    occupancy_status: OccupancyStatus | None
    occupancy_percentage: int | None
    carriages: tuple[CarriageDetail, ...]
    wheelchair_accessible: WheelchairAccess | None
    odometer: float | None
    timestamp: datetime | None
    current_status: VehicleStopStatus | None
    congestion_level: CongestionLevel | None
    stop_id: str | None
    stop: Stop | None
    current_stop_sequence: int | None
    license_plate: str | None
    unreadable_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class TripSelector:
    """The trip an alert's EntitySelector names (a GTFS-RT TripDescriptor).

    Field names are the spec's; ``start_date``/``start_time`` are parsed,
    as on :class:`VehiclePosition`. With a ``trip_id`` it names that trip
    -- one run of it where ``start_date``/``start_time`` say which. Without
    one it names the run of ``route_id`` and ``direction_id`` that starts
    at ``start_time`` on ``start_date``, all four set (a trip without them
    is not kept).
    """

    trip_id: str | None
    route_id: str | None
    direction_id: int | None
    start_date: date | None
    start_time: timedelta | None


@dataclass(frozen=True)
class EntitySelector:
    """One ``informed_entity`` of an alert: the fields it names, joined by AND.

    "If several are given, they should be interpreted as being joined by
    the logical AND operator ... in order for an alert to apply to an
    entity in GTFS it must match all of the provided EntitySelector
    fields." ``route_type`` is a raw int (an open vocabulary, as on
    :attr:`Route.type`); ``direction_id`` a raw 0/1.
    """

    agency_id: str | None
    route_id: str | None
    route_type: int | None
    direction_id: int | None
    trip: TripSelector | None
    stop_id: str | None


def _selects(
    selector: EntitySelector,
    *,
    agency_id: str | None,
    route_id: str | None,
    route_type: int | None,
    direction_id: int | None,
    stop_id: str | None,
    trip_id: str | None,
    start_date: date | None,
    start_time: timedelta | None,
) -> bool:
    """Whether an entity with these values matches every field ``selector`` names.

    A value the entity does not give cannot match a field the selector
    names. A selector naming nothing selects nothing (the spec requires at
    least one field).
    """
    named: tuple[tuple[object, object], ...] = (
        (selector.agency_id, agency_id),
        (selector.route_id, route_id),
        (selector.route_type, route_type),
        (selector.direction_id, direction_id),
        (selector.stop_id, stop_id),
    )
    trip = selector.trip
    if trip is not None:
        # A trip_id implies its route and direction; without one, they and
        # the start pick the run out.
        named += (
            ((trip.trip_id, trip_id),)
            if trip.trip_id is not None
            else ((trip.route_id, route_id), (trip.direction_id, direction_id))
        ) + ((trip.start_date, start_date), (trip.start_time, start_time))
    wanted = [(field, value) for field, value in named if field is not None]
    return bool(wanted) and all(field == value for field, value in wanted)


@dataclass(frozen=True)
class ServiceAlert:
    """A service alert from a GTFS-RT feed.

    ``informed_entities`` are the alert's EntitySelectors, one per
    ``informed_entity``, each the AND of the fields it names; the alert
    applies to an entity any of them matches (:meth:`applies_to`). A
    selector that cannot say what it names is left out rather than read
    wider: a malformed start date or time; a trip without trip_id that
    lacks any of route_id, direction_id, start_date and start_time (it is
    not one run, and its route_id "cannot be used ... to specify a
    route-wide alert"); a direction_id without a route_id ("route_id must
    also be provided"). An alert with no selector applies to nothing.

    ``agency_ids``/``route_ids``/``route_types``/``direction_ids``/
    ``stop_ids``/``trip_ids`` list the distinct values the selectors name,
    sorted: an index, not a scope test (a selector naming route R and stop
    S puts R and S in them, though the alert applies to R only at S).

    ``cause``/``effect``/``severity`` take the proto's declared defaults
    (UNKNOWN_CAUSE, UNKNOWN_EFFECT, UNKNOWN_SEVERITY) when unset; None only
    for a value outside the vocabulary. ``active_periods`` are (start, end)
    pairs, None where a bound is absent (minus or plus infinity).
    """

    id: str
    header: str | None
    description: str | None
    tts_header: str | None
    tts_description: str | None
    cause: AlertCause | None
    cause_detail: str | None
    effect: AlertEffect | None
    effect_detail: str | None
    severity: AlertSeverity | None
    images: tuple[AlertImage, ...]
    image_alternative_text: str | None
    informed_entities: tuple[EntitySelector, ...]
    active_periods: tuple[tuple[datetime | None, datetime | None], ...]
    url: str | None

    @property
    def agency_ids(self) -> tuple[str, ...]:
        """Every agency_id a selector names."""
        return _named(s.agency_id for s in self.informed_entities)

    @property
    def route_ids(self) -> tuple[str, ...]:
        """Every route_id a selector names, a trip-run selector's included."""
        return _named(
            route_id
            for s in self.informed_entities
            for route_id in (s.route_id, _run_part(s.trip, "route_id"))
        )

    @property
    def route_types(self) -> tuple[int, ...]:
        """Every route_type a selector names."""
        return _named(s.route_type for s in self.informed_entities)

    @property
    def direction_ids(self) -> tuple[int, ...]:
        """Every direction_id a selector names, a trip-run selector's included."""
        return _named(
            direction_id
            for s in self.informed_entities
            for direction_id in (s.direction_id, _run_part(s.trip, "direction_id"))
        )

    @property
    def stop_ids(self) -> tuple[str, ...]:
        """Every stop_id a selector names."""
        return _named(s.stop_id for s in self.informed_entities)

    @property
    def trip_ids(self) -> tuple[str, ...]:
        """Every trip_id a selector's trip names."""
        return _named(s.trip.trip_id for s in self.informed_entities if s.trip)

    def applies_to(
        self,
        *,
        agency_id: str | None = None,
        route_id: str | None = None,
        route_type: int | None = None,
        direction_id: int | None = None,
        stop_id: str | None = None,
        trip_id: str | None = None,
        start_date: date | None = None,
        start_time: timedelta | None = None,
    ) -> bool:
        """Return True if the alert applies to the entity these values describe.

        It does when one of its selectors matches: every field the selector
        names equals the value given for it ("it must match all of the
        provided EntitySelector fields"). A value not given matches no
        field that names one, so describe the entity in full: a stop and
        route alert applies to ``stop_id=S, route_id=R``, not to
        ``stop_id=S`` alone, and a selector naming one run of a trip
        (``start_date``, ``start_time``: its TripDescriptor start date and
        start time) applies only where those are given. A ``trip_id`` is
        the trip a selector names, its route and direction implied.
        """
        return any(
            _selects(
                selector,
                agency_id=agency_id,
                route_id=route_id,
                route_type=route_type,
                direction_id=direction_id,
                stop_id=stop_id,
                trip_id=trip_id,
                start_date=start_date,
                start_time=start_time,
            )
            for selector in self.informed_entities
        )

    def is_active(self, at: datetime) -> bool:
        """Return True if the alert is active at the given instant.

        An alert with no active periods is always active. A period "is
        considered active at time t if t is greater than or equal to the
        start time and less than the end time"; an absent bound is
        unbounded on that side. A naive ``at`` raises ``ValueError``.
        """
        _require_aware(at)
        if not self.active_periods:
            return True
        return any(
            (start is None or start <= at) and (end is None or at < end)
            for start, end in self.active_periods
        )


def _run_part(trip: TripSelector | None, name: str) -> Any:
    """Return a trip-run selector's route_id or direction_id, else None.

    Only a trip without trip_id names them (one with an id implies its own).
    """
    return getattr(trip, name) if trip is not None and trip.trip_id is None else None


def _named[T: (str, int)](values: Iterable[T | None]) -> tuple[T, ...]:
    """Return the distinct values present, sorted."""
    return tuple(sorted({value for value in values if value is not None}))


@dataclass(frozen=True)
class GbfsStation:
    """A GBFS station: information + status merged.

    ``rental_uris`` passes through the station's deep-link table as
    provided (keys ``android``/``ios``/``web`` per the spec, any string
    key kept); None when the document omits it.

    ``vehicle_types_available`` maps vehicle type id -> count; {} when the
    station publishes an empty breakdown (zero of every type), None when it
    is absent or has no usable entries.

    ``latitude``/``longitude`` are None when the station states no usable
    position: a coordinate that isn't a finite number, a latitude past a
    pole, or only half a position. ``unreadable_fields`` then names each
    of ``lat``/``lon`` the station states (not blank), so None alone means
    the document left it out.
    """

    id: str
    name: str | None
    latitude: float | None
    longitude: float | None
    short_name: str | None
    capacity: int | None
    bikes_available: int | None
    docks_available: int | None
    bikes_disabled: int | None
    docks_disabled: int | None
    is_installed: bool | None
    is_renting: bool | None
    is_returning: bool | None
    is_virtual_station: bool | None
    last_reported: datetime | None
    address: str | None
    cross_street: str | None
    post_code: str | None
    region_id: str | None
    vehicle_types_available: Mapping[str, int] | None
    rental_uris: Mapping[str, str] | None
    unreadable_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Freeze mapping fields given as plain dicts."""
        _freeze_mappings(self, "vehicle_types_available", "rental_uris")


@dataclass(frozen=True)
class GbfsVehicle:
    """A GBFS vehicle that is not in active rental.

    A free-floating vehicle always has a position; a docked one (with a
    ``station_id``) need not report one (GBFS 2.1+: ``lat``/``lon`` are
    REQUIRED only without ``station_id``), so its ``latitude`` and
    ``longitude`` may be None -- it is at its station.

    ``rental_uris`` passes through the vehicle's deep-link table as
    provided (keys ``android``/``ios``/``web`` per the spec, any string
    key kept); None when the document omits it.

    ``available_until`` (GBFS 2.3+) is when any rental of the vehicle must
    be over; None when the document omits it or leaves it empty, which
    GBFS reads as "available indefinitely". A value stated but unreadable
    (no offset, so no instant; not a Datetime string at all) is None too,
    and is then named in ``unreadable_fields``, so None alone keeps its
    spec meaning. So are ``lat``/``lon`` when stated (not blank) but
    making no usable position, as on :class:`GbfsStation`: a docked
    vehicle like that is kept, and a zone places it at its station.
    """

    id: str
    latitude: float | None
    longitude: float | None
    is_reserved: bool | None
    is_disabled: bool | None
    vehicle_type_id: str | None
    current_range_m: float | None
    current_fuel_percent: float | None
    last_reported: datetime | None
    station_id: str | None
    home_station_id: str | None
    pricing_plan_id: str | None
    rental_uris: Mapping[str, str] | None
    available_until: datetime | None = None
    unreadable_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """Freeze the mapping field when given as a plain dict."""
        _freeze_mappings(self, "rental_uris")

    def is_available(self, at: datetime) -> bool | None:
        """Return whether GBFS lists the vehicle as rentable at the given instant.

        False when it is reserved or disabled, or when its
        ``available_until`` is at or before ``at`` (a rental would have to
        be over before it began). Otherwise None when a flag is unknown
        (GBFS requires both, but a feed can leave one out or send a value
        this library can't read) or ``available_until`` is stated but
        unreadable (it may have passed). True otherwise: neither flag set
        and no deadline reached. Docked or free-floating is
        ``station_id``'s to say.

        This reads the vehicle's own fields only. GBFS 3.0 keeps
        ``is_disabled`` False for a vehicle that is rentable but for the
        system being closed, and a docked vehicle is also subject to its
        station's ``is_renting``; neither is weighed here. A naive ``at``
        raises ``ValueError``.
        """
        _require_aware(at)
        if self.is_reserved or self.is_disabled:
            return False
        if self.available_until is not None and self.available_until <= at:
            return False
        if (
            self.is_reserved is None
            or self.is_disabled is None
            or "available_until" in self.unreadable_fields
        ):
            return None
        return True


@dataclass(frozen=True)
class FeedInfo:
    """The static feed's own metadata record (feed_info.txt).

    Text fields are verbatim cells (empty -> None); ``start_date``/
    ``end_date`` are the ``feed_start_date``/``feed_end_date`` cells
    parsed leniently from YYYYMMDD (absent, malformed, or
    calendar-invalid -> None -- descriptive metadata never fails a
    build). GTFS defines feed_info.txt as a single-record file; if a
    producer ships several data rows, the FIRST one wins and the rest
    are ignored.
    """

    publisher_name: str | None
    publisher_url: str | None
    lang: str | None
    version: str | None
    start_date: date | None
    end_date: date | None
    contact_email: str | None
    contact_url: str | None


@dataclass(frozen=True)
class FlexPolygon:
    """One polygon of a GTFS-Flex zone, as ``(latitude, longitude)`` rings.

    ``exterior`` is the outer ring and ``holes`` the rings cut out of it,
    each exactly as locations.geojson gives it (closed: the last position
    repeats the first), with GeoJSON's ``[longitude, latitude]`` swapped.
    """

    exterior: tuple[tuple[float, float], ...]
    holes: tuple[tuple[tuple[float, float], ...], ...]


@dataclass(frozen=True)
class FlexLocation:
    """A GTFS-Flex zone where riders may request pickup or drop off.

    A locations.geojson Feature: ``id`` is the one ``stop_times.location_id``
    names, ``name``/``description`` its ``stop_name``/``stop_desc``
    properties -- each trimmed and None when blank, as a CSV cell is -- and
    ``polygons`` its Polygon (one) or MultiPolygon (each part). A Feature
    without an id or with any malformed ring is not kept: a zone with only
    some of its parts would be smaller than the producer's.
    """

    id: str
    name: str | None
    description: str | None
    polygons: tuple[FlexPolygon, ...]


@dataclass(frozen=True)
class LocationGroup:
    """A GTFS-Flex group of stops where riders may request pickup or drop off.

    ``id`` is the one ``stop_times.location_group_id`` names; ``stop_ids``
    are its stops from location_group_stops.txt, in file order, each once.
    """

    id: str
    name: str | None
    stop_ids: tuple[str, ...]


@dataclass(frozen=True)
class BookingRule:
    """How a GTFS-Flex ride is booked (booking_rules.txt).

    Field names are the spec's, with ``id`` for ``booking_rule_id``.
    ``prior_notice_last_time``/``prior_notice_start_time`` are GTFS times:
    time since the start of their day (noon minus 12 hours), as
    ``timedelta``. Durations are minutes, as the file gives them.
    Every cell is kept as the file states it, even one the spec forbids
    for this ``booking_type``; unparseable cells are None, and an unknown
    ``booking_type`` is None. ``unreadable_fields`` names the prior-notice
    fields the file states but that can't be read (unparseable, or a time
    past what a duration holds): None there means unknown, not absent.
    """

    id: str
    booking_type: BookingType | None
    prior_notice_duration_min: int | None
    prior_notice_duration_max: int | None
    prior_notice_last_day: int | None
    prior_notice_last_time: timedelta | None
    prior_notice_start_day: int | None
    prior_notice_start_time: timedelta | None
    prior_notice_service_id: str | None
    message: str | None
    pickup_message: str | None
    drop_off_message: str | None
    phone_number: str | None
    info_url: str | None
    booking_url: str | None
    unreadable_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class Frequency:
    """One frequencies.txt row: when a frequency-based trip repeats.

    Only a row that makes a start is one: a row whose ``end_time`` is not
    after its ``start_time`` repeats the trip at no time, and is left out.
    Field names are the spec's. The trip repeats at ``start_time``, then
    every ``headway_secs`` seconds, while before ``end_time`` (both GTFS
    times: time since the start of the service day; None past what a
    duration holds, garbage). ``exact_times`` is
    True for 1 (a fixed schedule), False for 0 or empty (service that
    "does not follow a fixed schedule"), and None where the cell is
    unparseable.
    """

    start_time: timedelta | None
    end_time: timedelta | None
    headway_secs: int
    exact_times: bool | None


@dataclass(frozen=True)
class OnDemandService:
    """One GTFS-Flex call: on-demand pickup or drop-off at a place, in a window.

    A stop_times row serving a zone (``location_id``), a group of stops
    (``location_group_id``) or a stop within a pickup/drop-off window
    (``stop_id``), as its trip runs on any of its ``service_id``'s days.
    Field names are the spec's. ``start_pickup_drop_off_window``/
    ``end_pickup_drop_off_window`` are GTFS times: time since the start of
    the service day (noon minus 12 hours). Either is None where the feed
    gives none, where a frequencies.txt repetition would move it before its
    service day starts, on a frequencies.txt trip with no timed call (see
    ``exact_times``), or past what a duration holds (garbage) -- unknown,
    never "no limit".

    A frequency-based trip's call is one entry, however often the trip
    repeats: ``trip_id`` is the trip's own, the windows are the ones the
    feed states for it, ``frequencies`` are its frequencies.txt rows in file
    order (those making a start: see :class:`Frequency`), and
    ``template_departure`` is the time its repetitions start from -- the
    departure of its first timed call that is not a GTFS-Flex window (None,
    like a window, past what a duration holds). The trip repeats at each
    start a row makes (a start two rows make is made once, by the row listed
    first), and its repetition starting at ``S`` is this call moved by ``S -
    template_departure``: trip id ``{trip_id}#{S in seconds}``, each window
    moved (None if that falls before the service day starts), and
    ``exact_times`` that of the row making ``S``. A dated window of a
    repetition (:class:`OnDemandWindow`) carries that repetition as its
    ``service``. On every other call ``frequencies`` is empty and
    ``template_departure`` None.

    ``pickup_type``/``drop_off_type`` say whether, and how, a rider may be
    picked up or dropped off there ("travel is possible from one stop or
    location to any stop or location later in the trip" where they and the
    windows allow). As everywhere, a blank cell is ``REGULAR`` ("0 or
    empty"), though the spec forbids 0 on a call with a window: the value
    is kept as the feed states it.

    Each id the row names comes with its record (``route``, ``location``,
    ``location_group``, ``stop``, the booking rules), None where the
    dataset lacks it: an id without its record is a reference the feed
    could not resolve, not an absence. A row naming two places (which the
    spec forbids) keeps both.

    ``exact_times`` says whether the windows are as stated: True on a plain
    trip and on a repetition of a frequencies.txt trip with
    ``exact_times=1``; False on a repetition of a headway-based one
    (``exact_times=0``, service that "does not follow a fixed schedule"),
    whose windows move with an approximate start, like
    :attr:`StopArrival.timepoint_exact`; None where frequencies.txt's
    exact_times is unparseable, and on a frequencies.txt trip with no timed
    call to repeat from (Flex calls alone, or windows around untimed stops:
    it is kept as one trip, and its windows are None, the template's being
    no run's). On a frequency-based trip's entry it is what every row's
    ``exact_times`` is, where they agree, else None.
    """

    trip_id: str
    route_id: str
    route: Route | None
    service_id: str
    headsign: str | None
    stop_headsign: str | None
    stop_sequence: int
    start_pickup_drop_off_window: timedelta | None
    end_pickup_drop_off_window: timedelta | None
    location_id: str | None
    location: FlexLocation | None
    location_group_id: str | None
    location_group: LocationGroup | None
    stop_id: str | None
    stop: Stop | None
    pickup_type: PickupDropOffType | None
    drop_off_type: PickupDropOffType | None
    pickup_booking_rule_id: str | None
    pickup_booking_rule: BookingRule | None
    drop_off_booking_rule_id: str | None
    drop_off_booking_rule: BookingRule | None
    wheelchair_accessible: WheelchairAccess | None
    exact_times: bool | None
    frequencies: tuple[Frequency, ...] = ()
    template_departure: timedelta | None = None


@dataclass(frozen=True)
class BookingWindow:
    """When a ride in one on-demand window can be booked, under ``rule``.

    The span of booking times valid for SOME ride in the window: a ride
    late in the window may be booked later than one early in it. It is
    measured from this call's own window (the "travel" the rule counts
    back from) and its service date; days before travel are calendar days,
    or the days ``prior_notice_service_id`` runs (``booking_type=2``
    only). For a drop-off it is measured from the drop-off's own window,
    so ``latest`` bounds a booking that the ride's pickup may need sooner;
    on a headway-based repetition it is as approximate as the window (see
    ``OnDemandService.exact_times``). Each ``booking_type`` reads only the
    fields the spec allows it -- a forbidden one the file states is
    ignored -- as follows:

    - ``REAL_TIME``: up to the window's end; no earliest time.
    - ``SAME_DAY``: up to ``prior_notice_duration_min`` minutes before the
      window's end; from ``prior_notice_duration_max`` minutes before its
      start, else from ``prior_notice_start_time`` on the
      ``prior_notice_start_day``-th day before, else no earliest time.
    - ``PRIOR_DAYS``: up to ``prior_notice_last_time`` on the
      ``prior_notice_last_day``-th day before; from
      ``prior_notice_start_time`` on the ``prior_notice_start_day``-th day
      before, else no earliest time.

    ``earliest`` is None only where the rule sets no earliest time. A rule
    whose window cannot be placed gives no BookingWindow at all, never a
    guessed one: a field it needs missing; a field it reads that the file
    states but that can't be read (``BookingRule.unreadable_fields``); a
    duration max under the min, which no ride's notice can meet; booking
    that, for this window, opens only after it closes, or closes after the
    window ends though the spec says "before travel"; a count of service
    days that does not end within a year; a date out of range. Instants are
    UTC.
    """

    rule: BookingRule
    earliest: datetime | None
    latest: datetime

    def is_open(self, at: datetime) -> bool:
        """Whether a booking made at ``at`` (timezone-aware) is in this window.

        Both ends count: a booking exactly at ``earliest`` or ``latest`` is
        on time.
        """
        return (self.earliest is None or at >= self.earliest) and at <= self.latest


@dataclass(frozen=True)
class OnDemandWindow:
    """One dated window of a GTFS-Flex call: ``service`` on ``service_date``.

    ``window_start``/``window_end`` are the call's
    ``start_pickup_drop_off_window``/``end_pickup_drop_off_window`` placed
    on the GTFS service date (UTC instants), approximate where
    ``service.exact_times`` is False and of unknown exactness where it is
    None. A frequency-based trip's window is one repetition's, and
    ``service`` is that repetition (see :class:`OnDemandService`).
    ``pickup_booking``/``drop_off_booking`` place the call's booking rules
    on this window (see :class:`BookingWindow`); None where the call names
    no rule, names one the dataset lacks (``service`` keeps the id), or
    names one whose window cannot be placed.
    """

    service: OnDemandService
    service_date: date
    window_start: datetime
    window_end: datetime
    pickup_booking: BookingWindow | None
    drop_off_booking: BookingWindow | None


@dataclass(frozen=True)
class GbfsVehicleType:
    """One vehicle type a GBFS system rents.

    Resolves the ``vehicle_type_id`` that stations and vehicles reference.
    ``form_factor``/``propulsion_type`` are the spec's enumerations; as
    with every enumeration here, a value this library doesn't know (GBFS
    adds some across minor versions) is None. ``unreadable_fields`` names
    the ones the document states but with such a value: None there means
    a value this library can't read, not one the document left out.
    """

    id: str
    form_factor: GbfsFormFactor | None
    propulsion_type: GbfsPropulsionType | None
    name: str | None
    max_range_m: float | None
    rider_capacity: int | None
    unreadable_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class GbfsPricingPlan:
    """One pricing plan, resolving a vehicle's ``pricing_plan_id``.

    ``price`` is the base price in ``currency``; GBFS also allows per-km
    and per-minute segment tables, which are not modeled -- the plan's
    ``description`` is the human-readable fallback for those.
    """

    id: str
    name: str | None
    currency: str | None
    price: float | None
    is_taxable: bool | None
    description: str | None


@dataclass(frozen=True)
class GbfsSystemRegion:
    """A named service region, resolving a station's ``region_id``."""

    id: str
    name: str | None


@dataclass(frozen=True)
class GbfsAlert:
    """A GBFS system alert.

    Distinct from :class:`ServiceAlert`, which is GTFS-RT: this one scopes
    to GBFS stations and regions rather than routes and trips
    (:meth:`applies_to`). ``type`` is None for a value this library doesn't
    know, as :attr:`GbfsVehicleType.form_factor` is, and is then listed in
    ``unreadable_fields``. Each active period has the start GBFS requires;
    its end is None when it is open-ended.
    """

    id: str
    type: GbfsAlertType | None
    summary: str | None
    description: str | None
    url: str | None
    station_ids: tuple[str, ...]
    region_ids: tuple[str, ...]
    last_updated: datetime | None
    active_periods: tuple[tuple[datetime, datetime | None], ...]
    unreadable_fields: tuple[str, ...] = ()

    def applies_to(
        self, *, station_id: str | None = None, region_id: str | None = None
    ) -> bool:
        """Return True if the alert applies to the place these values describe.

        "If both ``station_ids`` and ``region_ids`` are omitted, this alert
        affects the entire system": it applies everywhere. Otherwise it
        applies to a station it lists, and to a region it lists -- so
        describe a station in full, ``station_id=S, region_id=R``, for an
        alert on its region to apply to it.
        """
        if not self.station_ids and not self.region_ids:
            return True
        return (station_id is not None and station_id in self.station_ids) or (
            region_id is not None and region_id in self.region_ids
        )

    def is_active(self, at: datetime) -> bool:
        """Return True if the alert is in effect at the given instant.

        An alert with no times is in effect while it is in the feed (GBFS's
        times are optional). A period is in effect from its start, up to
        but not including its end -- as :meth:`ServiceAlert.is_active`
        reads GTFS-RT's -- and with no end, from its start on. A naive
        ``at`` raises ``ValueError``.
        """
        _require_aware(at)
        if not self.active_periods:
            return True
        return any(
            start <= at and (end is None or at < end)
            for start, end in self.active_periods
        )


@dataclass(frozen=True)
class GbfsSystemInfo:
    """GBFS system information."""

    system_id: str
    name: str | None
    short_name: str | None
    operator: str | None
    timezone: str | None
    languages: tuple[str, ...]
    url: str | None
    purchase_url: str | None
    start_date: date | None
    phone_number: str | None
    email: str | None
    feed_contact_email: str | None
    license_url: str | None
    terms_url: str | None
    privacy_url: str | None
    opening_hours: str | None


@dataclass(frozen=True)
class StaticBuildProgress:
    """Progress of a static dataset acquisition (download, then index)."""

    phase: StaticBuildPhase
    done_bytes: int
    total_bytes: int | None

    @property
    def fraction(self) -> float | None:
        """Completed fraction in [0, 1], or None when total is unknown."""
        if self.total_bytes:
            return min(1.0, self.done_bytes / self.total_bytes)
        return None


@dataclass(frozen=True)
class PublicGtfsFeed:
    """A GTFS feed as the catalog's public export (``feeds_v2.csv``) has it.

    Only the export's columns that mean exactly what the same-named fields
    of the catalog API's :class:`~aiomobilitydatabase.models.GtfsFeed` mean,
    under those names and types; nothing else (no ``seasonal``, no
    ``locations``). A field the export leaves empty is None, and
    ``source_info``'s fields the export lacks (the license's id, SPDX flag,
    notes and tags, ``is_producer_url_unstable``) are None.

    One exception: ``latest_url`` (the export's ``urls.latest``) is the
    catalog's hosted copy of the feed's latest dataset, at a URL that stays
    the same across datasets. The API has no field that means this (its
    ``hosted_url`` names one dataset), so it is the export's own column,
    kept because it tells whether the feed has a hosted schedule at all.
    None when the export gives none.
    """

    id: str
    provider: str | None
    feed_name: str | None
    note: str | None
    feed_contact_email: str | None
    status: FeedStatus | None
    official: bool | None
    source_info: SourceInfo
    redirects: tuple[Redirect, ...]
    bounding_box: BoundingBox | None
    latest_url: str | None = None


@dataclass(frozen=True)
class PublicGtfsRtFeed:
    """A GTFS Realtime feed as the catalog's public export has it.

    Only the export's columns that mean exactly what the same-named fields
    of the catalog API's :class:`~aiomobilitydatabase.models.GtfsRtFeed`
    mean, under those names and types; nothing else (no ``seasonal``, no
    ``locations``). Empty and missing values as :class:`PublicGtfsFeed`.
    The order differs: the export sorts ``entity_types`` and puts active
    ``feed_references`` first (keeping their order otherwise), where the
    API returns both in its database's order.
    """

    id: str
    provider: str | None
    feed_name: str | None
    note: str | None
    feed_contact_email: str | None
    status: FeedStatus | None
    official: bool | None
    source_info: SourceInfo
    redirects: tuple[Redirect, ...]
    entity_types: tuple[EntityType, ...]
    feed_references: tuple[str, ...]


@dataclass(frozen=True)
class PublicGbfsFeed:
    """A GBFS feed (a bike, scooter or car sharing system) in the public export.

    Only the export's columns that mean exactly what the same-named fields
    of the catalog API's :class:`~aiomobilitydatabase.models.GbfsFeed` mean,
    under those names and types; nothing else (no ``locations``).
    ``bounding_box_generated_at`` is naive UTC, as the API returns it.
    Empty and missing values as :class:`PublicGtfsFeed`.
    """

    id: str
    provider: str | None
    feed_contact_email: str | None
    source_info: SourceInfo
    redirects: tuple[Redirect, ...]
    bounding_box: BoundingBox | None
    bounding_box_generated_at: datetime | None
