# How it works

How the feeds layer behaves: caching, freshness, time windows, realtime matching, and what it leaves out.

- **Scheduled arrivals for every feed**: the hosted GTFS zip is indexed into
  SQLite (agencies, stops, routes, trips, stop_times, calendars, frequencies,
  feed_info) in a worker thread — the event loop is never blocked. Arrivals
  work with or without realtime coverage; GTFS-RT TripUpdates overlay delays,
  cancellations, deletions and realtime-only trips when present.
  NEW (or ADDED) trips and REPLACEMENT runs show at their stops and as
  origin→destination journeys, at the times their updates give; a
  replacement hides the scheduled run it replaces. One extra trip per
  trip_id is shown, the last sent -- but an ADDED sharing its id with a NEW
  trip or a DUPLICATED's original or copy is ignored, as the
  ADDED-to-DUPLICATED migration guide says. A DUPLICATED trip shows
  as a copy of its original, under the copy's own trip id, moved to the
  copy's start date and time, with its updates predicting against that
  schedule (one whose updates state `scheduled_time` is shown by those
  updates alone, as a NEW trip is); the original is untouched. A trip whose
  frequencies.txt service is headway-based (`exact_times` 0 or empty)
  "cannot be duplicated", and such a copy is ignored. A cancelled run
  stays listed at its scheduled time with `canceled=True` and no prediction
  (boards and journeys alike, counting toward `limit`), so riders see the
  cancellation; a deleted one "must not be shown to users" and is gone.
  Either always wins over stale predictions, and a deletion over a
  cancellation.
- **Arrivals are batched and delay-aware**: `get_arrivals()` takes a sequence
  of `ArrivalsQuery` and returns one board per query from a single schedule
  read and a single realtime fetch, so several stops with different
  route/headsign filters cost one round trip instead of one each. Each query's
  filters apply *before* its `limit`, and `limit` caps that board as a whole
  rather than per GTFS stop — so a narrow filter can never come back empty
  because busier routes used up the limit. A board that matches nothing
  (see the filter rule below), or asks for no row (`limit=0`), is `[]`,
  adding no read and no request of its own, and it neither widens nor
  narrows the other boards in its batch. A `grace` window (default one hour)
  keeps a delayed trip listed past its scheduled time until its prediction
  passes, while a schedule-only departure still drops at its scheduled time.
- **One rule for every id/name filter, library-wide**: `None` is no filter,
  and an empty sequence matches nothing -- answered empty with no read and
  no request, never widened to "everything". It holds on the transit
  handle and on both catalog clients alike. On the handle, a board's
  `stop_ids` and the `stop_ids` of `get_routes_serving_stops()` and
  `get_headsigns_serving_stops()` are required (`None` is a `TypeError`)
  and follow it, as a `TripQuery`'s stop sets do; the optional filters are
  `route_ids` and `headsigns`, `get_alerts()`' and an `AlertsQuery`'s
  `stop_ids` and `route_ids`,
  `get_headsigns_serving_stops()`' `route_ids`, and the GTFS-Flex methods'
  `route_ids`. On
  `MobilityDatabaseClient`, `get_gtfs_rt_feeds()`' `entity_types` and
  `search_feeds()`' `statuses`, `data_types`, `features`, `license_ids`
  and `license_tags` follow it, though the API reads an empty list as no
  filter: an empty one is `[]` or an empty `SearchResults` (total 0) with
  no request. The other arguments are still checked first: beside an empty
  filter, a `limit` or `offset` out of the API's bounds raises
  `ValueError` (sent with no empty filter, the API answers it 422).
  `public_catalog.get_gtfs_rt_feeds()` gives the same answer for the same
  arguments with an empty `entity_types` -- `[]`, or the same
  `ValueError` -- without reading the export.
  `get_gtfs_feed_validation_reports()`' `severities` narrows each report's
  notices, not the reports, so an empty one still asks for the reports and
  keeps no notice of any (see [Catalog client](catalog.md)).
- **One time window everywhere, open-ended by default**: every dated query
  takes `start` (default now), `end` and a limit. With `end=None` a board
  fills to its limit however far ahead the departures are — overnight,
  over a weekend, past a holiday — instead of going empty after the last
  bus. Every dated query reads the schedule in doubling slices (2h, 4h,
  8h, ...), each pass reading only the new slice for boards still filling,
  with route and headsign filters applied in SQL; a limited board stops
  as soon as it is settled, bounded or not. A board stops scanning once
  nothing more can match: past the last day any service that serves its stops,
  routes and headsigns runs — so a filter matching nothing, a seasonal
  route, or a calendar running "forever" all end promptly. Realtime is
  fetched once, and the runs it can move are read whole before they can
  show: the ones a TripUpdate addresses before the scan begins, the ones
  a detour rebuilds (on the `service_dates` it must name) in the first
  slice where one of their calls, as rebuilt or as scheduled, could fall;
  every other row sorts at its scheduled time, so a board is final as
  soon as it is full inside the slice read so far, and the answer is
  exactly that of reading the whole window. Each slice looks back exactly as far as the feed's departures
  reach past their service day (a night service at 47:30, a multi-day trip
  at 60:00), whatever the zone's clocks do, and never before its first
  service day; a departure four or more days past its day is placed on its
  own instead of dragging every scan back. Times count from "noon minus
  12h" of the service day, in elapsed time as GTFS specifies, so on a
  DST-change day they are off local midnight by the size of the jump. An
  open-ended query with no limit raises `ValueError`, as do a naive
  (timezone-less) or unrepresentable `start`/`end`, a window opening where
  service days can't be dated (`start - grace` before 0001-01-03 00:00
  UTC, or `start` at or after 9999-12-01 00:00 UTC), and a negative
  `grace`. No row of any kind -- scheduled, detoured or realtime-only --
  is shown after 9999-12-01 00:00 UTC (one at that instant is): an `end`
  past it reads up to it, as an open-ended query does.
  `end` bounds scheduled times (a realtime-only trip's `scheduled_time`,
  or its predicted time where it gives none); a delayed trip predicted
  past it still shows.
- **Producers decide how fresh is fresh**: realtime and GBFS fetches
  follow HTTP caching strictly (RFC 9111, as a private cache). Inside a
  response's declared lifetime (`Cache-Control: max-age`, or
  `Expires`/`Date`, less its `Age`) the stored parse is reused with no
  request; afterwards the request is conditional (`ETag`/`Last-Modified`),
  so an unchanged feed costs a `304`. A `304` counts only if its validator
  identifies the stored copy; one naming another `ETag`, or none at all,
  changes nothing and is asked again unconditionally. Validators must be
  well-formed: an unquoted `ETag` (`abc123`, a common misconfiguration),
  `*` or a list, and a `Last-Modified` that isn't an HTTP-date, validate
  nothing — such a producer gets unconditional requests. A counting `304`
  updates only the headers it carries — one with just its `ETag` after
  `no-cache` is still `no-cache`; one without `Date` is dated on arrival;
  one without `Age` keeps the stored `Age` — and freshness is recomputed
  from the merged headers. A stored copy answers only requests matching
  the request headers its `Vary` names (as the request carries them when
  it goes out, after any fetch of the same URL it waited for): a cookie the
  producer set since, or a changed session default header, means asking
  again, without the
  stored copy's validators (they identify another variant, so the new
  request is unconditional, as a static download's is); `Vary: *` is never
  stored, and a session with client middlewares can add headers no
  prediction sees, so for such a session every response with a `Vary` is
  asked for unconditionally. So is a copy of the public catalog export
  read back from `cache_dir` whose response named a `Vary`: the request
  that drew it is unknown. A redirected
  response answers its original URL only while every redirect may be
  reused too: the shortest lifetime of the chain, none when a redirect
  declares none. A 302, 303 or 307 without freshness of its own is asked
  every time, even under `rt_min_interval`. A redirect's own `Vary` counts: the first redirect's
  is matched against the original request, while later hops and the
  target can only be shown to match on aiohttp's automatic headers — so a
  `Vary: Accept-Encoding` still lets a redirected feed be reused.
  Validators go only to the resource they came from: a redirected feed's
  original URL is asked plainly and its target conditionally, and a `304`
  from any other resource is asked again unconditionally. Only a `200` (or `203`)
  carries a feed: any other status below 400 is a `SourceConnectionError`,
  never an empty feed stored in its place. A handle's own `Cache-Control:
  no-store` request header keeps responses out of the cache; the other
  request directives are advisory (RFC 9111 section 5.2.1) and ignored.
  A bare `no-cache` revalidates every time (one naming fields only bars
  passing those fields on, which this cache never does), `no-store` is
  never stored, invalid freshness (including a
  malformed `Cache-Control`) counts as stale, and a response declaring
  nothing is revalidated on every call — no heuristic lifetimes. A GBFS
  document's `ttl` counts from its own `last_updated`, and the shorter of
  `ttl` and the HTTP lifetime wins — on a `304` too, so a renewal never
  outlives the document; an unusable `ttl`, or one without a usable
  `last_updated` to count from, means the document isn't reused. A
  direct-URL handle's `gbfs.json` is no exception: once its `ttl` lapses it
  is read again, so endpoints the system moves are followed; a re-read
  that fails (a 401/403 included) keeps the last endpoint table. Concurrent calls share one in-flight request per URL and
  request headers until it is sent (a cancelled caller cancels neither it
  nor the other waiters); a call arriving later waits for it and checks
  the store, so it never gets a response it may not reuse. Requests for
  one URL run one at a time, each checking the store first. A full response always replaces
  the stored one, as RFC 9111 requires — even an edge's older snapshot (by
  GTFS-RT header timestamp or GBFS `last_updated`). `rt_min_interval=` on
  `get_transit_feed*` (and `public_catalog.get_transit_feed`) is an opt-in
  request budget for producers that declare no freshness at all: it reuses
  a realtime parse younger than the interval, and never extends
  `no-cache`, `max-age=0`, an expired lifetime, `no-store` or a `Vary`
  mismatch.
- **Date-less realtime means the current run**: a TripUpdate, cancellation
  or vehicle with no `start_date` applies to one run, judged at its own
  feed's header timestamp alone (never a query setting, nor another feed's
  timestamp): the run scheduled to be
  under way (including last night's past-midnight run, and one already
  under way when a spring-forward day starts the evening before its date);
  else the run nearest in time, up to today — a morning update reaches
  the afternoon's run, and a late-running run keeps its updates past
  midnight — never tomorrow's, however wide the window or late the board's
  `start`. Two runs equally near (two under way at once) take neither.
  GTFS-RT requires `start_date` for a trip lasting more than a day (first
  departure to last arrival) and both `start_date` and `start_time` for a
  frequencies.txt trip, so a date-less update or vehicle for either applies
  to no run — nor does a frequency vehicle missing its `start_time`, nor
  an update for a trip whose times decrease (arriving before it departs). A dated
  one applies to exactly its day. A NEW (or ADDED) trip's vehicle -- and a
  DUPLICATED copy's, by its own trip id -- is the one its update names by
  vehicle id, else the single position naming its trip_id -- an id the
  schedule does not use -- whatever day it names (two such positions:
  none).
- **frequencies.txt repeats a trip at query time**: headway-based trips
  (common for metro/BRT) are stored as their rows, and each query makes
  the repetitions its window reaches, under synthetic
  `{trip_id}#{start_secs}` ids, so every schedule query — arrivals,
  origin→destination, routes-serving — sees them as ordinary trips. A row
  of any length builds at once (a cache grows with the feed's rows, not
  its repetitions), and a query reads the rows reaching its window, never
  one a repetition (see *A board reads its window*). Each repetition
  departs its first stop at its start, as `start_time` defines it; where
  two of a trip's rows share a start, the first listed row holds it. A GTFS-Flex call of such a trip is listed
  once, carrying its rows (see *On-demand service in a zone*), and dated
  per repetition. Service with `exact_times` 0 (or empty) "does not follow a fixed
  schedule", so its repetitions report `timepoint_exact=False`, and
  realtime names its runs by a `start_time` that "may be arbitrary": a run
  is the trip moved to that start (and detoured as any run of the trip
  is), shown under its own `{trip_id}#{start_secs}` id in place of the
  repetition whose headway slot holds it -- one headway from that
  repetition's start, never past the trip's next repetition. Two runs in
  one slot both show. Only its updates' times predict it ("Delay can only
  be used in case the trip update refers to a scheduled GTFS trip, as
  opposed to a frequency-based trip"), and no `delay_seconds` is reported
  against a schedule such service does not keep. A cancellation, deletion
  or replacement of such a run is one of its slot's repetition: the
  slot's running and replacing runs are shown in its place, and only with
  none is the repetition itself shown cancelled (or, if any run in the
  slot is deleted, not at all). Every descriptor names such a run the
  same way -- a TripUpdate's, a detour's `start_times`, a vehicle's, an
  alert's trip: by the repetition whose headway slot holds its start, so
  a trip alert naming any start in the slot is that repetition's, and
  goes with every run shown in its place. A vehicle is on one run at
  most: one naming a run's own start rides that run, and one naming
  another start in its slot rides the run shown there only where it is
  the only one (of two bunched runs it could be on either, and rides
  neither); two vehicles naming one run ride none of it, and a run whose
  update names its vehicle keeps that one. A vehicle alone, with no
  update for its run, adds no run. A start in no slot, or on a day the
  trip does not run, names no run.
- **A board reads its window**: at each stop a board (and a journey list,
  at its origin) reads the calls in its window of the services running
  on its days, by whichever costs less: seeking each service's, or
  passing over the stop's other calls in the window. So its rows' work
  grows with the window and the calls in it, never with the services
  running times its stops. A journey's `is_first`/`is_last` are the
  exception, as they look past the window to the whole service day. On a
  day running a few services (up to 64), each service calling at both
  stops is sought once for its first and last journey there (or found to
  have none), and remembered for the pair (up to 8192 services over all
  pairs, the pair least recently asked about let go first). A service
  calling at one of the stops at most is looked for again on each board,
  at a seek or two a stop.
  On a day running more, the day's first and last are read in time order
  among the origin's calls of its services, from each end up to the first
  journey found.
- **Schedule data means what GTFS says it means**: stop times are in
  agency.txt's `agency_timezone` (a catalog's zone is only a fallback for
  a dataset naming no usable one). A call timed by only its arrival or only
  its departure arrives and departs at that time. An origin→destination
  trip is offered only where the rider can board and alight, never from a
  call with no pickup or to one with no drop-off. Headsign filters and
  `get_headsigns_serving()`/`get_headsigns_serving_stops()` use the
  headsign shown at the stop: its
  `stop_headsign` where set, else the trip's. A stop under a parent station
  takes the station's `stop_timezone`, and its `wheelchair_boarding` when
  its own is 0 or empty. `stations_in()` groups stops by `parent_station`
  alone: two stops that only share a name stay apart. A blank
  `parent_station` (spaces only) is an empty one: `Stop.parent_station`
  is None and the stop is a station of its own. A station is named
  after its parent station, looked up in the whole dataset, wherever that
  station's own coordinates are (inside the zone, outside it, or missing),
  so its name doesn't change as the zone moves; a `parent_station` naming
  no stop, or a stop that isn't a station, leaves the name of the
  station's first platform with a name in the dataset (by name, then
  id), inside the zone or not, else the parent id, as does a parent
  station with a blank `stop_name` (empty or spaces only: a blank
  name is no name, for a platform too).
- **Spec-correct realtime matching**: GTFS-RT updates are matched by
  `(trip_id, start_date, start_time)`, so an update addresses exactly one
  run of a frequency trip (an `exact_times` 1 repetition by its own start;
  see above for headway-based service) and exactly one service-day instance (a
  plain trip's `start_time`, when given, is its first departure, as GTFS-RT
  requires; any other value names no run) — a
  "trip X is canceled tomorrow" posting never cancels today's run. An update
  without a `trip_id` names the one trip its `route_id`, `direction_id`,
  `start_time` (the first departure) and `start_date` resolve to, if
  exactly one non-frequency trip matches. A cancellation or deletion of a
  run wins over any prediction for it; of several predictions for one run,
  the one naming its date wins over one leaving it to the feed's time, and
  one omitting a plain trip's own start time over one spelling it out;
  then the later feed. A
  StopTimeUpdate predicts the events (arrival, departure) it gives by their
  own time, else their own delay — an event it does not give is not
  predicted — and its delay (a time, when given, against the schedule:
  "time will take precedence") propagates to subsequent stops until newer
  information. The trip-level delay covers stops until the first update
  that states a delay or is `NO_DATA`; after that, every update except a
  `SKIPPED` one replaces the delay carried from earlier stops, so one
  stating none leaves later stops without one. `NO_DATA` cuts
  propagation: that stop and every later one are schedule-only until an
  update states a delay. `SKIPPED` suppresses its stop (and any
  origin→destination row boarding or alighting there) and leaves
  propagation alone. A stop whose departure realtime does not predict
  stays listed until its predicted arrival, if that is later. An update
  naming a stop by `stop_id` alone on a trip that visits it twice names no
  stop (the spec requires `stop_sequence` there), and one whose
  `stop_sequence` and `stop_id` disagree names none either, unless the
  `stop_id` is the update's own `assigned_stop_id`.
- **Rows carry whole records, not copied columns**: `StopArrival`,
  `UpcomingTrip`, and `VehiclePosition` each expose the full `Stop` and
  `Route` they refer to, so platform codes, coordinates, route colours and
  `route_type` are reachable without a second lookup — use
  `route.display_name` / `stop.name` for the human-readable strings. The raw
  `stop_id`/`route_id` stay alongside, since those are what feeds reference
  and what filters key on; a `route_id` naming a route absent from
  `routes.txt` leaves `route` as `None` rather than inventing one.
- **Vehicle positions name their trip instance**: `VehiclePosition` carries
  the parsed `trip_start_date`/`trip_start_time`, the pair a GTFS-RT
  `TripDescriptor` uses to address one run (the start time a `timedelta`
  since the start of the service day, as every GTFS time is here). That is what lets two buses out
  on the same headway-based trip be told apart — without it, concurrent
  repetitions of one template trip are indistinguishable. A vehicle that
  reports no position is still returned, with `latitude`/`longitude` of
  `None` (as a docked GBFS vehicle's are), and no zone includes it. Any
  vehicle's `current_status` is `None` without a `current_stop_sequence`
  (the spec ignores it then), and its `timestamp` falls back to the
  message's when it sends none (or 0, its unset value) -- never when it
  sends one no datetime holds: that one is the vehicle's own, unreadable,
  so `timestamp` is `None`, not the feed's time credited to the vehicle. A start stated but unreadable reads as
  `None`, as an absent one does, but the vehicle rides no run (see
  "An unreadable start names no run"). As on GBFS records and
  `BookingRule`, `unreadable_fields` names what the vehicle states but
  can't be read, so `None` alone means it wasn't stated. Names are the
  spec's fields of the VehiclePosition message, in the record's order:
  `position.latitude` and `position.longitude` (a position that is no
  place; both are listed), `position.bearing`, `position.speed`,
  `trip.start_date`, `trip.start_time`, `position.odometer` and
  `timestamp`. A blank start, or a `timestamp` of 0, is absent and not
  listed.
- **Rows name their service day**: `StopArrival.service_date` and
  `UpcomingTrip.service_date` are the GTFS service day of the run a row
  belongs to (an after-midnight departure of Thursday's service, shown
  Friday at 01:31, says Thursday), so a run is `(trip_id, service_date)`
  without re-deriving it from times. A realtime-only trip carries the day
  of the run it is: a replacement's, the replaced run's; a DUPLICATED
  copy's, its `start_date`; a NEW (or ADDED) trip's, its `start_date`, and
  None when realtime names no day.
- **Trips between stations**: `TripQuery(origin_stop_ids=...,
  destination_stop_ids=...)` takes a set of stops at either end (a
  station's platforms) instead of `origin_stop_id`/`destination_stop_id`:
  exactly one form per end (`ValueError` otherwise; a plain `str` as a set
  is a `TypeError`). Every origin-destination pair is asked (a stop listed
  twice counts once), each cut to `limit` (keeping any rows tied with the
  last one's effective departure, which the merge may order first), and
  the rows are merged:
  nearest effective departure first, then earliest arrival (unknown
  last), then the stops' ids, cut to `limit`. The merge keeps each
  *boarding*, not each run: a run (`trip_id`, `service_date`) boarding at
  one origin call and reaching several destination stops is one row, its
  earliest arrival; two boardings of one run (a loop trip calling at the
  origins twice, or a run calling at two of the origin stops) are two
  rows, as single-id queries show them. So the result holds `limit` rows
  whenever that many boardings exist. A row without a `trip_id` (an
  anonymous NEW trip) is never merged, and an undated one
  (`service_date=None`) merges only with its trip's other undated rows,
  never with a dated one. An empty set asks for nothing; a query whose
  sets give one pair answers exactly as the single-id query does. As a
  board that matches nothing, a query with an empty set or `limit=0` is
  `[]`, adding no read and no request of its own, and none of its stops
  to the batch's realtime matching; a batch of only such queries fetches
  no realtime at all.
- **Realtime accessibility wins**: a row's `wheelchair_accessible` is what
  its `TripUpdate`'s `VehicleDescriptor` states, and the static value where
  it states none. It reads the same with or without `with_vehicles`; an
  attached `VehiclePosition` carries its own descriptor's value.
- **Everything the library hands out is immutable**: every model (catalog
  and feeds) is a frozen dataclass whose collections are tuples or
  read-only dicts, and a handle's `stops`/`routes`/`agencies`/`rt_feeds`
  are tuples. Shared state can't be changed from outside, and every model
  is hashable. The read-only dicts are real `dict` subclasses, so models
  still work with `dataclasses.asdict`, `copy.deepcopy`, `pickle` and JSON
  encoders. Query results (`get_arrivals()` and friends) are fresh lists
  the caller owns.
- **The full descriptive surface is exposed, typed by shape**: closed GTFS
  vocabularies are enums (`WheelchairAccess`, `BikesAllowed`,
  `PickupDropOffType`, `StopLocationType`, alert cause/effect/severity,
  vehicle status/congestion/occupancy), `timepoint` is a bool with the spec's
  absent-means-exact default, and open vocabularies (`route_type`,
  `direction_id`) stay raw ints. A blank or absent cell takes the value GTFS
  gives "empty" where it defines one (a regular pickup, a stop or platform,
  no accessibility information, black-on-white route colours).
  Out-of-vocabulary values degrade to `None`, so descriptive metadata never
  fails a build. Consumers decide what to keep.
- **Every dataset file is read as RFC 4180 CSV, one rule for all**: a
  quoted field keeps the line breaks it holds, CR and CRLF included, as
  written. Spaces around a field name or value are not part of it (GTFS:
  extra spaces "should be removed. Many parsers consider the spaces to be
  part of the value, which may cause errors"), so ` stop_id ` names the
  `stop_id` column, a padded value is read without its padding, and a cell
  of spaces alone is an empty one wherever it appears. Spaces are every
  character at or below U+0020, control characters included, as
  MobilityData's validator trims; other Unicode whitespace (U+00A0,
  U+3000, ...) is the value's own, so a name of U+3000 alone is that name
  and U+00A0 before a coordinate is no number. A header naming a column
  the library reads more than once, once trimmed (`stop_name` and
  ` stop_name`), fails the build naming the file and column: neither cell
  is the column's; a column the library never reads may repeat. Field
  names are otherwise case-sensitive: a `stop_times.txt` with no `stop_id`,
  `location_id` or `location_group_id` column names no call's place and
  fails the build. The feed's zone is the first valid `agency_timezone` in
  `agency.txt`, whichever row states it.
- **Numbers are ASCII-strict, and strictness follows the field's role**: a
  GTFS number must be plain ASCII digits, so a Unicode decimal (`٨`), a sign
  prefix, or Python's `1_0` underscore grouping is never quietly reinterpreted
  as a plausible value. A malformed **structural** cell — `stop_times` times,
  `stop_sequence`, `headway_secs`, `exception_type`, calendar weekday flags —
  fails the build, because a wrong departure time or a wrong call order is
  worse than no feed at all. So does a trip repeating a `stop_sequence`
  (fixed or GTFS-Flex calls alike), which GTFS requires to increase along
  the trip, a trip id the feed uses (in `trips.txt`, or on calls in
  `stop_times.txt` alone) named like one of a frequency trip's
  `{trip_id}#{start_secs}` repetitions, and a `calendar.txt` missing any
  of its seven weekday columns, all of which GTFS requires (an empty
  weekday cell still means no service that day). A malformed
  **descriptive** cell still degrades to `None`.
- **Detours are applied, not annotated**: a GTFS-RT `TripModifications`
  entity REPLACES a span of a trip's calls, so a board that ignored it
  would keep showing departures at stops the vehicle no longer serves, and
  would miss `propagated_modification_delay` on every stop after the
  detour. Boards and journeys alike show the run as rebuilt ("as if the
  static GTFS would have been modified"): the same trip, service and
  block, its rows realtime. Replacement times are measured from the
  reference stop the spec names, a replacement stop may be defined only by
  an RT `Stop` entity and takes stop_times' defaults (regular pickup and
  drop-off, exact times), and a detour that routes a trip through a stop
  its static schedule never served shows up there. A modification
  replacing no stop (no end selector) inserts its stops before its start
  stop; one changing only the shape delays the stops after it. Delays of
  several modifications accumulate. The trip's own TripUpdates still
  apply, resolved against its schedule before the detour: they predict
  the stops it keeps (a skipped one is not served, a cancelled run is not
  rebuilt), with `delay_seconds` only where the detour left the schedule
  alone, and "no ETA would be available at the replacement stops". An
  entity listing `start_times` detours only the runs they name -- a plain
  trip's start is its first departure, an `exact_times` 0 repetition's
  any start in its headway slot, as every descriptor names it (see
  above) -- and none if none can be read
  (a blank entry is no entry). A trip "MUST NOT" be assigned to more than
  one entity on a service date; where a feed assigns one anyway, each run
  takes the detour of the last entity selecting it, in feed order, as the
  later of two TripUpdates for a run wins: several entities' modifications
  are never combined. Board alerts are the exception: their scope counts
  every entity naming a run (see below). A feed breaking that rule costs
  about its size where later entities repeat, replace or override whole
  sets of an earlier one's trips and days, but can, in adversarial
  shapes, cost more than its size. Likewise, many entities each naming
  a different subset of the same trips' start times -- on days those
  trips run or not -- can cost more than its size: what each such set of
  entities takes from an earlier one is read once per set, not shared
  between sets. An entity's trips and dates select its runs whatever
  its modifications, so one none of whose modifications applies (each
  naming no call of the trip, or dropped as read) still takes them, and
  leaves them on their schedule. A
  replacement stop without `travel_time_to_stop` is left out rather than
  given an interpolated time. A modification's selectors name calls of
  the trip's schedule before any detour: a `stop_sequence` names its call
  (a `stop_id` sent with it must agree), and a bare `stop_id` names one
  only where the trip calls there once, so on a loop it names none and
  the modification is not applied. A call with no scheduled time (an
  untimed stop between timepoints) is never a row, predicted or not, on
  a rebuilt run as on any other -- nor is one whose departure the detour
  moves past an end of datetime. Only a time's final value counts there:
  every modification moves it first, so one passing an end on the way
  and coming back is kept, and a replacement stop whose own time has no
  instant is not shown but still times one inserted after it. A rebuilt
  run outside a query's window
  still replaces its schedule there: the calls its detour removed don't
  come back. However many trips an entity names, on however many
  `service_dates`, and however often they repeat (one naming a frequency
  trip without `start_times` detours every repetition on its days), a
  query rebuilds only the runs that can show a call in the slices of its
  window it reads -- found from each trip's schedule and how far the
  entity's modifications can move it, read once, and the entity's dates
  searched by bisection: of a trip's dates a slice reaches, past a few
  only those its service runs on are read where they start, found from
  its calendar by arithmetic and by seeking its exceptions -- or, once a
  few seeks have passed over dates, by reading its exceptions on the
  dates searched, each once: those between them while no more than the
  dates, else each date looked up; each run is then rebuilt on its own
  day, so a
  repetition starting before its first stop's dwell ends, whose
  departure stands in for its arrival, is timed as itself -- and never
  reads the schedule a repeating trip's detour hides, so its work grows
  with its window and the rows it shows, as without the detour: an
  open-ended board at a stop the detour takes out of every run comes back
  empty at once. Rebuilt journeys, like
  every realtime-only trip's, are neither `is_first` nor `is_last`.
- **Schedule only, never the network**: `get_scheduled_departures()` is the
  schedule-only twin of `get_arrivals()` — same `ArrivalsQuery` batch, same
  window rules, no realtime and no grace. Every board orders its rows by
  effective departure, then trip id, stop id and scheduled times, so with
  no realtime the two return the same rows in the same order, and cut a
  `limit` alike. It makes no network request, so a
  calendar view or config flow keeps working when a producer's realtime
  endpoint is down. For every departure in a range, pass `end` and
  `limit=None`.
- **Service calendars are answerable**: `get_services_on(date)` returns the
  service ids running on a GTFS service date — `calendar.txt` resolved
  against `calendar_dates` exceptions, removals winning when a producer
  lists both types for one date — and every row carries its `service_id`,
  so "does this trip run next Tuesday" needs no second arrivals query.
- **Published files are listed**: `get_file_names()` returns the names of the
  files a GBFS system publishes (`vehicle_status`, `station_information`,
  ...), so "does it publish vehicles" doesn't depend on whether any are
  available right now.
- **GBFS ids resolve**: `get_vehicle_types()`, `get_pricing_plans()`,
  `get_regions()`, and `get_alerts()` turn the `vehicle_type_id`,
  `pricing_plan_id`, and `region_id` on stations and vehicles into records.
  These documents are optional in GBFS (`vehicle_types` only conditionally
  required), so an unpublished one — or a listed one answering `404`,
  which GBFS says is not an error — is `[]`. A vehicle type's
  `form_factor`/`propulsion_type` and an alert's `type` are enums, as the
  GTFS-RT vocabularies are: a value newer than this library is `None`, and
  its field is named in the record's `unreadable_fields`, so `None` alone
  means the document left the field out (or gave it as null or blank
  text, which GBFS reads the same way). So is a vehicle's
  `available_until` when it is stated but names no instant, and a
  station's or vehicle's `lat`/`lon` when stated but making no usable
  position -- not a finite number, no place, or half a
  position -- in the record's order (`lat`, `lon`, then
  `available_until`). An
  alert has `applies_to(station_id=..., region_id=...)` (no stations or
  regions listed: the whole system) and `is_active(at)`, shaped like a
  GTFS-RT alert's (a naive `at` raises `ValueError`).
- **Static metadata accessors**: `transit.agencies`, `transit.feed_info`
  (publisher, version, validity dates — useful for staleness checks), and
  `get_headsigns_serving()` alongside the stop/route helpers.
- **Lookups by id**: `transit.stops_by_id` and `transit.routes_by_id` map
  every stop and route by id (the same records as `stops`/`routes`, in
  their order), read-only and built once per dataset: they swap with it on
  `refresh_static()`, so a map read before a refresh keeps describing the
  old dataset. `transit.stations_by_id` does the same for stations: every
  `StationGroup` of the dataset (`group_stations` over every stop, by name
  then id) with all its boarding stops. `stations_in` and `stations_near`
  keep only a station's boarding stops inside the zone, under the same id
  and name, so `transit.stations_by_id[station.id]` is the whole station
  (its platforms just outside the circle included), with no scan of the
  stops. `stations_nearest`, which has no zone, keeps every boarding stop
  with coordinates (the whole station but any stop without them).
  `await get_routes_serving_stops(stop_ids)` answers several stops (a
  station's platforms) in one query: the routes with a scheduled call at
  any of them, each once, by id; an empty `stop_ids` is `[]` with no read.
  `await get_headsigns_serving_stops(stop_ids, route_ids=...)` does the
  same for headsigns: those shown at any of the stops, each once, sorted,
  narrowed to `route_ids` when given (an empty one is `[]` with no read).
- **GTFS-Flex records**: `transit.flex_locations` (zones from
  `locations.geojson`, each a `FlexLocation` of `FlexPolygon`s in
  `(latitude, longitude)`, holes kept), `transit.location_groups` (stop
  groups with their `stop_ids`), and `transit.booking_rules` (every
  `booking_rules.txt` column; `BookingType` for `booking_type`). A
  Feature's id and its `stop_name`/`stop_desc` are read as CSV cells are:
  trimmed, and absent when blank, so a padded id is the zone a
  `location_id` names. A Feature without an id, or with a geometry that is
  not a well-formed Polygon or MultiPolygon (a position past ±90/±180 as
  written counts, as for stops), is skipped whole -- including a polygon
  that is not valid as GTFS-Flex requires (OGC Simple Features 6.1.11): a
  ring crossing itself or another, a hole outside its exterior or
  overlapping another hole, or holes touching the exterior and each other
  so as to cut the zone in two. A `locations.geojson` that is not a GeoJSON
  FeatureCollection fails the build.
- **On-demand service in a zone**: `locations_in(zone)` picks the Flex zones
  a `Circle` overlaps (its centre inside one, or the zone's edge within the
  radius; GeoJSON edges are straight lines in longitude and latitude, scaled
  to metres around the circle), and `await get_on_demand_services(zone,
  route_ids=...)` lists every `OnDemandService` serving it: a call at a zone
  it overlaps, at a stop group with a stop in it, or at a stop in it served
  within a window. Each carries its trip, route, `service_id`, its
  `start_pickup_drop_off_window`/`end_pickup_drop_off_window` as
  `timedelta` offsets into the service day (None where unknown, never "no
  limit"), `exact_times` (True on a plain trip; on a frequencies.txt
  trip's call, what its rows' `exact_times` say -- True for 1, False for
  headway-based service, whose windows are approximate -- and None where
  they disagree or one is unparseable, or for a frequencies.txt trip with
  no timed call to repeat from, kept as one trip, its windows unknown),
  pickup/drop-off types, and
  each id it names beside its record
  (an id whose record the feed lacks keeps the id, with None for the
  record). A frequencies.txt trip's call is one entry however many times
  it repeats: its trip's own id, its windows as stated, `frequencies` its
  rows in file order (each a `Frequency`: `start_time`, `end_time`,
  `headway_secs`, `exact_times`, as frequencies.txt spells them; a row
  whose `end_time` is not after its `start_time` makes no start and is
  left out) and
  `template_departure` the departure of the trip's first timed call. A
  repetition starting at S is the call moved by S minus
  `template_departure`, named `{trip_id}#{S in seconds}`, with the
  `exact_times` of the first row making S. Every other call has
  `frequencies=()` and `template_departure=None`.
  `route_ids` follows the filter rule above (an empty one: `[]`).
  `pickup=True` keeps the calls a rider may be picked up at (any
  `pickup_type` but `NONE`; an unknown one counts as allowing it) and
  `pickup=False` those forbidding a pickup; `drop_off` does the same by
  `drop_off_type`; None, the default, filters nothing (anything but a
  bool or None is a `TypeError`: `1` is no `True`).
  Schedule only, no network. Meant for circles of up to a few
  hundred kilometres that do not reach a pole, as `locations_in` measures
  zones on a plane (`stops_in`, which measures on the sphere, takes any
  circle, a pole's included).
- **On-demand windows on dates, with booking**: `await
  get_on_demand_windows(zone, start=..., end=..., limit=...,
  route_ids=..., pickup=..., drop_off=...)` places each of those calls on every GTFS service date its
  trip runs (a frequencies.txt call once per repetition, the window's
  `service` being that repetition, so its id, windows and `exact_times`
  are the repetition's), as an `OnDemandWindow` (`window_start`/`window_end` instants,
  measured from noon minus 12 hours like every GTFS time), where the window
  overlaps `[start, end]` -- one under way at `start` counts. Same time
  rules as `get_scheduled_departures()`: open-ended by default, an
  open-ended query needs a `limit`; sorted by window start, then the
  run's trip id (a repetition's own) and stop_sequence; the work grows
  with the windows dated, never with how many times a call repeats;
  `route_ids`,
  `pickup` and `drop_off` as in `get_on_demand_services()`, applied before
  `limit`. A call whose
  window is unknown, ends before it starts, or ends past year 9999 once
  placed on a date (garbage) has no dated window.
  `pickup_booking`/`drop_off_booking` place the call's booking rules on the
  window as a `BookingWindow`
  (`earliest`, `latest`, `is_open(at)`): real-time booking up to the
  window's end; same-day booking from `prior_notice_duration_max` before
  its start (or a start day) to `prior_notice_duration_min` before its end;
  prior-day booking by `prior_notice_last_time` on the
  `prior_notice_last_day`-th day before the service date, counting the days
  `prior_notice_service_id` runs where given. Each `booking_type` reads
  only the columns the spec allows it; a forbidden one is ignored.
  `earliest` is None only where the rule sets no earliest time, and a rule
  that cannot be placed gives None, never a guessed window: a field it
  needs missing, a column it reads that the file states but that can't be
  read (`BookingRule.unreadable_fields`), a duration max under the min,
  booking that for this window opens only after it closes or closes after
  the window it is "before", or a day count that does not end within a
  year.
- **Alert scope is the spec's, selector by selector**: `ServiceAlert`
  keeps each `informed_entity` whole as an `EntitySelector` (spec field
  names; a trip as a `TripSelector`, one run of it where it gives a start
  date or time). A selector's fields are joined by AND, so
  `applies_to(stop_id="S", route_id="R")` is true for an alert on route R
  at stop S, and `applies_to(stop_id="S")` is not. The `agency_ids`,
  `route_ids`, ... lists only index the values named. `is_active(at)`
  counts a period from its start up to, not including, its end; a naive
  `at` raises `ValueError`. Text
  fields pick English (`en-US` counts), else a translation without a
  language, else the first; an unset cause, effect or severity is the
  spec's UNKNOWN default.
- **A realtime value is read as a static cell is**: trimmed, and absent
  when blank. The spaces around a GTFS-RT string -- the static reader's:
  characters at or below U+0020, never other Unicode whitespace -- are
  no part of it, wherever it is read (alerts, vehicles, TripUpdates,
  trip modifications, realtime stops): an id (` T1` names the static
  trip `T1`, as a padded `trips.txt` cell does), a token (a start date
  or time, a language tag, an image's media type or URL) and free text
  (a header keeps only its inner spacing) alike. A string of nothing
  but spaces reads as empty; an id of U+3000 is an id here as in
  `stops.txt`. A blank id names nothing (a blank
  `route_id` gives way to the trip's route, a blank `stop_id` in a
  selector leaves the selector the rest of its fields), a blank
  `start_time` or `start_date` is none rather than malformed (an alert
  selector naming a trip with one names its every run, as without one),
  and a blank translation gives way to the next usable one. A
  `start_time` hour past what a `timedelta` holds (about 24 billion) is
  unreadable, as one that doesn't parse.
- **An unreadable start names no run**: a TripDescriptor whose
  `start_time` or `start_date` is stated but can't be read (not blank,
  and not a time or a date: `8:00`, `20261332`) names no run, wherever
  it is read. Spaces around either are trimmed first -- the same
  characters that make a value blank, at or below U+0020, as around a
  static cell -- so ` 20260730` and ` 06:00:00` read as their trimmed
  values do, as does a trip modification's service date; U+00A0 around
  one is the value's, which then doesn't read. GTFS-RT: a descriptor that "does not resolve to a single
  trip instance ... is considered an error and the entity containing the
  erroneous TripDescriptor may be discarded by consumers". So it never
  falls back to the run an absent start would name, nor to every run: a
  TripUpdate (prediction, cancellation, NEW trip or DUPLICATED copy) with
  one is left out, a DUPLICATED update whose TripProperties start can't
  be read makes no copy, an alert selector with one names nothing, and a
  vehicle with one rides no run's row (a scheduled trip's or a NEW
  trip's), though `get_vehicles()` still returns it, naming the start in
  its `unreadable_fields`. A trip
  modification's `start_times` entry that can't be read adds no run (a
  list with no readable entry detours none); a blank entry is no entry,
  so a list of only blanks restricts nothing.
- **Boards and journeys can carry their alerts**: `with_alerts=True` on
  `get_arrivals()` and `get_upcoming_trips()` (shaped like `with_vehicles`)
  fills each row's `alerts` with the alerts that apply to it. The library
  matches them against the row's run, which a caller cannot see: the
  trip, the repetition's start (or a plain trip's first departure), and
  the service day, as well as the route, agency, direction and stop. An
  alert's trip names its run as a TripUpdate's does: without a trip_id,
  the one trip its route, direction and start resolve to; without a date,
  the run a plain trip's trip_id names at the alert feed's time. A
  station's alerts reach its platforms. Every alert is kept whatever its
  period; `is_active(at)` says which apply now.
- **Board alerts**: `get_alerts(stop_ids=..., route_ids=...)` returns only
  the alerts for a board showing those stops and routes. The board shows
  each call at its stops (of the given routes, when there are any): every
  scheduled call, and, when the handle has TripUpdates, every call of a
  trip realtime adds or rebuilds -- NEW, ADDED and REPLACEMENT trips,
  DUPLICATED copies, and trips a TripModifications detour rebuilds (as on
  any of its days: where the detour has a trip call, as the schedule's
  calls are where its trips call, whichever days they run; a detour where
  its entity would rebuild a run it names, on a day the trip runs, even
  one a later entity takes -- so where a feed assigns one run to several
  entities, against the spec's "MUST NOT", the scope holds where any of
  their detours sends it, a superset of the board's calls, never missing
  one; and only where those runs call, so not where a run so near an end
  of datetime that a time moves past it would) -- read as `get_arrivals`
  reads them. Each is a route -- its `route_type`, its
  agency (the route's `agency_id`, else the feed's sole agency) and the
  call's `direction_id` -- at the stop and at the stop's parent station (a
  stop only realtime defines takes its parent from realtime, as rows do).
  An alert applies when one of its selectors matches one such call in
  full, since a selector's fields are joined by AND: a route, direction and
  stop named together must meet in one call the board shows (route A,
  direction 1, at stop S doesn't apply where only A's direction 0 calls at
  S). Without `route_ids`, an alert naming only a stop, only the agency, or
  both applies at each given stop, one no route serves too. With
  `route_ids`, an alert naming only a given stop applies, and a given route
  with no call at the stops keeps its route-wide alerts (naming its route,
  type or agency, no direction) but none naming a stop. An empty
  `stop_ids` or `route_ids` asks for nothing (`[]`, with no request), by
  the filter rule above, so `get_alerts(stop_ids=q.stop_ids,
  route_ids=q.route_ids)` follows the board an `ArrivalsQuery` `q`
  describes: every alert a row of that board carries for its route,
  direction and stop is among them. That board is one starting now: for a
  realtime feed without a header timestamp, a date-less trip reference (a
  REPLACEMENT without `start_date`, say) is resolved as of now, where a
  `get_arrivals` board starting in the past resolves it as of its start,
  so such a board may carry an alert `get_alerts` leaves out. Without
  `stop_ids` no stop is shown
  (the routes' calls anywhere), so an alert naming a stop doesn't apply:
  give the board's stops to see it. A trip selector never applies to a
  board (the rows' own `alerts` carry those). Alerts are fetched first,
  and the board's TripUpdates only when an alert is held (with none, the
  answer is `[]` and TripUpdates cost no request). A failing TripUpdates
  source is recorded and raises, or with `skip_failed_realtime` is left
  out, as in a query. Without either argument every alert is returned, as before.
  `get_board_alerts([AlertsQuery(stop_ids=..., route_ids=...), ...])`
  answers several boards at once, shaped like `get_arrivals()`: one list
  per query, in order, each exactly what `get_alerts()` gives for the same
  filters (`AlertsQuery()` is the whole feed's alerts, an empty filter
  `[]`), from one fetch of the alerts sources and at most one of the
  TripUpdates, every board read from one dataset. `get_alerts()` is its
  one-board form, on the same code path.
- **GBFS exposes what the documents carry**: the full station surface
  (`is_installed` alongside `is_renting`/`is_returning` — a station removed
  from the street is not "operational"; disabled counts, address, region,
  virtual-station flag), vehicle docking and fuel state (a vehicle docked
  at a station need not report a position: its coordinates are `None`, and
  a zone places it at its station), and a
  `GbfsSystemInfo` with the operator's contact, licensing, and terms URLs.
  A flag (`is_renting`, `is_installed`, ...) is JSON `true`/`false`, or
  `1`/`0`; any other value is `None` (unknown), never `True`. Every
  string is read as a static cell is: the spaces around it (characters
  at or below U+0020) are no part of it, so an id, a date or Datetime, a
  version, a vocabulary value (`form_factor`, ...), a numeric `ttl`, an
  endpoint name or URL and a `rental_uris` key or link read as without
  them, and text (names, addresses) keeps only its inner spacing. Blank
  text (empty, or those characters only) is `None`, as a blank GTFS stop
  name is no name; a blank localized entry gives way to the next usable
  one. A blank id is no id, as an empty one is: a station
  or vehicle row with one is skipped, and a `system_information` with
  one raises `FeedParseError`. An endpoint with a blank name or URL is
  not listed, and a catalog version listing no other has no endpoints.
  A GBFS 2.x system publishing several languages lists every file once
  per language: the handle reads English's (`en-US` counts), else the
  language listing the most files, then the tag first in sorted order --
  never the listing order -- whether from the catalog record or from the
  system's own `gbfs.json`, and never a mix of two. A language tag is
  read trimmed, as a value's spaces are, wherever one is read (GBFS
  endpoint and text languages, `GbfsSystemInfo.languages`, GTFS-RT
  translations and image languages): ` en` is English, and a blank tag
  is none. A file the catalog
  lists with no language (as it lists `gbfs` for a 2.x system whose
  `gbfs.json` doesn't list itself) is no language of its own: it joins
  the language read, whose own files win, and is read alone only when
  no language lists any.
  `last_reported` is exposed on both stations and vehicles so you can tell
  fresh data from stale, and is parsed from either GBFS 2.x POSIX seconds or
  3.0 RFC 3339 (whose offset is required: without one, a timestamp is
  `None`). Plus `rental_uris` deep links and TTL-based document caching.
- **Rentable vehicles**: `GbfsVehicle.available_until` (GBFS 2.3+) is the
  time by which any rental of the vehicle must be over, in UTC; None means
  available indefinitely. `GbfsVehicle.is_available(at)` says whether GBFS
  lists the vehicle as rentable at the instant `at`: False when it is
  reserved or disabled, or its `available_until` is at or before `at`;
  None when either flag is unknown or `available_until` is stated but
  unreadable (it may have passed); True otherwise. A naive `at` raises
  `ValueError`. It reads the vehicle's own fields only: GBFS 3.0 keeps
  `is_disabled` False for a vehicle unrentable only because the system is
  closed, and a docked vehicle (`station_id` set) is also subject to its
  station's `is_renting`; neither is weighed.
- **`cache_dir` strongly recommended**: the static index is cached on disk
  keyed by feed, validated against the dataset ID, so restarts are instant and
  rebuilds only happen when the agency publishes a new dataset
  (`await transit.refresh_static()` — call it daily; it swaps in the new index
  only after it's built, so lookups never see a half-built database, and it is
  safe to call while queries are in flight: the swap waits for in-flight reads
  to finish, and two overlapping refreshes run back to back rather than
  double-building). `refresh_static(check_listing=True)` also asks
  whether the feed is still listed and raises the lasting answers: a
  public-catalog handle re-reads the export's listing first (as the
  client's `public_catalog` holds it, revalidated once stale) and raises
  `MobilityDatabaseNotFoundError` for a feed no longer listed,
  `WrongFeedTypeError` for an id now listed as GBFS or GTFS Realtime, and
  `StaticDataUnavailableError` for one listed without a hosted copy, each
  before the hosted copy is asked; a copy listed at a new `urls.latest` is
  revalidated there, from then on. An export that can't be read raises its
  own passing error instead (`SourceConnectionError`,
  `SourceAuthenticationError` or `PublicCatalogParseError`), and the
  hosted copy isn't asked. The listing read is the client's public
  catalog's, shared with its other callers, so a `close()` doesn't abort
  an export download under way: it ends with its answer or the request
  timeout, then the refresh returns False with nothing more sent. A catalog-API handle re-reads its
  catalog record on every refresh anyway, and with the flag one without a
  hosted dataset raises `StaticDataUnavailableError`, as opening it would.
  A direct-URL handle has no listing: the flag changes nothing. Without
  it (the default) a refresh only revalidates the dataset, and a catalog
  record now naming no dataset, or one without a hosted copy, is no
  change (False): the handle keeps the index it has. A corrupt or unreadable cache is treated as a cache miss
  and rebuilt rather than raising: as a cached index is opened, SQLite checks
  every page (`PRAGMA quick_check`) and its schema is compared with the
  library's, so one damaged page anywhere is a miss. That check reads pages,
  not the values in them; the stops, routes, agencies, feed info and Flex
  records a handle holds are read as it opens, so a damaged value among them
  (one that no longer decodes, say) is a miss too. Damage met later by a
  query (such a value elsewhere, or a file changed after it was opened) is
  `FeedParseError`; `purge_cache()` rebuilds it. Without a `cache_dir` the
  index is built in memory on every startup.
- **Static downloads revalidate**: with a `cache_dir`, the validators
  (`ETag`, `Last-Modified`) of the response that delivered a dataset are
  kept beside its index, in `static.validators.json` in the feed's cache
  directory, and count only for the dataset that index holds. A
  direct-URL or public-catalog handle opening over a cached index (when a
  `HEAD` names no cached dataset) sends a conditional GET with them, and
  so does every `refresh_static()` of such a handle, with the served
  index's validators (held in memory too, so a refresh revalidates
  without a `cache_dir`). A `304` that identifies the kept copy (RFC 9111
  section 4.3.4) opens the cached index, or keeps the served one, with
  nothing downloaded or built, and updates the kept validators from its
  own headers. Catalog handles (`get_transit_feed`) keep none: the
  catalog's dataset id decides. A full download still happens when the
  dataset's response offered no validator, was `no-store` or `Vary: *`,
  or came through a redirect (validators belong to the URL that answered);
  when the request fields its `Vary` names differ from the request that
  got it (another `Accept`, `Host` or session header, a cookie, or
  aiohttp's own `User-Agent` after an aiohttp or Python upgrade), or can't
  be predicted (a session with client middlewares, trace configs or its
  own request class);
  when the `304` identifies nothing (another validator, or none: it is
  asked again without validators); and when the file is missing,
  unreadable or names another dataset. This is revalidation, not
  identification: a dataset is still named by a strong `ETag` or its
  sha256.
- **Opens, refreshes and purges are cancel-safe**: cancelling a handle
  factory or `refresh_static()` stops the index build at its next
  checkpoint (between files, and every few thousand rows), removes its
  scratch file and closes anything a worker thread hands back; no
  `on_progress` call arrives after the call has ended. `close()` during a
  refresh stops it: one that comes before the new index is published
  leaves it unpublished and the refresh returns False, as does a refresh
  of a closed handle (one that comes after returns True: the handle did
  change); a body read waiting on the source is aborted
  at once, and no library error arriving after the close is raised. A
  request still waiting for its response ends with the answer or the
  request timeout first. A `purge_cache()` from any client in the process
  waits for writes under the directories it deletes, and a build it
  overtakes raises `StaticDataInterruptedError`. A purge doesn't abort a
  body read already waiting on a stalled source (only `close()` does):
  that read ends with data, and the refresh then raises
  `StaticDataInterruptedError`, or at the client's read timeout with
  `SourceConnectionError`. A purge doesn't wait for open handles either:
  on POSIX they keep reading the deleted index until closed or refreshed;
  on Windows deleting an open index fails and `purge_cache()` raises
  `PermissionError`, so close a feed's handles before purging it there.
  A call cancelled just as a worker hands back what it made (an index, a
  scratch directory) disposes of it on the loop's default executor before
  it ends, so the cancelled call returns only once it is closed, and loop
  shutdown (`asyncio.run`, an application's teardown) waits for it as for
  the work; no thread of the library's own is left running. One narrow
  window remains: that close runs outside the purge coordination, so a
  purge at that moment may run before it. On POSIX that is harmless (the purge deletes, the
  close closes); on Windows that purge can raise `PermissionError`, as for
  any open handle. No filesystem call runs on the event loop.
- **Pull, not push**: `TransitFeedHandle`/`GbfsFeedHandle` return snapshots on
  demand — there's no built-in polling loop or scheduler. Bring your own (e.g.
  Home Assistant's `DataUpdateCoordinator`).
- **Realtime outages**: by default a realtime source that fails raises out
  of the query. With `skip_failed_realtime=True` (on `get_transit_feed`,
  `get_transit_feed_from_urls` and [`public_catalog.get_transit_feed`](public-catalog.md)) it
  drops out of that query instead, and its layer reads as schedule only.
  A rejection still raises when the request that was rejected carried your
  credentials, since only you can fix them: the `api_key`, any `headers`,
  or credentials in a realtime URL you passed to
  `get_transit_feed_from_urls` (`https://user:secret@host/...`). A redirect
  can leave them behind: from the first hop to another origin on, the key
  header, the `Authorization`, `Cookie` and `Proxy-Authorization` headers
  and a URL's credentials are not sent (your other `headers` are), and any
  redirect drops a query-parameter key unless its `Location` repeats it,
  name and exact value (it then arrives, at any origin). A rejection from a server they
  never reached is skipped, as is one of credentials in a `producer_url`
  from the catalog or the export (data, not yours) or of a key in a URL's
  query string (indistinguishable from an ordinary parameter). The error's
  `credentials_sent` records which it was. Within one query, a request
  that failed is not retried for the next layer. `handle.realtime_errors`
  maps each realtime layer with a fetchable source (trip updates, vehicle
  positions, service alerts) to the error of the most recent query that fetched it,
  or `None` after a success; compare polls with `is None`, since each
  failure is a new exception.
- **`purge_cache()`** deletes a feed's cached static data (or all feeds' when
  called with no argument) — call it on cleanup/removal of a configured feed.
  A `feed_id` that is not a bare child name of the cache directory raises
  `ValueError` instead of deleting anything, so an absolute path, a `..`
  component, a path separator, a symlinked entry, or a degenerate
  `""`/`"."` cannot take out every feed's cache. `.public-catalog` is
  reserved for the public export's copy, under any spelling a filesystem
  takes for that name (another case, trailing dots or spaces, a Unicode
  compatibility form, an NTFS short name): `purge_cache(feed_id)` refuses
  it, `purge_cache()` deletes it with everything else. Purging a feed with
  no cache directory is a no-op, so repeated calls are idempotent.
  `transit.close()` releases a handle's SQLite connection — call it when you
  are done with a handle; the client's `close()` does not do it for you.
  After `close()`, every query (each `get_*` method) raises
  `FeedClosedError` (still a `sqlite3.ProgrammingError`), and `refresh_static()` and
  `refresh_realtime()` return quietly (`False`, and `realtime_errors`). A
  query called on a closed handle raises at once, before any request or
  read; one already running raises at its next index read or realtime
  request. No realtime request goes out once the handle is closed, whether
  a query or a refresh leads the fetch; one already out isn't aborted. The
  in-memory attributes and pickers (`stops`, `stops_in()` and the like)
  read no connection and keep answering. The close is safe with queries in
  flight, cancelled ones included: a read already running on a worker
  thread finishes first, and the connection then closes on the loop's
  default executor (on a thread of its own when `close()` is called with
  no running loop).
- **Realtime sources**: a handle fetches only *live* realtime feeds: those
  whose `status` is unset or `active` and that no redirect replaces (one
  naming a `target_id`), with a `producer_url` and entity types.
  Deprecated, inactive, development and future feeds, and redirected
  ones, are left out of `rt_feeds`, `realtime_errors` and every query. A
  status the library doesn't know reads as unset in the export, so such a
  feed counts as live. `is_live(feed)` is that rule, public, for any
  catalog or export feed record (`Feed` and `BasicFeed` from
  `get_feeds()`/`get_feed()`, `GtfsFeed`, `GtfsRtFeed`, `GbfsFeed`,
  `SearchFeedItemResult` and the `Public*` records; a GBFS record or a
  `BasicFeed` has no status, so only a redirect counts), without a handle or the `feeds`
  extra. Liveness is decided when the handle is built:
  `refresh_static()` doesn't re-read the siblings, so make a new handle to
  follow the catalog. `transit.realtime_layers` is the set of layers the
  handle can fetch at all (a layer outside it is always schedule only);
  `transit.api_key_layers` the ones an `api_key` would be sent to, whether
  or not you gave one (empty for a direct-URL handle, which sends
  `headers`). `takes_api_key(feed)` answers the same for one catalog or
  export realtime feed, without a handle (and without the `feeds` extra):
  False, too, whenever a handle refuses the request before the key goes
  out: a key parameter or header it won't send a key under, a
  `producer_url` no request can be made to (see `feed_url_problem`), or a
  key in `Authorization` beside credentials in the `producer_url`. `await transit.refresh_realtime()` fetches
  every layer now, through the handle's cache (a fresh source costs no
  request, a feed serving several layers is fetched once), following
  `skip_failed_realtime` as queries do (with it, a rejection of
  credentials you sent still raises), and returns `realtime_errors`. A `close()` stops
  it: no request goes out once the handle is closed, a request already
  out isn't aborted but its result is neither recorded nor raised, and
  `realtime_source_errors` stays as it stood at the close; a layer the
  close interrupted after recording a source takes its `realtime_errors`
  entry from its sources' records (the last that failed, or `None`), so
  the two always agree, while one that recorded nothing (a refresh of a
  closed handle, say) keeps its entry; `realtime_errors` is returned.
  `transit.realtime_source_errors` maps each fetched source's id (for
  direct URLs, the URL) to its last error or `None`, so a failing layer
  can be traced to its source.
- **Producer authentication**: pass `api_key=` to `get_transit_feed()` (or
  `public_catalog.get_transit_feed()`); it is applied per the catalog's
  `authentication_type` (query parameter or header) —
  distinct from the refresh token used to authenticate with the catalog itself.
  The key replaces whatever the producer URL already gives its name (a
  placeholder query parameter, or a custom header in any casing): the
  request carries one value, the key, in the place of the first, and the
  rest of the producer URL's query as yarl normalizes it (an escaped
  unreserved character decoded, `%7e` as `~`; a stray `%` escaped, `%zz`
  as `%25zz`), not otherwise rewritten.
  A blank `api_key_parameter_name`, like an absent one, names no place
  for the key: the request goes without it (`takes_api_key()` is False).
  The one key goes to every GTFS-RT feed the catalog links to the handle and
  marks as needing authentication, at each feed's own origin -- which can be
  another vendor's than the agency's that issued the key, as the catalog
  lists them. A redirect never carries a header key to another origin: from
  the first redirect that leaves the feed's origin on, it is left off, along
  with credentials in the URL. (A session carrying credentials of its own,
  which couldn't be left off -- or made with `trust_env=True`, with which
  aiohttp sends a `.netrc` login -- is refused when the handle is made; see
  [Error handling](errors.md).)
- **Zones are circles** (matching Home Assistant zone entities); GBFS vehicle
  filtering happens client-side because GBFS feeds are full-system dumps by
  design, with no server-side geo-query.
- **Nearby stations**: `stations_near(zone, *, limit=None)` returns the
  stations within a zone as `NearbyStation(station, stop_id, distance_m)`:
  the `StationGroup` `stations_in` returns for that zone, its boarding stop
  nearest the centre (ties by stop id) and that stop's great-circle
  distance in metres, nearest first (ties by station id), cut to `limit`.
  It, `stops_in` and `stations_in` read a grid of 0.05-degree cells built
  with the snapshot, off the event loop, so they measure only the stops
  around the zone (every stop when the zone holds a pole or spans more
  cells than hold a stop).
- **Nearest stations**:
  `stations_nearest(latitude, longitude, *, limit=None)` returns the
  `limit` stations nearest a point, with no radius: exactly what
  `stations_near` returns for a circle about the point holding the whole
  globe (same records, same order and ties), each station holding every
  boarding stop of it with coordinates. It reads the same grid outward
  from the point, in blocks of cells doubling in reach, and stops once it
  holds `limit` stations no farther than a lower bound on the great-circle
  distance to every cell not yet read (valid on the sphere: near the
  poles, where a block may wrap every longitude, and across the
  antimeridian). So its cost follows the area it reads, not the feed's
  size: near its answer it measures the stops around the point, where a
  whole-globe `stations_near` measures every stop; far from every stop (or
  with `limit=None`) it reads them all. A negative `limit` is a
  `ValueError`; `limit=0` gives `[]`, as does a point with no place (a
  coordinate that isn't finite, a latitude past a pole; see below).
- **Distances and zones**: `great_circle_m` and `in_circle` are exported
  for your own distances. One rule holds wherever the library tests a
  zone: a point with a coordinate that isn't finite, or a latitude past a
  pole (outside [-90, 90], which WGS 84 and GTFS require), is no place. A
  `Circle` whose values describe no circle (a centre that is no place, a
  radius that is NaN or negative) holds nothing -- no point
  (`in_circle`), no stop (`stops_in`, `stations_in`, `stations_near`,
  `stations_nearest`), no GTFS-Flex zone or call (`locations_in`,
  `get_on_demand_services`, `get_on_demand_windows`), no GBFS station or
  vehicle, no feed and no box -- and a point that is no place is in no
  zone, however large; `great_circle_m` gives NaN for it. A stop stating
  only one of `stop_lat`/`stop_lon` has no position (both `None`), as one
  stating neither. A GTFS-RT
  vehicle or GBFS station or vehicle with such coordinates has no
  position (both coordinates `None`, each one it states named in
  `unreadable_fields`) but keeps its other readings (a GBFS
  vehicle at a station is then placed at its station for a zone, as one
  without coordinates is -- its `station_id` says where it is -- while
  the record keeps `None` and the list): a GTFS-RT vehicle's
  `bearing`, `speed` and `odometer` are each `None` only when unset or
  not finite themselves.
  `Circle.bounding_boxes()` gives the boxes (one, or two split at the
  antimeridian; none for a circle that holds no point) for the catalog's
  `dataset_latitudes`/`dataset_longitudes` filters. A longitude past 180,
  however far, names the meridian it is equivalent to, exactly, wherever a
  zone or a point is measured: these, the stop grid, GTFS-Flex zones and
  feeds' boxes. At a pole the longitude makes no difference to a
  distance: a pole is one place at every longitude. A feed's box reaching
  past a pole is read only as far as the pole, and one wholly past it is
  no box. To find every feed whose box meets a zone, use
  `get_gtfs_feeds_in(zone)` or `get_gbfs_feeds_in(zone)` on the catalog
  client or the public catalog (see [Catalog client](catalog.md)): the API
  client's `get_gtfs_feeds_in` queries each box with `partially_enclosed`
  (upstream, it leaves out a feed whose box lies inside the query box) and
  with `completely_enclosed` for the box's latitudes around the globe and
  for its longitudes pole to pole (which a box of zero width or height,
  passing neither filter for the box itself on some GEOS versions, needs)
  and merges the results; the GBFS method and the public catalog test
  every box locally. All of them
  then test each feed's box against the circle itself.
- **Timestamps are tz-aware UTC** throughout the feeds layer.

## What this does not expose

Deliberate omissions, so you can tell "not supported" from "not found yet".

**GTFS files not ingested.** The static index reads `agency.txt`, `stops.txt`,
`routes.txt`, `trips.txt`, `stop_times.txt`, `calendar.txt`,
`calendar_dates.txt`, `frequencies.txt`, `feed_info.txt`, and the GTFS-Flex
files (`locations.geojson`, `location_groups.txt`, `location_group_stops.txt`,
`booking_rules.txt`). Everything else in the zip is ignored:

- `shapes.txt` — route geometry. Nothing here draws a line on a map, so trips
  carry no `shape_id`.
- `transfers.txt` — no transfer rules, minimum transfer times, or
  trip-to-trip continuations, and no journey planning across a transfer.
- `pathways.txt` / `levels.txt` — no in-station walking graph.
- `fare_attributes.txt` / `fare_rules.txt` and all GTFS-Fares v2 files — no
  fares, zone pricing, or rider categories. (`Stop.zone_id` is exposed as a
  raw cell, but nothing interprets it.)
- `translations.txt` — text is returned as the feed wrote it.

**GTFS-Flex: no on-demand trip planning or realtime.** Which on-demand
calls serve a place, their dated windows and when each can be booked are
answerable (see *On-demand windows on dates, with booking*); journeys that
mix fixed and on-demand legs, and where a ride picked up in one zone can
be dropped off, are not, and on-demand windows are schedule only (no
realtime overlay). A zone-only feed loads
(stops.txt is optional when `locations.geojson` is present), and a
`stop_times.txt` row naming a zone, a stop group, or a pickup/drop-off
window is kept apart from the fixed calls: boards and
journeys show only the fixed calls around it, while a GTFS-RT update or a
detour naming its `stop_sequence` still applies at its place in the trip (a
delay stated there propagates to the fixed stops after it).

Service calendars **are** answerable — `get_services_on(date)` resolves
`calendar.txt` against `calendar_dates` exceptions, and rows carry their
`service_id` — but the raw weekday pattern and validity range behind a
service are not exposed as a model. `get_scheduled_departures()` with an
`end` and `limit=None` covers the range query a calendar view needs.

**GTFS-RT: trip shapes.** The RT `shape` entity (a detour's new geometry) is
not read, for the same reason `shapes.txt` is not: nothing here draws a line
on a map. Detours themselves ARE applied — see *Detours are applied, not
annotated* — and the `stop` entities they define are read.

**GBFS endpoints not fetched.** `geofencing_zones`, because it is GeoJSON
polygon geometry while zones here are deliberately circles — supporting it
means polygon containment, which is a geometry feature rather than another
document. And `system_hours`, which GBFS 3.0 removed in favour of
`system_information.opening_hours` (exposed as `GbfsSystemInfo.opening_hours`,
from `get_system_info()`).

**Behaviour, not data.** There is no polling loop or scheduler (see *Pull, not
push*), no write access of any kind, and no cross-feed journey planning.
