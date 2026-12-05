# aiomobilitydatabase

Async Python client for the [Mobility Database](https://mobilitydatabase.org/) — the
catalog MobilityData stewards of GTFS, GTFS Realtime, and GBFS feeds from transit
agencies and bike/scooter share systems around the world.

The core package wraps the catalog's
[REST API](https://mobilitydata.github.io/mobility-feed-api/SwaggerUI/index.html)
with a fully typed asyncio client: search feeds, look up their metadata, find the
hosted dataset URL. The `feeds` layer goes one step further and consumes
the actual transit/bike-share data those feeds point to — scheduled and live
arrivals, origin→destination trip queries, vehicle positions, service alerts,
GBFS stations and vehicles — giving you a feed ID (or a plain feed URL) in and
typed snapshots out.

## Installation

```bash
pip install aiomobilitydatabase
```

That installs the catalog client and GBFS feeds. To also consume GTFS
schedules and GTFS-RT, install the `feeds` extra, which pulls in
[`gtfs-realtime-bindings`](https://pypi.org/project/gtfs-realtime-bindings/) for
protobuf parsing:

```bash
pip install aiomobilitydatabase[feeds]
```

Using `TransitFeedHandle` or `MobilityFeedsClient.get_transit_feed*` without
the extra raises an `ImportError` telling you to install it. This is fail-loud
by design: without the extra, `from aiomobilitydatabase.feeds import *` and
`hasattr(feeds, "TransitFeedHandle")` raise that `ImportError` too.

Requires Python 3.12+.

## Authentication

Sign up at [mobilitydatabase.org](https://mobilitydatabase.org) and copy your
**refresh token** from the account page. The client exchanges it for short-lived
access tokens automatically (including proactive refresh before expiry). Both
`MobilityDatabaseClient` and `MobilityFeedsClient` take the same refresh token —
the feeds client wraps a catalog client internally and shares its authentication.

The token is only required for catalog operations: `MobilityFeedsClient`'s
[direct-URL methods](#direct-urls-no-catalog-account) and its
[`public_catalog`](#public-catalog-no-account) work without one.

## Quick start — catalog

```python
import asyncio

from aiomobilitydatabase import DataType, MobilityDatabaseClient


async def main() -> None:
    async with MobilityDatabaseClient("YOUR_REFRESH_TOKEN") as client:
        # Free-text search across feed name, provider, and location
        results = await client.search_feeds(
            search_query="new york", data_types=[DataType.GTFS_RT], limit=10
        )
        found = results.results or ()  # None when the API sends no list
        for item in found:
            print(item.id, item.provider, item.status)

        # Full detail for one feed, including the producer URL
        feed = await client.get_gtfs_rt_feed(found[0].id)
        assert feed.source_info is not None
        print(feed.source_info.producer_url)


asyncio.run(main())
```

Every catalog endpoint has a method, its filters as keyword arguments. Per
GTFS feed there is the dataset list, availability checks, the Seal of
Reliability with each criterion's state (`get_gtfs_feed_reliability()`),
each dataset's service coverage (`get_gtfs_feed_continuous_coverage()`), and
validation report history (`get_gtfs_feed_validation_reports()`, whose
`severities` filter narrows each report's notices).

A `GtfsFeed` and a search result carry the feed's Seal of Reliability in
brief (`reliability_seal`) and whether it is `seasonal`;
`search_feeds(has_seal=True)` filters on the seal. As in the API, a
`GbfsFeed` is a `BasicFeed`: it has no status, official flag, name, note or
related links.

## Quick start — feeds

`MobilityFeedsClient` resolves a feed ID (GTFS, GTFS-RT, or GBFS) into a handle
that fetches and caches the actual data. GBFS needs no extra; GTFS and GTFS-RT
(`get_transit_feed*`) require `pip install aiomobilitydatabase[feeds]`.

```python
import asyncio
from datetime import UTC, datetime

from aiomobilitydatabase.feeds import (
    ArrivalsQuery,
    Circle,
    MobilityFeedsClient,
    TripQuery,
)


async def main() -> None:
    async with MobilityFeedsClient(
        "YOUR_REFRESH_TOKEN", cache_dir="/path/to/cache"
    ) as client:
        # The full catalog client is available via .catalog:
        results = await client.catalog.search_feeds(search_query="portland", limit=5)
        for item in results.results or ():
            print(item.id, item.provider, item.data_type)

        # Transit: accepts a GTFS or GTFS-RT feed ID; resolves the sibling.
        # api_key authenticates with the PRODUCER (distinct from your catalog
        # refresh token); on_progress reports download/index build progress
        # for the first (uncached) fetch of a feed's static dataset.
        # (p.fraction is None when the server doesn't announce a total.)
        transit = await client.get_transit_feed(
            "mdb-100",
            api_key="PRODUCER_API_KEY",
            on_progress=lambda p: print(p.phase, p.fraction),
        )

        # Picker-style helpers: stops in a zone, routes serving a stop.
        # stations_in collapses GTFS station hierarchies (platforms group
        # under their parent station, entrances are dropped) for clean UIs.
        home = Circle(latitude=45.52, longitude=-122.68, radius_m=800)
        stations = transit.stations_in(home)
        nearby_stops = transit.stops_in(home)
        routes = await transit.get_routes_serving(stations[0].stop_ids[0])

        # Scheduled arrivals merged with realtime (delays, cancellations,
        # new and replacement trips) when the feed publishes TripUpdates.
        # Pass several ArrivalsQuery objects to get several boards (each
        # with its own stops, route/headsign filters, and limit) from one
        # realtime fetch; the result has one list per query, in order.
        # Delayed trips stay listed until their prediction passes. Boards
        # are open-ended by default: each fills to its limit however far
        # ahead the next departures are (pass end= to bound the window).
        [arrivals] = await transit.get_arrivals(
            [ArrivalsQuery([nearby_stops[0].id], limit=2)]
        )
        for arrival in arrivals:
            # When it leaves, as the board orders it: predicted if known.
            when = arrival.effective_departure
            if arrival.canceled:  # shown, so riders see it; it won't run
                live = "cancelled"
            else:
                live = "live" if arrival.realtime else "scheduled"
            # .stop and .route are the whole static records: platform codes,
            # coordinates, route_type and route colours all come along.
            route = arrival.route.display_name if arrival.route else arrival.route_id
            print(f"{route} -> {arrival.headsign}: {when} ({live})")

        # Origin→destination: the next departures from stop A on trips that
        # later reach stop B, with the same realtime overlay. is_first/is_last
        # flag the first/last such departure of the service day. Batched
        # like get_arrivals: several stop pairs, one realtime fetch.
        [trips] = await transit.get_upcoming_trips(
            [TripQuery(nearby_stops[0].id, nearby_stops[1].id, limit=2)]
        )
        for trip in trips:
            name = trip.route.display_name if trip.route else trip.route_id
            # Cancelled journeys stay listed (and count toward limit).
            print(name, trip.scheduled_departure, trip.is_last, trip.canceled)

        vehicles = await transit.get_vehicles(zone=home)
        alerts = await transit.get_alerts()

        # GTFS-Flex on-demand service: the next windows a ride can be
        # requested in around home, and whether each can still be booked.
        for window in await transit.get_on_demand_windows(home, limit=3):
            booking = window.pickup_booking  # None: no rule, or not placeable
            bookable = booking.is_open(datetime.now(UTC)) if booking else None
            print(window.service.route_id, window.window_start, bookable)

        # GBFS bike/scooter share:
        bikes = await client.get_gbfs_feed("gbfs-300")
        info = await bikes.get_system_info()
        stations = await bikes.get_stations(zone=home)
        free_vehicles = await bikes.get_vehicles(zone=home)


asyncio.run(main())
```

### Direct URLs (no catalog account)

If you already know your feed URLs, you can skip the catalog — and the
refresh token — entirely. `get_transit_feed_from_urls` and
`get_gbfs_feed_from_url` return the exact same handle objects as the
catalog methods, so everything above works unchanged:

```python
import asyncio

from aiomobilitydatabase.feeds import ArrivalsQuery, MobilityFeedsClient


async def main() -> None:
    # No refresh token: only catalog operations need one.
    async with MobilityFeedsClient(cache_dir="/path/to/cache") as client:
        transit = await client.get_transit_feed_from_urls(
            "https://agency.example/gtfs.zip",
            trip_updates_urls=["https://agency.example/gtfs-rt/trip-updates.pb"],
            vehicle_positions_urls=["https://agency.example/gtfs-rt/positions.pb"],
            headers={"Authorization": "Bearer PRODUCER_TOKEN"},  # optional
        )
        [arrivals] = await transit.get_arrivals([ArrivalsQuery([transit.stops[0].id])])

        bikes = await client.get_gbfs_feed_from_url(
            "https://bikes.example/gbfs/gbfs.json"
        )
        stations = await bikes.get_stations()


asyncio.run(main())
```

Notes on direct mode:

- Catalog static datasets are served from the Mobility Database's own
  storage; direct mode fetches **your** URL, with the optional `headers`
  applied to the static download and every GTFS-RT/GBFS fetch the handle
  makes. Like any aiohttp request headers they follow redirects, to another
  origin too, except `Authorization`, `Cookie` and `Proxy-Authorization`,
  which go to the URL's own origin only -- also when a GBFS discovery
  document places an endpoint at another origin.
- RT URLs are declared per layer (`trip_updates_urls`,
  `vehicle_positions_urls`, `service_alerts_urls`), so each operation only
  fetches sources that can serve it. A combined feed listed under several
  layers is deduplicated and fetched once per operation; if you don't know
  a producer's layer split, pass the same URL to every layer.
- Dataset identity comes from the download's own strong `ETag` instead of
  catalog dataset IDs (a `HEAD` reporting the same one skips the
  download); a weak `ETag`, a `Last-Modified` (never exact) or none at all
  falls back to hashing the downloaded bytes, so `refresh_static()` still
  only rebuilds on real changes. Only a `200` or `203` is a dataset. The cache key is
  derived from the static URL (`url-<hash>`, exposed as
  `transit.static_feed_id` and accepted by `purge_cache()`), and
  `transit.static_dataset` is `None` (there is no catalog metadata).
- Accessing `client.catalog` (or any catalog-backed method) on a tokenless
  client raises `MobilityDatabaseError`.

### Public catalog (no account)

`client.public_catalog` finds GTFS, GTFS Realtime and GBFS feeds without a
refresh token, from the catalog's public export (`feeds_v2.csv`, regenerated
daily). It has the catalog client's lookups -- `get_gtfs_feeds`,
`get_gtfs_rt_feeds`, `get_gbfs_feeds` and `get_gtfs_feed`, `get_gtfs_rt_feed`,
`get_gbfs_feed` by id -- and answers with `PublicGtfsFeed`, `PublicGtfsRtFeed`
and `PublicGbfsFeed`: only the export's columns that mean what the API's
same-named fields mean, holding the API's values. GTFS: `id`, `provider`,
`feed_name`, `note`, `feed_contact_email`, `status`, `official`,
`source_info`, `redirects`, `bounding_box`; GTFS Realtime: the same without
`bounding_box`, with `entity_types` and `feed_references`; GBFS: `id`,
`provider`, `feed_contact_email`, `source_info`, `redirects`, `bounding_box`,
`bounding_box_generated_at`.

The export is production's, the only one kept current; with another
`base_url`, pass `public_catalog_url=` (an http(s) URL with a host, else
`ValueError` when the client is made). It is fetched like a GBFS
document: redirects followed, cached as its HTTP headers allow (an hour when
they declare no freshness: the export changes daily), parsed off the event
loop.

Filters are the API's, with these differences:

- **No location filters**; `get_gbfs_feeds` filters on each system's
  bounding box (the API has no such filter) and has no `system_id` or
  `version` filter.
- **Ordering**: by provider, then id, by code point; the API's GTFS list uses
  its database's collation and its GTFS Realtime and GBFS lists set no order,
  so a `limit`/`offset` page can hold different feeds. Within a feed, the
  export sorts `entity_types` and puts active `feed_references` first, where
  the API keeps its database's order.
- **Bounding filters** test each feed's bounding box, where the API's GTFS
  filter matches any of a feed's datasets, past ones included. Zero-extent
  boxes (a single-stop feed's, or a point or line query range) may differ
  too: the API's answer depends on its GEOS version.
- **Published feeds only**: the API's GBFS list doesn't filter on
  publication, and its get-by-id endpoints may return an unpublished feed to
  some accounts. Its GBFS list also applies `limit` to rows joined with each
  system's versions, so its pages can hold fewer feeds than `limit`.
- **Text filters**: `provider` and `producer_url` match as the API's `ILIKE`,
  comparing case with Python's `str.lower` where Postgres uses its locale's
  `lower()`. As in the API, only the GTFS Realtime list strips them (empty:
  no filter); the GTFS and GBFS lists take them as given, so `""` matches
  every value but a missing one -- and a value the export leaves empty is
  missing here, where the database may hold `""`.
- **Paging**: `limit` defaults to, and is at most, 2500 (GTFS), 1000 (GTFS
  Realtime) or 500 (GBFS); out of range, or a negative `offset`, raises
  `ValueError` where the API answers 422.

As in the API, `get_gbfs_feeds(limit=0)` returns every system (the GTFS lists
return none), and `get_gtfs_rt_feeds` leaves out a feed without entity types,
which `get_gtfs_rt_feed` still returns.

Errors are the feeds layer's: `SourceConnectionError` (with `.status`) when
the export can't be fetched, `FeedParseError` when it is no export -- or
carries no GBFS feeds at all, for a GBFS lookup (until mobility-feed-api's
GBFS export is deployed), since then no answer would be true. An id no feed
of the asked type has is `MobilityDatabaseNotFoundError`.

```python
import asyncio

from aiomobilitydatabase import BoundingFilterMethod
from aiomobilitydatabase.feeds import MobilityFeedsClient


async def main() -> None:
    async with MobilityFeedsClient() as client:
        systems = await client.public_catalog.get_gbfs_feeds(
            dataset_latitudes=(40.75, 40.76),
            dataset_longitudes=(-73.99, -73.98),
            bounding_filter_method=BoundingFilterMethod.PARTIALLY_ENCLOSED,
        )
        if systems and (url := systems[0].source_info.producer_url):
            bikes = await client.get_gbfs_feed_from_url(url)
            print((await bikes.get_system_info()).name)


asyncio.run(main())
```

## How it works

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
  because busier routes used up the limit. A `grace` window (default one hour)
  keeps a delayed trip listed past its scheduled time until its prediction
  passes, while a schedule-only departure still drops at its scheduled time.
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
  fetched once, and the runs it can move — the ones a TripUpdate addresses
  and the ones a detour rebuilds (on the `service_dates` it must name) —
  are read whole before the scan begins; every other row sorts at its
  scheduled time, so a board is final as soon as it is full inside the
  slice read so far, and the answer is exactly that of reading the whole
  window. Each slice looks back exactly as far as the feed's departures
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
  `grace`.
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
  the request headers its `Vary` names: a cookie the producer set since,
  or a changed session default header, means asking again (a `304` then
  makes it the answer for the new request); `Vary: *` is never stored, and
  a session with client middlewares can add headers no prediction sees, so
  for such a session every response with a `Vary` is revalidated. A redirected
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
  is read again, so endpoints the system moves are followed. Concurrent calls share one in-flight request per URL and
  request headers until it is sent (a cancelled caller cancels neither it
  nor the other waiters); a call arriving later waits for it and checks
  the store, so it never gets a response it may not reuse. Requests for
  one URL run one at a time, each checking the store first. A full response always replaces
  the stored one, as RFC 9111 requires — even an edge's older snapshot (by
  GTFS-RT header timestamp or GBFS `last_updated`). `rt_min_interval=` on
  `get_transit_feed*` is an opt-in request budget for producers that
  declare no freshness at all: it reuses a realtime parse younger than the
  interval, and never extends `no-cache`, `max-age=0`, an expired
  lifetime, `no-store` or a `Vary` mismatch.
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
- **frequencies.txt is materialized at build time**: headway-based trips
  (common for metro/BRT) expand into concrete repetitions under synthetic
  `{trip_id}#{start_secs}` ids, so every schedule query — arrivals,
  origin→destination, routes-serving — sees them as ordinary trips. Each
  repetition departs its first stop at its start, as `start_time` defines
  it. Service with `exact_times` 0 (or empty) "does not follow a fixed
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
  slot is deleted, not at all). A run's vehicle is the one naming
  its own start; a vehicle alone, with no update for its run, adds no
  run. A start in no slot, or on a day the trip does not run, names no
  run.
- **Schedule data means what GTFS says it means**: stop times are in
  agency.txt's `agency_timezone` (a catalog's zone is only a fallback for
  a dataset naming no usable one). A call timed by only its arrival or only
  its departure arrives and departs at that time. An origin→destination
  trip is offered only where the rider can board and alight, never from a
  call with no pickup or to one with no drop-off. Headsign filters and
  `get_headsigns_serving()` use the headsign shown at the stop: its
  `stop_headsign` where set, else the trip's. A stop under a parent station
  takes the station's `stop_timezone`, and its `wheelchair_boarding` when
  its own is 0 or empty. `stations_in()` groups stops by `parent_station`
  alone: two stops that only share a name stay apart.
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
  message's when it sends none.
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
- **Numbers are ASCII-strict, and strictness follows the field's role**: a
  GTFS number must be plain ASCII digits, so a Unicode decimal (`٨`), a sign
  prefix, or Python's `1_0` underscore grouping is never quietly reinterpreted
  as a plausible value. A malformed **structural** cell — `stop_times` times,
  `stop_sequence`, `headway_secs`, `exception_type`, calendar weekday flags —
  fails the build, because a wrong departure time or a wrong call order is
  worse than no feed at all. So does a trip repeating a `stop_sequence`
  (fixed or GTFS-Flex calls alike), which GTFS requires to increase along
  the trip, and a trip in `trips.txt` named like one of a frequency trip's
  `{trip_id}#{start_secs}` repetitions. A malformed **descriptive** cell
  still degrades to `None`.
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
  trip's start is its first departure -- and none if none parses. A
  replacement stop without `travel_time_to_stop` is left out rather than
  given an interpolated time. Rebuilt journeys, like every realtime-only
  trip's, are neither `is_first` nor `is_last`.
- **Schedule only, never the network**: `get_scheduled_departures()` is the
  schedule-only twin of `get_arrivals()` — same `ArrivalsQuery` batch, same
  window rules, no realtime and no grace. It makes no network request, so a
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
  means the document left the field out. An
  alert has `applies_to(station_id=..., region_id=...)` (no stations or
  regions listed: the whole system) and `is_active(at)`, shaped like a
  GTFS-RT alert's.
- **Static metadata accessors**: `transit.agencies`, `transit.feed_info`
  (publisher, version, validity dates — useful for staleness checks), and
  `get_headsigns_serving()` alongside the stop/route helpers.
- **GTFS-Flex records**: `transit.flex_locations` (zones from
  `locations.geojson`, each a `FlexLocation` of `FlexPolygon`s in
  `(latitude, longitude)`, holes kept), `transit.location_groups` (stop
  groups with their `stop_ids`), and `transit.booking_rules` (every
  `booking_rules.txt` column; `BookingType` for `booking_type`). A Feature
  without an id, or with a geometry that is not a well-formed Polygon or
  MultiPolygon (a position past ±90/±180 as written counts, as for stops), is
  skipped whole -- including a polygon that is not valid as
  GTFS-Flex requires (OGC Simple Features 6.1.11): a ring crossing itself or
  another, a hole outside its exterior or overlapping another hole, or holes
  touching the exterior and each other so as to cut the zone in two. A
  `locations.geojson` that is not a GeoJSON FeatureCollection fails the
  build.
- **On-demand service in a zone**: `locations_in(zone)` picks the Flex zones
  a `Circle` overlaps (its centre inside one, or the zone's edge within the
  radius; GeoJSON edges are straight lines in longitude and latitude, scaled
  to metres around the circle), and `await get_on_demand_services(zone,
  route_ids=...)` lists every `OnDemandService` serving it: a call at a zone
  it overlaps, at a stop group with a stop in it, or at a stop in it served
  within a window. Each carries its trip, route, `service_id`, its
  `start_pickup_drop_off_window`/`end_pickup_drop_off_window` as
  `timedelta` offsets into the service day (None where unknown, never "no
  limit"), `exact_times` (True on a plain trip or an `exact_times=1`
  repetition; False on a headway-based one, whose windows are approximate;
  None when frequencies.txt's value is unparseable, or for a frequencies.txt
  trip with no timed call to repeat from, kept as one trip, its windows
  unknown),
  pickup/drop-off types, and
  each id it names beside its record
  (an id whose record the feed lacks keeps the id, with None for the
  record). Schedule only, no network. Meant for circles of up to a few
  hundred kilometres that do not reach a pole, like `stops_in`.
- **On-demand windows on dates, with booking**: `await
  get_on_demand_windows(zone, start=..., end=..., limit=...,
  route_ids=...)` places each of those calls on every GTFS service date its
  trip runs, as an `OnDemandWindow` (`window_start`/`window_end` instants,
  measured from noon minus 12 hours like every GTFS time), where the window
  overlaps `[start, end]` -- one under way at `start` counts. Same time
  rules as `get_scheduled_departures()`: open-ended by default, an
  open-ended query needs a `limit`; sorted by window start. A call whose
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
  counts a period from its start up to, not including, its end. Text
  fields pick English (`en-US` counts), else a translation without a
  language, else the first; an unset cause, effect or severity is the
  spec's UNKNOWN default.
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
- **GBFS exposes what the documents carry**: the full station surface
  (`is_installed` alongside `is_renting`/`is_returning` — a station removed
  from the street is not "operational"; disabled counts, address, region,
  virtual-station flag), vehicle docking and fuel state (a vehicle docked
  at a station need not report a position: its coordinates are `None`, and
  a zone places it at its station), and a
  `GbfsSystemInfo` with the operator's contact, licensing, and terms URLs.
  A flag (`is_renting`, `is_installed`, ...) is JSON `true`/`false`, or
  `1`/`0`; any other value is `None` (unknown), never `True`.
  `last_reported` is exposed on both stations and vehicles so you can tell
  fresh data from stale, and is parsed from either GBFS 2.x POSIX seconds or
  3.0 RFC 3339 (whose offset is required: without one, a timestamp is
  `None`). Plus `rental_uris` deep links and TTL-based document caching.
- **`cache_dir` strongly recommended**: the static index is cached on disk
  keyed by feed, validated against the dataset ID, so restarts are instant and
  rebuilds only happen when the agency publishes a new dataset
  (`await transit.refresh_static()` — call it daily; it swaps in the new index
  only after it's built, so lookups never see a half-built database, and it is
  safe to call while queries are in flight: the swap waits for in-flight reads
  to finish, and two overlapping refreshes run back to back rather than
  double-building). A corrupt or unreadable cache is treated as a cache miss
  and rebuilt rather than raising: as a cached index is opened, SQLite checks
  every page (`PRAGMA quick_check`) and its schema is compared with the
  library's, so one damaged page anywhere is a miss. That check reads pages,
  not the values in them; the stops, routes, agencies, feed info and Flex
  records a handle holds are read as it opens, so a damaged value among them
  (one that no longer decodes, say) is a miss too. Damage met later by a
  query (such a value elsewhere, or a file changed after it was opened) is
  `FeedParseError`; `purge_cache()` rebuilds it. Without a `cache_dir` the
  index is built in memory on every startup.
- **Pull, not push**: `TransitFeedHandle`/`GbfsFeedHandle` return snapshots on
  demand — there's no built-in polling loop or scheduler. Bring your own (e.g.
  Home Assistant's `DataUpdateCoordinator`).
- **`purge_cache()`** deletes a feed's cached static data (or all feeds' when
  called with no argument) — call it on cleanup/removal of a configured feed.
  A `feed_id` that is not a bare child name of the cache directory raises
  `ValueError` instead of deleting anything, so an absolute path, a `..`
  component, a symlinked entry, or a degenerate `""`/`"."` cannot take out
  every feed's cache. Purging a feed with no cache directory is a no-op, so
  repeated calls are idempotent.
  `transit.close()` releases a handle's SQLite connection — call it when you
  are done with a handle; the client's `close()` does not do it for you. It
  is safe with queries in flight, cancelled ones included: a read already
  running on a worker thread finishes first, and any read asked for after
  `close()` raises `sqlite3.ProgrammingError`.
- **Producer authentication**: pass `api_key=` to `get_transit_feed()`; it is
  applied per the catalog's `authentication_type` (query parameter or header) —
  distinct from the refresh token used to authenticate with the catalog itself.
  The one key goes to every GTFS-RT feed the catalog links to the handle and
  marks as needing authentication, at each feed's own origin -- which can be
  another vendor's than the agency's that issued the key, as the catalog
  lists them. A redirect never carries a header key to another origin: from
  the first redirect that leaves the feed's origin on, it is left off, along
  with credentials in the URL. (A session carrying credentials of its own,
  which couldn't be left off, is refused when the handle is made; see below.)
- **Zones are circles** (matching Home Assistant zone entities); GBFS vehicle
  filtering happens client-side because GBFS feeds are full-system dumps by
  design, with no server-side geo-query.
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

## Error handling

All errors derive from `MobilityDatabaseError`. The catalog and feeds layers
each define their own subtree beneath it, so you can catch broadly
(`MobilityDatabaseError`) or narrowly per layer:

| Exception | Layer | Meaning |
| --- | --- | --- |
| `MobilityDatabaseConnectionError` | catalog | Network failure, timeout, or invalid response body |
| `MobilityDatabaseAuthenticationError` | catalog | Invalid refresh token, or unauthorized after a token refresh |
| `MobilityDatabaseNotFoundError` | catalog | Resource not found (404); from `public_catalog`, no feed of the asked type has the id |
| `MobilityDatabaseRateLimitError` | catalog | Rate limited (429) |
| `MobilityDatabaseApiError` | catalog | Any other 4xx/5xx (carries `.status` and `.body`) |
| `MobilityFeedsError` | feeds | Base class for all feeds errors (subclasses `MobilityDatabaseError`) |
| `SourceConnectionError` | feeds | Producer/GBFS endpoint or public catalog export unreachable or errored (`.status` when HTTP, `.url`) |
| `SourceAuthenticationError` | feeds | Producer rejected the feed's `api_key` |
| `FeedParseError` | feeds | An unreadable public catalog export (or one without GBFS feeds, for a GBFS lookup), undecodable protobuf (a string field that isn't UTF-8 included), malformed GBFS JSON or envelope, unreadable GTFS zip, a GTFS row with fewer fields than its header (or a filled one past it), a trip repeating a `stop_sequence`, a cached static index a query finds damaged, or a malformed scalar in a structural GTFS column (stop coordinates included, as is one outside WGS84's ±90/±180 as written -- `90.000000000000001` is past the pole, though its nearest double is 90) |
| `StaticDataUnavailableError` | feeds | Feed has no usable hosted static dataset (or, rarely and passingly, concurrent builds of another dataset kept replacing its index: retry later) |

The GBFS and GTFS-RT parse paths are **total** with respect to this table:
any producer document, however malformed, either returns a typed result or
raises one of the exceptions above — never a bare `KeyError`, `TypeError`,
`ValueError` or `OverflowError` from inside the library. So is the catalog
client: a `200` or `203` whose body isn't the documented JSON -- including a
value of the wrong JSON type, which is refused rather than converted -- is a
`MobilityDatabaseConnectionError`. The deliberate exceptions are caller
mistakes rather than feed problems, and raise builtins: `purge_cache()`
raises `ValueError` for a `feed_id` it will not accept (see above), and a
catalog method raises `ValueError` for an id of `""`, `"."` or `".."`, which
no URL can carry as one path segment (`TypeError` for an id that isn't a
`str`), or for a query value or `license_url` holding a lone surrogate (no
text a URL can carry), a float filter that is NaN or infinite, a `datetime`
filter without a timezone (RFC 3339 requires an offset; a naive time names
no instant), or a list item holding the comma the API separates items with.
A query
value of another type than the method takes (`bytes`, say, which would have
filtered on `"b'...'"`) is a `TypeError`. Both are raised before any request
is made. A closed injected session is a `RuntimeError`.
`get_matching_licenses()` raises `TypeError` for a `license_url` that isn't a
`str`. `MobilityDatabaseClient(...)` raises `TypeError` for a refresh token that isn't
a `str`, and `ValueError` for an empty one; a `request_timeout` that isn't a
finite positive number (`TypeError` if it is no number at all); a `base_url` that isn't https (plain http only on loopback:
bearer tokens travel over TLS, RFC 6750) or holds credentials, a query or a
fragment; or an injected session with an `auth`, an `Authorization`, `Cookie`
or `Proxy-Authorization` default header, or a cookie set without a domain
(`ClientSession(cookies=...)`) -- any of which would ride on every request,
to every origin -- a `base_url`, or a default header outside the allowlist
(token names, visible-ASCII values).

Exception messages are written by the library alone: never a response body,
a URL's credentials or query, or another library's error text (any of which
can echo a token). A response's status and body are attributes
(`MobilityDatabaseApiError.status`/`.body`, and on
`MobilityDatabaseAuthenticationError` when the API answered) -- yours to log.

So does a feeds handle factory, for a caller input outside its allowlist:
`headers=` names must be tokens and their values visible ASCII, as must the
`api_key`; credentials in a URL you pass must be ones Basic auth can send
(Latin-1 without a control character, and no colon in the user-id), and an
`Authorization` header can't go beside them (a password alone counts).
An injected session may carry no credential -- no `auth`, no
`Authorization`, `Cookie` or `Proxy-Authorization` default, no cookie set
without a domain (`ClientSession(cookies=...)`) -- since it would
ride on every request, to every origin (pass credentials per request instead,
in `headers=`).

Exception messages are written by the library alone: never a URL, a response
body, or another library's error text, any of which can carry a credential.
`SourceConnectionError` and `FeedParseError` carry the URL asked for on
`.url` (without credentials, query or fragment), and the HTTP status on
`.status`. Every redirect is followed by the library, each target checked
like the first URL (a `Location` with a scheme of its own is taken as
written, RFC 3986 section 5.2.2, so `http:///x` names no host rather than
the current one); a hop to another origin sheds the request's credentials.
(Messages from a static build may quote the dataset's own cells: published
feed data, not anything sent or received over HTTP.)

Note the two independent auth flows: a `MobilityDatabaseAuthenticationError`
means your **catalog refresh token** is invalid; a `SourceAuthenticationError`
means the **producer** rejected the feed-specific `api_key` you passed to
`get_transit_feed()`. They fail independently and are never confused for one
another.

## Session injection

With an externally managed session (e.g. Home Assistant's shared session), the
client never closes it. One shared session serves both catalog requests and
feeds fetches (GTFS-RT polls, GBFS documents, dataset zip downloads) when
passed to `MobilityFeedsClient`:

```python
import asyncio

import aiohttp

from aiomobilitydatabase import MobilityDatabaseClient


async def main() -> None:
    async with aiohttp.ClientSession() as session:
        client = MobilityDatabaseClient("YOUR_REFRESH_TOKEN", session)
        try:
            metadata = await client.get_metadata()
        finally:
            await client.close()  # session remains open; you own it


asyncio.run(main())
```

## Testing methodology

The suite combines example-based, property-based, and conformance testing:

- **Example-based tests** cover the catalog's endpoint methods and the feeds
  layer's client/transit/GBFS/static-index modules against a real
  `aiohttp.test_utils.TestServer` running on loopback (`tests/mock_server.py`)
  — scripted per-`(method, path)` responses, with every request recorded for
  assertions on headers, query params, and bodies. This replaces
  [aioresponses](https://github.com/pnuckowski/aioresponses), which cannot
  construct mocked responses under aiohttp >=3.14.
- **Property-based tests** (`tests/feeds/test_properties.py`, via
  [Hypothesis](https://hypothesis.readthedocs.io/)) target the modules where
  correctness is a matter of an invariant holding across a wide input space
  rather than a handful of hand-picked cases:
  - the static-index date/time math (GTFS elapsed-seconds-since-service-day
    arithmetic against a naive oracle, calendar/calendar_dates service-id
    resolution, DST-transition handling) — this is where the original
    hardcoded `±1 day` scan-window bug was found;
  - frequencies.txt materialization (arithmetic-progression oracles,
    descriptor carry-through), GTFS-RT delay propagation (an independent
    piecewise oracle over generated StopTimeUpdate sets, run against the pure
    resolver at volume), and `start_date`/`start_time` instance matching over
    windows containing two service-day instances of the same trip;
  - the circular-zone geometry (`in_circle`'s bbox prefilter is checked
    against the exact great-circle distance at generated boundary points);
  - GBFS field parsing (`_localized`, `_version_key`, station/vehicle merging)
    and GTFS-RT protobuf parsing, both checked for **totality** — every
    generated input must produce a typed result or a documented
    `MobilityFeedsError` subclass, never an unhandled exception;
  - the batched arrivals contract: that batching is pure query factorization
    (`get_arrivals([q1, q2])` equals the two single-query calls), that a batch
    costs exactly one realtime fetch however many queries it carries, that
    route and headsign filters apply before the limit, and that every returned
    row's effective departure is still ahead of `now`;
  - the origin→destination query against an oracle built from the stored
    stop-call table: the self-join's direction rule (no return-trip rows) and
    the earliest-destination-call rule for loop trips, neither of which any
    test asserted before;
  - window monotonicity — widening the window yields a prefix and widening
    `grace` yields a superset — which guards the scan-window regression class
    directly, without a hand-built oracle;
  - open-ended equals bounded: for every dated query, `end=None, limit=k`
    returns exactly the first `k` rows of the same query bounded beyond the
    end of service, read as a plain scan of the whole window — including
    with realtime delays, runs predicted hours early, garbage times,
    detours with several (or empty) modifications, dated and date-less
    cancellations, feed timestamps behind, ahead of or far from the query,
    and batches whose queries settle at different horizons;
  - GTFS-Flex: zone validity and circle overlap against exact references
    (rectangles, convex half-planes, holes, great-circle distance), Flex rows
    changing no fixed-route answer, every call serving a zone found and
    nothing else, dated on-demand windows against a brute-force calendar
    oracle across DST changes (so open-ended equals bounded there too), and
    booking deadlines against an independent count of service days;
  - the cache as a round trip: a built index and the same index reopened from
    disk answer every query identically, including the stored timezone, and
    `purge_cache` removes exactly the named feed and nothing else for any
    generated `feed_id`;
  - error-contract fuzzing for malformed GTFS zips, RT payloads, and GBFS
    documents (garbage bytes, wrong types, out-of-range values) — the
    contract under test is "raises `FeedParseError`/`SourceConnectionError`",
    not "does anything in particular with the garbage."

  Hypothesis is a `dev` dependency and part of the default suite (no separate
  opt-in marker); `.hypothesis/` (its example database) is gitignored.
- **Conformance tests** (`tests/feeds/test_sample_feed.py`) run the index
  against Google's canonical GTFS sample feed — the feed the rest of the GTFS
  ecosystem validates against — with hand-computed expected schedules,
  frequency repetitions, and calendar exceptions pinned from the raw CSVs.

## Development

```bash
uv sync --dev
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run mypy src
```

## License

[Apache-2.0](LICENSE)
