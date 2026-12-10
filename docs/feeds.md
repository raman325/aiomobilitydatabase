# Feeds: transit and GBFS

The `feeds` layer: turning a catalog feed ID or a plain feed URL into a handle for schedules, realtime, vehicles, alerts and GBFS data.

A transit handle can also be built from the [public catalog](public-catalog.md) without an account.

## Example

`MobilityFeedsClient` resolves a feed ID (GTFS, GTFS-RT, or GBFS) into a handle
that fetches and caches the actual data. GBFS needs no extra; GTFS and GTFS-RT
(`get_transit_feed*`) require `pip install aiomobilitydatabase[feeds]`.

```python
import asyncio
from datetime import UTC, datetime

from aiomobilitydatabase.feeds import (
    AlertsQuery,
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
            "mdb-247",
            api_key="PRODUCER_API_KEY",
            on_progress=lambda p: print(p.phase, p.fraction),
        )

        # Picker-style helpers: stops in a zone, routes serving a station.
        # stations_in collapses GTFS station hierarchies (platforms group
        # under their parent station, entrances are dropped) for clean UIs.
        home = Circle(latitude=45.52, longitude=-122.68, radius_m=800)
        stations = transit.stations_in(home)
        nearby_stops = transit.stops_in(home)
        routes = await transit.get_routes_serving_stops(stations[0].stop_ids)
        headsigns = await transit.get_headsigns_serving_stops(
            stations[0].stop_ids, route_ids=[route.id for route in routes[:1]]
        )
        # stations_in keeps the platforms inside the zone; the whole station,
        # every platform, is stations_by_id[station.id].
        whole = transit.stations_by_id[stations[0].id]
        # The 25 stations nearest a point, however far, nearest first (no
        # radius; synchronous: cheap near the stops, as it reads only those
        # around the point, but far from every stop it reads them all).
        nearest = transit.stations_nearest(45.52, -122.68, limit=25)
        for item in nearest:
            print(item.station.name, item.stop_id, round(item.distance_m))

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
        # Several boards' alerts from one fetch, one list per query.
        station_alerts, route_alerts = await transit.get_board_alerts(
            [AlertsQuery(stations[0].stop_ids), AlertsQuery(route_ids=["10"])]
        )

        # GTFS-Flex on-demand service: the next windows a ride can be
        # requested in around home (pickups only), and whether each can
        # still be booked.
        windows = await transit.get_on_demand_windows(home, limit=3, pickup=True)
        for window in windows:
            booking = window.pickup_booking  # None: no rule, or not placeable
            bookable = booking.is_open(datetime.now(UTC)) if booking else None
            print(window.service.route_id, window.window_start, bookable)

        # GBFS bike/scooter share:
        bikes = await client.get_gbfs_feed("gbfs-300")
        info = await bikes.get_system_info()
        stations = await bikes.get_stations(zone=home)
        free_vehicles = await bikes.get_vehicles(zone=home)

        # The client's close() leaves transit handles open: close each one.
        transit.close()


asyncio.run(main())
```

## Direct URLs (no catalog account)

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
        transit.close()  # the client's close() leaves it open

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
  makes. They follow redirects, to another origin too, except
  `Authorization`, `Cookie` and `Proxy-Authorization`, which go to the
  URL's own origin only -- also when a GBFS discovery document places an
  endpoint at another origin.
- Credentials in a GBFS discovery URL (`https://user:pw@host/gbfs.json`)
  go, as Basic auth, to the discovery document and to every file at the
  same origin (the whole origin, as an `Authorization` header you pass
  is), never to a file at another; they count as yours
  (`credentials_sent`) wherever they went. A file URL the discovery
  document lists with credentials of its own is fetched with those
  instead, in place of the discovery URL's or your `Authorization`
  header. So the order is: the file's own credentials, else the ones
  carried from the discovery URL, else none.
- RT URLs are declared per layer (`trip_updates_urls`,
  `vehicle_positions_urls`, `service_alerts_urls`), so each operation only
  fetches sources that can serve it. A combined feed listed under several
  layers is deduplicated and fetched once per operation; if you don't know
  a producer's layer split, pass the same URL to every layer.
- Dataset identity comes from the download's own strong `ETag` instead of
  catalog dataset IDs (a `HEAD` reporting the same one skips the
  download); a weak `ETag`, a `Last-Modified` (never exact) or none at all
  falls back to hashing the downloaded bytes, so `refresh_static()` still
  only rebuilds on real changes. Whatever validators the dataset's
  response carried are kept (with a `cache_dir`, in
  `static.validators.json` beside the index), and the next open over the
  cache, or the next `refresh_static()`, asks with them: a `304` that
  identifies the kept copy opens it with nothing downloaded. That is
  revalidation of the copy you hold, not identification -- only a strong
  `ETag` or the bytes' hash names a dataset (see
  [How it works](behavior.md) for when a full download still happens).
  Only a `200` or `203` is a dataset; a `401` or `403` to the download is a
  `SourceAuthenticationError` (the `HEAD` ignores its status: a refused
  `HEAD` only means no `ETag`, and the GET then raises). The cache key is
  derived from the static URL (`url-<hash>`, exposed as
  `transit.static_feed_id` and accepted by `purge_cache()`), and
  `transit.static_dataset` is `None` (there is no catalog metadata).
- Accessing `client.catalog` (or any catalog-backed method) on a tokenless
  client raises `MobilityDatabaseError`.
- `feed_url_problem(url)` runs the check every feed URL passes before a
  request (an http(s) URL that parses, with a host, and credentials Basic
  auth can carry) and returns why it would be refused, or None: for
  validating a URL in a config flow before making a handle. The reason
  never contains the URL. It, `takes_api_key`, `is_live`,
  `group_stations`, `great_circle_m` and `in_circle` work without the
  `feeds` extra.
- `is_live(feed)` says whether the catalog still maintains a feed: its
  `status` unset or `active` and no redirect to a replacement (see
  [How it works](behavior.md)), for any catalog or public catalog feed
  record: `get_feeds()`' and `get_feed()`'s `Feed` and `BasicFeed`
  included (a `BasicFeed`, like a GBFS record, has no status, so only a
  redirect counts).
- `group_stations(stops, parents=None)` groups boarding stops into
  `StationGroup`s by the rule `stations_in()` uses (see
  [How it works](behavior.md)), for stops you hold yourself (also
  importable from `aiomobilitydatabase.feeds.transit`).
