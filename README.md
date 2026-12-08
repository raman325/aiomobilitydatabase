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
[direct-URL methods](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/feeds.md#direct-urls-no-catalog-account) and its
[`public_catalog`](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/public-catalog.md) work without one.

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

More on the catalog client and its feed models:
[docs/catalog.md](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/catalog.md).

## Quick start — feeds

`MobilityFeedsClient` turns a feed into a handle that fetches and caches the
data itself: schedules merged with realtime, vehicles, alerts, GTFS-Flex, and
GBFS stations and vehicles. Neither call below needs an account. GTFS needs
the `feeds` extra.

```python
import asyncio

from aiomobilitydatabase.feeds import ArrivalsQuery, Circle, MobilityFeedsClient


async def main() -> None:
    async with MobilityFeedsClient(cache_dir="/path/to/cache") as client:
        home = Circle(latitude=45.52, longitude=-122.68, radius_m=800)

        # A transit feed from the public catalog: schedule plus whatever
        # realtime is reachable.
        transit = await client.public_catalog.get_transit_feed(
            "mdb-247", skip_failed_realtime=True
        )
        try:
            # The nearest station, whole: all its platforms, not only
            # those inside the zone.
            nearest = transit.stations_near(home, limit=1)[0]
            station = transit.stations_by_id[nearest.station.id]
            [arrivals] = await transit.get_arrivals(
                [ArrivalsQuery(station.stop_ids, limit=3)]
            )
            for arrival in arrivals:
                live = "live" if arrival.realtime else "scheduled"
                print(
                    arrival.route_id,
                    arrival.headsign,
                    arrival.effective_departure,
                    live,
                )
        finally:
            transit.close()

        # A bike share system from its GBFS URL.
        bikes = await client.get_gbfs_feed_from_url(
            "https://gbfs.example.com/gbfs.json"
        )
        for bike_station in await bikes.get_stations(zone=home):
            print(bike_station.name, bike_station.bikes_available)


asyncio.run(main())
```

## Documentation

- [Feeds: transit and GBFS](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/feeds.md): the full tour, catalog feed IDs, and direct URLs.
- [Public catalog](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/public-catalog.md): finding feeds and building transit handles without an account.
- [Catalog client](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/catalog.md): querying the catalog and its feed models.
- [How it works](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/behavior.md): caching, freshness, time windows, realtime matching, and what is left out.
- [Error handling](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/errors.md).
- [Session injection](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/sessions.md).
- [Testing methodology](https://github.com/raman325/aiomobilitydatabase/blob/main/docs/testing.md).

## Development

```bash
uv sync --dev
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run mypy src
```

## License

[Apache-2.0](https://github.com/raman325/aiomobilitydatabase/blob/main/LICENSE)
