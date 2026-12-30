# Public catalog (no account)

Finding GTFS, GTFS Realtime and GBFS feeds, and building transit handles, from the public export without a catalog account.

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
`bounding_box_generated_at`. One field is the export's own:
`PublicGtfsFeed.latest_url` is its `urls.latest`, the catalog's hosted copy
of the feed's latest dataset (None when the export gives none). The API has
no field meaning that -- its `hosted_url` names one dataset -- and a feed
without one can't be opened with `get_transit_feed`.

`get_transit_feed(feed_id, *, api_key=None, on_progress=None,
rt_min_interval=timedelta(0), skip_failed_realtime=False)` builds a
`TransitFeedHandle` from the export, without an account: the token-free
counterpart of `MobilityFeedsClient.get_transit_feed`. A GTFS Realtime id
stands for the first static feed it references, first in the export's
`feed_references` order: for a realtime feed referencing several, that can
differ from the catalog API's order (see Ordering below). The handle
fetches every live realtime feed that references the static feed (status unset or `active`, not redirected to a replacement; see [How it works](behavior.md)), in the export's row order (which breaks
ties between equally explicit trip updates), placing `api_key` as each
one's `authentication_type` says. The schedule is the catalog's hosted copy
of the latest dataset (the export's `urls.latest`). The export records no
dataset ids, so the dataset is identified as for a direct URL (a strong
ETag, else a sha256), cached under the catalog feed id, and
`static_dataset` is `None`. `refresh_static()` revalidates that hosted
copy alone; `refresh_static(check_listing=True)` re-reads the export's
listing first, raising `MobilityDatabaseNotFoundError`,
`WrongFeedTypeError` or `StaticDataUnavailableError` when the feed is no
longer listed, is listed as another kind of feed, or has no hosted copy,
and following a hosted copy listed at a new `urls.latest`.

`get_gtfs_feeds_in(zone)` and `get_gbfs_feeds_in(zone)` return the feeds
whose bounding box meets a `Circle`, nearest first, then by id: the catalog
client's methods of the same names (see [Catalog client](catalog.md)),
testing the export's boxes the same way, so both give the same answer for
the same data, except where the differences below apply (unpublished GBFS
systems), and for a box of zero width or height that reaches past a pole
or past 180 degrees, which the public catalog always finds and the API
client may not (see [Catalog client](catalog.md)). A feed without a bounding box is
in no zone. As
`get_gbfs_feeds`, `get_gbfs_feeds_in` raises `PublicCatalogParseError` when
the export carries no GBFS feeds at all.

`get_gtfs_feed_gtfs_rt_feeds(feed_id)` lists the realtime feeds whose
`feed_references` name a GTFS feed, in the export's row order, each once:
the API method of the same name, and like it unfiltered (deprecated and
redirected feeds included; `get_transit_feed` leaves those out). An id no
GTFS feed has raises `MobilityDatabaseNotFoundError`.

The export is production's, the only one kept current; with another
`base_url`, pass `public_catalog_url=` (an http(s) URL with a host, else
`ValueError` when the client is made). It is fetched like a GBFS
document: redirects followed, cached as its HTTP headers allow (an hour when
they declare no freshness: the export changes daily), parsed off the event
loop.

Without a `cache_dir`, the parsed export is held with the stored response
for as long as the client lives (the client's `close()` releases it): once
stale it is revalidated with a conditional request, and a `304` reuses the
parse. An export whose response carries no validator can't be revalidated,
so it is dropped when its freshness ends and the next lookup downloads it
in full. With a `cache_dir`, the export's bytes and the header fields that
revalidate it are kept in `<cache_dir>/.public-catalog/`, and the parse is
released when its freshness ends: this client, or any client after a
restart, revalidates with a conditional request (a copy is never used
unrevalidated), and a `304` reads the copy back instead of downloading the
export again. The copy is best effort, and is kept only for a response
that can be revalidated (one with a validator, storable, not reached
through a redirect); a damaged or unreadable copy is ignored and the export
fetched whole. `purge_cache()` deletes it, and a download already under
way then writes no copy; `purge_cache(feed_id)` never touches it. A copy is
named by its URL, so one for a `public_catalog_url` you no longer use stays
until `purge_cache()`. One timing costs a download it could have saved,
never a stale answer: a lookup started right after the client's `close()`,
while an older lookup's request is still in flight, makes that older
lookup remove the copy, so the next start downloads the export in full.

Filters are the API's, with these differences:

- **No location filters**; `get_gbfs_feeds` filters on each system's
  bounding box (the API has no such filter) and has no `system_id` or
  `version` filter.
- **Ordering**: by provider, then id, by code point; the API's GTFS and GBFS
  lists sort by provider, then id, in its database's collation, and its GTFS
  Realtime list sets no order, so a `limit`/`offset` page can hold different
  feeds. Within a feed, the
  export sorts `entity_types` and puts active `feed_references` first, where
  the API keeps its database's order.
- **Bounding filters** test each feed's bounding box, where the API's GTFS
  filter matches any of a feed's datasets, past ones included. Zero-extent
  boxes (a single-stop feed's, or a point or line query range) may differ
  too: the API's answer depends on its GEOS version.
- **Published feeds only**: the API's GBFS list doesn't filter on
  publication, and its get-by-id endpoints may return an unpublished feed to
  some accounts. Its GBFS list counts feeds per page since mobility-feed-api
  v1.16.16; before, it applied `limit` to rows joined with each system's
  versions, so a page could hold fewer feeds than `limit`.
- **Text filters**: `provider` and `producer_url` match as the API's `ILIKE`,
  comparing case with Python's `str.lower` where Postgres uses its locale's
  `lower()`. As in the API, only the GTFS Realtime list strips them (empty:
  no filter); the GTFS and GBFS lists take them as given, so `""` matches
  every value but a missing one -- and a value the export leaves empty is
  missing here, where the database may hold `""`.
- **Paging**: `limit` defaults to, and is at most, 2500 (GTFS), 1000 (GTFS
  Realtime) or 500 (GBFS); out of range, or a negative `offset`, raises
  `ValueError` where the API answers 422.
- **Empty list filters**: an empty `entity_types` matches no feed, as on
  the catalog client (the library's filter rule; see
  [How it works](behavior.md) and `ArrivalsQuery`), where the API reads it
  as no filter: `[]`, without reading the export. `None` is no filter. The
  other arguments are checked first, so a `limit` out of range still
  raises.

As in the API, `get_gbfs_feeds(limit=0)` returns every system (the GTFS lists
return none), and `get_gtfs_rt_feeds` leaves out a feed without entity types,
which `get_gtfs_rt_feed` still returns.

Errors are [the feeds layer's](errors.md): `SourceConnectionError` (with `.status`) when
the export can't be fetched, `SourceAuthenticationError` when its host
refuses the request (401/403), `PublicCatalogParseError` (a
`FeedParseError`) when it is no export, when it was released while being
read, or when it carries no GBFS feeds at all, for a GBFS lookup (until
mobility-feed-api's GBFS export is deployed), since then no answer would be
true. An id no feed
of the asked type has is `MobilityDatabaseNotFoundError`. `get_transit_feed`
also raises `WrongFeedTypeError` (a `ValueError`) for a GBFS id, and `StaticDataUnavailableError` when
the static feed has no hosted dataset (no `latest_url`) or a realtime feed references none, or
first references a GTFS Realtime or GBFS feed rather than a GTFS one; a first
reference to a feed the export lacks is `MobilityDatabaseNotFoundError`.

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
