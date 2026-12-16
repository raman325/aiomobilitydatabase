# Catalog client

How to use the catalog client: its endpoints, filters, and the feed models they return.

Every catalog endpoint has a method, its filters as keyword arguments. Per
GTFS feed there is the dataset list, availability checks, the Seal of
Reliability with each criterion's state (`get_gtfs_feed_reliability()`),
each dataset's service coverage (`get_gtfs_feed_continuous_coverage()`), and
validation report history (`get_gtfs_feed_validation_reports()`, whose
`severities` filter narrows each report's notices).

List filters follow the library's one filter rule, stated in
[How it works](behavior.md) and on `aiomobilitydatabase.feeds.ArrivalsQuery`:
`None` is no filter, and an empty list matches nothing. An empty
`entity_types` (`get_gtfs_rt_feeds`) returns `[]`, and an empty `statuses`,
`data_types`, `features`, `license_ids` or `license_tags` (`search_feeds`)
returns a `SearchResults` with a total of 0 and no results, both without a
request -- where the API reads an empty list as no filter. The other
arguments are still checked, so a bad value beside an empty filter raises:
a wrong type `TypeError`, an unencodable value (a list item holding a comma,
a lone surrogate) `ValueError`, and a `limit` or `offset` out of the API's
bounds -- `limit` from 0 to 1000 (`get_gtfs_rt_feeds`) or 3500
(`search_feeds`), `offset` from 0 -- `ValueError`, as
`public_catalog.get_gtfs_rt_feeds()` raises it (with no empty filter, the
request is sent and the API answers 422: `MobilityDatabaseApiError`).
`severities` narrows each report's notices rather than the reports, so an
empty one still requests the reports (with no severity filter) and returns them with no notices and the API's counts.
`dataset_latitudes` and `dataset_longitudes` are coordinate ranges, not
lists to match, and `get_gtfs_feeds_in`/`get_gbfs_feeds_in` take no list
filter.

A `GtfsFeed` and a search result carry the feed's Seal of Reliability in
brief (`reliability_seal`) and whether it is `seasonal`;
`search_feeds(has_seal=True)` filters on the seal. As in the API, a
`GbfsFeed` is a `BasicFeed`: it has no status, official flag, name, note or
related links.

`get_gtfs_feeds_in(zone)` and `get_gbfs_feeds_in(zone)` take a `Circle`
(`from aiomobilitydatabase import Circle`; the same class as
`aiomobilitydatabase.feeds.Circle`) and return the
feeds whose bounding box meets it: tested exactly against the circle, so a
box that only meets the circle's bounding boxes is out, and one holding the
whole circle is in. Nearest first, by the great-circle distance from the
centre to the box (0 when the centre is inside it), then by id. A feed with
no bounding box, or an incomplete one, is in no zone; a circle that holds no
point gives `[]` without a request. The GTFS one asks `get_gtfs_feeds` about
each of `zone.bounding_boxes()` with `partially_enclosed`, and with
`completely_enclosed` for the box's latitudes around the globe and for its
longitudes pole to pole (so a box of zero width or height is found too,
on the API's GEOS 3.11 and 3.14 alike -- unless it reaches past a pole
along a meridian or past 180 degrees along a parallel: that one lies in
none of those bands, so the API returns it only where its GEOS finds a flat
box crossing the query box), reading every page (2500 feeds each); the
GBFS list has no bounding filter,
so the GBFS one reads every system (500 a page, on to an empty page) and
tests each box itself. Requests go one at a time. A box is the catalog's:
its longitudes run east from its minimum to its maximum, so a feed across
the antimeridian, stored spanning nearly every longitude, meets every
circle in its latitudes but the narrow gap between its ends.
