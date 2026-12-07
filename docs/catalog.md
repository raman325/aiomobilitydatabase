# Catalog client

How to use the catalog client: its endpoints, filters, and the feed models they return.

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

`get_gtfs_feeds_in(zone)` and `get_gbfs_feeds_in(zone)` take a `Circle`
(`from aiomobilitydatabase import Circle`; the same class as
`aiomobilitydatabase.feeds.Circle`) and return the
feeds whose bounding box meets it: tested exactly against the circle, so a
box that only meets the circle's bounding boxes is out, and one holding the
whole circle is in. Nearest first, by the great-circle distance from the
centre to the box (0 when the centre is inside it), then by id. A feed with
no bounding box, or an incomplete one, is in no zone; a circle that holds no
point gives `[]` without a request. The GTFS one asks `get_gtfs_feeds` about
each of `zone.bounding_boxes()` with both `bounding_filter_method` values,
reading every page (2500 feeds each); the GBFS list has no bounding filter,
so the GBFS one reads every system (500 a page, on to an empty page) and
tests each box itself. Requests go one at a time. A box is the catalog's:
its longitudes run east from its minimum to its maximum, so a feed across
the antimeridian, stored spanning nearly every longitude, meets every
circle in its latitudes but the narrow gap between its ends.
