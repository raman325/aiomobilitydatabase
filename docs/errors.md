# Error handling

The exception hierarchy of the catalog and feeds layers, and what each error means.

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
| `SourceAuthenticationError` | feeds | A producer, GBFS endpoint or the public catalog export's host answered 401/403 -- to a realtime fetch, a static download (open or `refresh_static()`), a GBFS document or the export (`.status`, `.url`; `.credentials_sent` is True when the rejected request carried your `api_key`, `headers` or credentials in a URL you passed). Not a `SourceConnectionError` |
| `FeedParseError` | feeds | An unreadable public catalog export (the subclass below), undecodable protobuf (a string field that isn't UTF-8 included), malformed GBFS JSON or envelope, unreadable GTFS zip, a GTFS row with fewer fields than its header (or a filled one past it), a trip repeating a `stop_sequence`, a cached static index a query finds damaged, or a malformed scalar in a structural GTFS column (stop coordinates included, as is one outside WGS84's ±90/±180 as written -- `90.000000000000001` is past the pole, though its nearest double is 90) |
| `PublicCatalogParseError` | feeds | A `FeedParseError` for the public catalog export (`.url` is the export's): it is no export, it was released while being read (a race with its expiry, three times over), or, for a GBFS lookup, it carries no GBFS feeds at all. It passes |
| `StaticDataUnavailableError` | feeds | Feed has no usable hosted static dataset; from the catalog or the public catalog this lasts until the catalog changes (retry daily, not on the next poll) |
| `StaticDataInterruptedError` | feeds | A `StaticDataUnavailableError` that passes: the static index build was interrupted (its cache purged by any client in the process), or concurrent builds of another dataset kept replacing its index. Retry |
| `FeedClosedError` | feeds | A transit query (each `get_*` method) on a handle after `close()`: on entry, or at the next index read or realtime request of one already running. Also a `sqlite3.ProgrammingError`, with the closed connection's message, so code catching that keeps working; being a `MobilityFeedsError`, it is caught by `except MobilityFeedsError` and `except MobilityDatabaseError` too, so code that handles a closed handle apart from other library errors catches `sqlite3.ProgrammingError` (or `FeedClosedError`) first. Lasts: the handle stays closed; make a new one |
| `WrongFeedTypeError` | feeds | A GBFS feed id given to a transit factory (`get_transit_feed`, `public_catalog.get_transit_feed`), or a public-catalog handle's feed id listed as GBFS or GTFS Realtime at a `refresh_static(check_listing=True)`; also a `ValueError` |

**Lasting or passing.** From the catalog and the public catalog,
`MobilityDatabaseNotFoundError` and `StaticDataUnavailableError` last until
the catalog changes (from `refresh_static(check_listing=True)` too, as does
its `WrongFeedTypeError`); `StaticDataInterruptedError` (catch it first: it is a
`StaticDataUnavailableError`) and `MobilityDatabaseRateLimitError` pass,
as does `PublicCatalogParseError` (catch it before `FeedParseError`: an
export that can't be read says nothing about the feed, and MobilityData
republishes it), where a `FeedParseError` for a feed's own data lasts
until the producer publishes a readable one. A
`SourceConnectionError` for an unreachable or failing source passes; one
refusing a URL before any request -- a malformed `urls.latest`,
`hosted_url` or producer URL, or an `api_key_parameter_name` no key can go
under -- lasts until the catalog changes. One refusing a malformed GBFS
URL before any request lasts too, until the source that gave it changes:
the catalog, or the feed's discovery document (`gbfs.json`). One refusing
a URL you passed before any request -- `get_gbfs_feed_from_url`'s, or
`get_transit_feed_from_urls`' static or realtime URLs (an `ftp://` URL,
say) -- lasts until you change the URL. A `SourceAuthenticationError`
with `credentials_sent` True lasts until your credentials change; with
`credentials_sent` False, until the source changes its access rule (or you
give credentials it accepts).

**Cache I/O is raised as it is.** With a `cache_dir`, a filesystem or SQLite
failure the library can't treat as a cache miss -- a directory it can't
create or write, a full disk -- raises `OSError` or `sqlite3.Error`
unwrapped, from a handle factory, `refresh_static()` or `purge_cache()`. A
query (each `get_*` method) after `close()` raises `FeedClosedError` (see
the table), never the connection's bare error. A damaged cached
index is a miss and is rebuilt; damage a query meets later is
`FeedParseError`. The public export's disk copy and a static index's kept
HTTP validators are best effort: failing to write them raises nothing.

The GBFS and GTFS-RT parse paths are **total** with respect to this table:
any producer document, however malformed, either returns a typed result or
raises one of the exceptions above — never a bare `KeyError`, `TypeError`,
`ValueError` or `OverflowError` from inside the library. So is the catalog
client: a `200` or `203` whose body isn't the documented JSON -- including a
value of the wrong JSON type, which is refused rather than converted -- is a
`MobilityDatabaseConnectionError`. The deliberate exceptions are caller
mistakes rather than feed problems, and raise builtins: `purge_cache()`
raises `ValueError` for a `feed_id` it will not accept (see [How it works](behavior.md));
`ServiceAlert.is_active(at)`, `GbfsAlert.is_active(at)` and
`GbfsVehicle.is_available(at)` raise `ValueError` for a naive `at` (no
timezone: it names no instant), as the transit queries do for a naive
`start` or `end`; and a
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
to every origin -- `trust_env=True` (aiohttp would send a `.netrc` login as
the credentials of every request), a `base_url`, or a default header
outside the allowlist (token names, visible-ASCII values).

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
Credentials in a URL taken from data -- a GBFS file URL a discovery
document lists, a catalog URL, a redirect's `Location` -- name the
credentials for that resource: they go as Basic auth in place of a carried
`Authorization` header (yours, or the one a GBFS discovery URL's
credentials are carried in to the files at its origin), which then doesn't
count as sent. An `api_key` the catalog places in
an `Authorization` header is the exception: beside a producer URL with
credentials, neither is sent, and the fetch raises `SourceConnectionError`.
An injected session may carry no credential -- no `auth`, no
`Authorization`, `Cookie` or `Proxy-Authorization` default, no cookie set
without a domain (`ClientSession(cookies=...)`) -- since it would
ride on every request, to every origin (pass credentials per request instead,
in `headers=`). Nor may it set `trust_env=True`: aiohttp would then send a
`.netrc` entry's login as the `Authorization` of every request to its host,
added where the request carries none and in place of one it carries
(aiohttp has no per-request way to turn that off). Proxies taken from the
environment go with it.

Exception messages are written by the library alone: never a URL, a response
body, or another library's error text, any of which can carry a credential.
`SourceConnectionError`, `SourceAuthenticationError` and `FeedParseError`
carry the URL asked for on `.url` (without credentials, query or fragment),
and the first two the HTTP status on `.status`.
`SourceAuthenticationError.credentials_sent` is whether the request the
producer rejected carried your credentials -- the `api_key`, any `headers=`
(the library can't tell which are credentials), or credentials in a URL you
passed (a GBFS discovery URL's also when carried to a file at its origin;
not credentials in a URL taken from the catalog's, the export's or a
producer's data, such as a `hosted_url` or a GBFS endpoint URL) -- rather than a
redirect having left them behind (see below); it is
what `skip_failed_realtime` decides by (see [How it works](behavior.md)). Every redirect is followed by the library, each target checked
like the first URL (a `Location` with a scheme of its own is taken as
written, RFC 3986 section 5.2.2, so `http:///x` names no host rather than
the current one); a hop to another origin sheds the request's credentials,
and credentials in a `Location` (at its origin) replace a carried
`Authorization` header.
(Messages from a static build may quote the dataset's own cells: published
feed data, not anything sent or received over HTTP.)

Note the two independent auth flows: a `MobilityDatabaseAuthenticationError`
means your **catalog refresh token** is invalid; a `SourceAuthenticationError`
means a **producer** refused a request -- a realtime fetch, a static
download, a GBFS document or the public export -- whether or not it carried
the `api_key`, `headers` or URL credentials you gave (`credentials_sent`
says which). They fail independently and are never confused for one
another.
