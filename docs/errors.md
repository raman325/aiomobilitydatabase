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
| `SourceAuthenticationError` | feeds | Producer answered 401/403 (`.status`, `.url`; `.credentials_sent` is True when the rejected request carried your `api_key`, `headers` or URL credentials) |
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
raises `ValueError` for a `feed_id` it will not accept (see [How it works](behavior.md)), and a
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
`SourceConnectionError`, `SourceAuthenticationError` and `FeedParseError`
carry the URL asked for on `.url` (without credentials, query or fragment),
and the first two the HTTP status on `.status`.
`SourceAuthenticationError.credentials_sent` is whether the request the
producer rejected carried your credentials -- the `api_key`, any `headers=`
(the library can't tell which are credentials), or credentials in a URL you
passed -- rather than a redirect having left them behind (see below); it is
what `skip_failed_realtime` decides by (see [How it works](behavior.md)). Every redirect is followed by the library, each target checked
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
