# Testing methodology

What each kind of test in the suite pins down.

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
  - frequencies.txt repetition (arithmetic-progression oracles,
    descriptor carry-through, and a differential check: every query on a
    random feed answers as the same feed with each repetition written out
    as a plain trip, on-demand calls and dated windows included), GTFS-RT
    delay propagation (an independent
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

## Library internals in consumers' tests

Consumers sometimes patch the library's internals in their own tests.
None of these are API, and each can change in any release; as of 0.11.0:

- `feeds.static_index.StaticIndex.build(zip_path, db_target, dataset_id,
  timezone_name, progress=None, *, cancelled=None)` runs on a worker
  thread, in one step with the snapshot read. A replacement must accept
  and pass on keyword arguments (`**kwargs`), and should call
  `cancelled()` if it blocks.
- A cached static index's HTTP validators are kept beside it in
  `static.validators.json`, not in the index. An index copied into a
  cache directory without that file has nothing to revalidate with: its
  next GET is unconditional, never answered by a `304`.
- The public export's cache holds a private wrapper, not
  `feeds._catalog_csv.CatalogRows`. Script the export instead: serve a
  CSV from your test server and pass its URL as `public_catalog_url=`
  (`tests/feeds/public_catalog_data.py` shows the columns).
- `feeds._freshness.FreshnessCache(clock=...)` takes its monotonic clock as its first
  argument; the default is `time.monotonic`.
- A call cancelled after its blocking step returned disposes of what that
  step made (an index, a download) on the running loop's default executor
  (`loop.run_in_executor(None, ...)`), and waits for it before the cancel
  goes through; `close()` closes an index a read still holds on that
  executor too. A test that replaces the default executor, or counts its
  work, sees these; loop shutdown (`shutdown_default_executor`) waits for
  them. Only with no running loop, or its executor already shut down, is
  a thread of its own used (`aiomobilitydatabase-discard`,
  `aiomobilitydatabase-index-close`).
- `PublicCatalog._schedule(delay, callback)` is how the export's expiry
  timer is scheduled (`loop.call_later`); the library's own tests replace
  it to run timers by hand.
