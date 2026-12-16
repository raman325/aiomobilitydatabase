"""FreshnessCache.remaining/stored/seed/discard: what the export cache builds on."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from email.utils import format_datetime

import pytest

from aiomobilitydatabase.feeds._freshness import FreshnessCache, Response, Validators

URL = "https://example.com/feeds_v2.csv"
NOW = datetime(2026, 12, 5, 12, tzinfo=UTC)
DATE = format_datetime(NOW, usegmt=True)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Script:
    """A fetch answering with the scripted responses in order, recording validators."""

    def __init__(self, *responses: Response[str]) -> None:
        self.responses = list(responses)
        self.validators: list[Validators | None] = []

    async def __call__(self, *, validators: Validators | None) -> Response[str]:
        self.validators.append(validators)
        return self.responses.pop(0)


def _ok(value: str, *, max_age: int = 60, etag: str = '"e1"') -> Response[str]:
    fields = {
        "etag": (etag,),
        "cache-control": (f"max-age={max_age}",),
        "date": (DATE,),
    }
    return Response(value, fields, requested_at=NOW, received_at=NOW, url=URL)


def _not_modified(*, max_age: int = 60, etag: str = '"e1"') -> Response[str]:
    fields = {
        "etag": (etag,),
        "cache-control": (f"max-age={max_age}",),
        "date": (DATE,),
    }
    return Response(None, fields, requested_at=NOW, received_at=NOW, url=URL)


async def test_remaining_counts_down_and_stops_at_zero() -> None:
    clock = Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    assert cache.remaining(URL) is None
    await cache.get(URL, Script(_ok("v1")))
    assert cache.remaining(URL) == 60
    clock.now += 20
    assert cache.remaining(URL) == 40
    clock.now += 70
    assert cache.remaining(URL) == 0


async def test_stored_reports_the_stored_response() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert cache.stored(URL) is None
    await cache.get(URL, Script(_ok("v1")))
    stored = cache.stored(URL)
    assert stored is not None
    assert stored.value == "v1"
    assert stored.fields["etag"] == ('"e1"',)
    assert stored.url == URL
    assert stored.redirected is False


async def test_stored_fields_cannot_change_the_stored_response() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    # A fetch may hand over its field values as lists.
    fields = {"etag": ['"e1"'], "cache-control": ["max-age=60"], "date": [DATE]}
    response = Response("v1", fields, requested_at=NOW, received_at=NOW, url=URL)
    await cache.get(URL, Script(response))
    stored = cache.stored(URL)
    assert stored is not None
    assert stored.fields["etag"] == ('"e1"',)
    with pytest.raises(TypeError):
        stored.fields["etag"] = ('"e2"',)  # type: ignore[index]
    fields["etag"].append('"e2"')
    again = cache.stored(URL)
    assert again is not None
    assert again.fields["etag"] == ('"e1"',)


async def test_a_seeded_entry_is_revalidated_with_its_validators() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert cache.seed(URL, "from disk", {"etag": ('"e1"',), "date": (DATE,)}, URL)
    fetch = Script(_not_modified())
    assert await cache.get(URL, fetch) == "from disk"
    (validators,) = fetch.validators
    assert validators is not None
    assert validators.etag == '"e1"'
    assert cache.remaining(URL) == 60


@pytest.mark.parametrize(
    "fields",
    [
        # No Date: dated now, so an hour of max-age would still be fresh.
        {"etag": ('"e1"',), "cache-control": ("max-age=3600",)},
        # Dated, with a max-age beyond any time since DATE.
        {"etag": ('"e1"',), "cache-control": ("max-age=2147483648",), "date": (DATE,)},
    ],
    ids=["undated", "longest-max-age"],
)
async def test_a_seeded_entry_is_stale_whatever_its_fields_say(
    fields: dict[str, tuple[str, ...]],
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert cache.seed(URL, "from disk", fields, URL)
    assert cache.remaining(URL) == 0
    fetch = Script(_not_modified())
    await cache.get(URL, fetch)
    assert fetch.validators != [None]


async def test_a_seeded_entry_whose_validator_no_longer_matches_is_replaced() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    cache.seed(URL, "from disk", {"etag": ('"e0"',), "date": (DATE,)}, URL)
    assert await cache.get(URL, Script(_ok("v1"))) == "v1"


async def test_a_seeded_weak_etag_is_not_selected_by_a_strong_one() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    cache.seed(URL, "from disk", {"etag": ('W/"e1"',), "date": (DATE,)}, URL)
    fetch = Script(_not_modified(), _ok("v1"))
    assert await cache.get(URL, fetch) == "v1"
    first, second = fetch.validators
    assert first is not None
    assert first.etag == 'W/"e1"'
    assert second is None


async def test_a_seeded_last_modified_is_read_as_an_http_date() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    fields = {
        "etag": ('"e1"',),
        "last-modified": ("Thu Dec  3 12:00:00 2026",),  # asctime
    }
    cache.seed(URL, "from disk", fields, URL)
    fetch = Script(_not_modified())
    await cache.get(URL, fetch)
    (validators,) = fetch.validators
    assert validators is not None
    # Sent as IMF-fixdate, the form a 304's Last-Modified is compared in.
    assert validators.last_modified == "Thu, 03 Dec 2026 12:00:00 GMT"


async def test_a_seeded_last_modified_that_isnt_a_date_is_never_sent() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    fields = {"etag": ('"e1"',), "last-modified": ("yesterday",)}
    cache.seed(URL, "from disk", fields, URL)
    fetch = Script(_not_modified())
    await cache.get(URL, fetch)
    (validators,) = fetch.validators
    assert validators is not None
    assert validators.last_modified is None


async def test_seed_reads_field_names_in_any_case_and_keeps_its_own_copy() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    fields = {"ETag": ['"e1"']}
    assert cache.seed(URL, "from disk", fields, URL)
    fields["ETag"][0] = '"e2"'
    stored = cache.stored(URL)
    assert stored is not None
    assert stored.fields["etag"] == ('"e1"',)
    fetch = Script(_not_modified())
    await cache.get(URL, fetch)
    (validators,) = fetch.validators
    assert validators is not None
    assert validators.etag == '"e1"'


@pytest.mark.parametrize(
    "fields",
    [
        {"etag": ('"e1"',), "cache-control": ("no-store",)},
        {"etag": ('"e1"',), "vary": ("*",)},
    ],
    ids=["no-store", "vary-star"],
)
async def test_seed_refuses_a_response_no_cache_may_store(
    fields: dict[str, tuple[str, ...]],
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert not cache.seed(URL, "from disk", fields, URL)
    assert cache.stored(URL) is None


async def test_seed_never_replaces_a_stored_response() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    await cache.get(URL, Script(_ok("v1")))
    assert not cache.seed(URL, "from disk", {"etag": ('"e0"',)}, URL)
    stored = cache.stored(URL)
    assert stored is not None
    assert stored.value == "v1"


async def test_discard_forgets_the_entry_and_its_validators() -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    await cache.get(URL, Script(_ok("v1", max_age=0)))
    cache.discard(URL)
    assert cache.stored(URL) is None
    fetch = Script(_ok("v2"))
    assert await cache.get(URL, fetch) == "v2"
    assert fetch.validators == [None]
    cache.discard("https://example.com/never-stored")  # no error


async def test_discard_if_stale_drops_only_the_stale_stored_value() -> None:
    clock = Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    assert await cache.discard_if_stale(URL, "v1") is False  # nothing stored
    value = await cache.get(URL, Script(_ok("v1")))
    assert await cache.discard_if_stale(URL, value) is False  # still fresh
    clock.now += 61
    assert await cache.discard_if_stale(URL, "another value") is False
    # Equal, but not the stored object: some other parse, not this entry's.
    equal = "".join(["v", "1"])
    assert equal == value
    assert equal is not value
    assert await cache.discard_if_stale(URL, equal) is False
    assert await cache.discard_if_stale(URL, value) is True
    assert cache.stored(URL) is None


async def test_discard_if_stale_waits_for_a_revalidation_in_flight() -> None:
    clock = Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    value = await cache.get(URL, Script(_ok("v1")))
    clock.now += 61
    sent, answer = asyncio.Event(), asyncio.Event()

    async def revalidate(*, validators: Validators | None) -> Response[str]:
        assert validators is not None
        sent.set()
        await answer.wait()
        return _not_modified()

    revalidating = asyncio.create_task(cache.get(URL, revalidate))
    await sent.wait()
    discarding = asyncio.create_task(cache.discard_if_stale(URL, value))
    await asyncio.sleep(0)  # one loop pass: it runs up to the key's lock
    assert not discarding.done()
    answer.set()
    assert await revalidating == "v1"
    # The 304 made the entry fresh while the discard waited: it stays.
    assert await discarding is False
    assert cache.remaining(URL) == 60


def _no_store(value: str | None) -> Response[str]:
    fields = {"etag": ('"e1"',), "cache-control": ("no-store",), "date": (DATE,)}
    return Response(value, fields, requested_at=NOW, received_at=NOW, url=URL)


@pytest.mark.parametrize("answer", [None, "v2"], ids=["304", "200"])
async def test_a_no_store_answer_never_drops_a_copy_seeded_while_it_was_out(
    answer: str | None,
) -> None:
    """A no-store answer ends the stored response its request was made
    against, and only that one: a copy discarded and seeded in its place
    while the request was out is another response, which it says nothing
    about."""
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert cache.seed(URL, "old", {"etag": ('"e1"',), "date": (DATE,)}, URL)

    async def replace_meanwhile(*, validators: Validators | None) -> Response[str]:
        assert validators is not None
        cache.discard(URL)
        assert cache.seed(URL, "newer", {"etag": ('"e2"',), "date": (DATE,)}, URL)
        return _no_store(answer)

    assert await cache.get(URL, replace_meanwhile) == (answer or "old")
    stored = cache.stored(URL)
    assert stored is not None
    assert stored.value == "newer"


@pytest.mark.parametrize("answer", [None, "v2"], ids=["304", "200"])
async def test_a_no_store_answer_drops_the_response_it_was_asked_against(
    answer: str | None,
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert cache.seed(URL, "old", {"etag": ('"e1"',), "date": (DATE,)}, URL)
    assert await cache.get(URL, Script(_no_store(answer))) == (answer or "old")
    assert cache.stored(URL) is None


async def test_urls_naming_one_resource_share_one_entry() -> None:
    """The fragment is no part of the resource (RFC 9110 section 7.1), and
    credentials go as a header field: one entry, asked for once."""
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    fetch = Script(_ok("v1"))
    assert await cache.get(URL + "#a", fetch) == "v1"
    assert await cache.get(URL + "#b", fetch) == "v1"
    with_credentials = URL.replace("https://", "https://u:p@") + "#c"
    assert await cache.get(with_credentials, fetch) == "v1"
    assert fetch.validators == [None]  # one request
    assert cache.remaining(URL) == 60
    stored = cache.stored(URL + "#z")
    assert stored is not None
    assert stored.value == "v1"
    cache.discard(URL + "#y")
    assert cache.stored(URL) is None


@pytest.mark.parametrize("key", ["u", "/feeds_v2.csv", "http://["])
async def test_a_key_that_is_no_absolute_url_is_its_own(key: str) -> None:
    cache: FreshnessCache[str] = FreshnessCache(Clock())
    assert await cache.get(key, Script(_ok("v1"))) == "v1"
    stored = cache.stored(key)
    assert stored is not None
    assert stored.value == "v1"
    assert cache.stored(key + "#x") is None
