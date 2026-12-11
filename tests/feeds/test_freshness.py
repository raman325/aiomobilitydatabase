"""RFC 9111 freshness parsing and the shared producer-response cache."""

import asyncio
import locale
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime, parsedate_to_datetime
from http import HTTPStatus
from zoneinfo import ZoneInfo

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from hypothesis import event, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    precondition,
    rule,
)
from multidict import CIMultiDict
from yarl import URL

from aiomobilitydatabase.feeds import _freshness as freshness_module
from aiomobilitydatabase.feeds._freshness import (
    Freshness,
    FreshnessCache,
    Hop,
    Response,
    Validators,
    freshness_of,
    header_fields,
)
from aiomobilitydatabase.feeds._redirects import get_withholding

T0 = datetime(2026, 7, 30, 12, 0, tzinfo=UTC)


def _fresh(headers: dict[str, str], *, delay: float = 0.0) -> Freshness:
    return freshness_of(
        header_fields(headers),
        requested_at=T0,
        received_at=T0 + timedelta(seconds=delay),
    )


def _validators(headers: dict[str, str]) -> Validators | None:
    """A response's validators, as the cache reads them: pinned at receipt."""
    return Validators.from_fields(
        freshness_module._received(header_fields(headers), T0)
    )


def _http(when: datetime) -> str:
    return format_datetime(when, usegmt=True)


# Last-Modified values must be HTTP-dates to validate anything.
MON = _http(T0 - timedelta(days=3))
TUE = _http(T0 - timedelta(days=2))
THU = _http(T0)
SUN = _http(T0 - timedelta(days=4))


# -- freshness_from_headers: examples -------------------------------------------


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        ({}, Freshness(lifetime=None)),
        ({"Cache-Control": "max-age=30"}, Freshness(lifetime=30.0)),
        ({"cache-control": "public, MAX-AGE=30"}, Freshness(lifetime=30.0)),
        ({"Cache-Control": 'max-age="30"'}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=0"}, Freshness(lifetime=0.0)),
        ({"Cache-Control": "no-cache, max-age=30"}, Freshness(lifetime=0.0)),
        # A qualified no-cache only bars passing its fields on (RFC 9111
        # 5.2.2.4); this cache never passes stored fields on at all.
        ({"Cache-Control": 'no-cache="Set-Cookie"'}, Freshness(lifetime=None)),
        (
            {"Cache-Control": 'max-age=600, no-cache="Set-Cookie, ETag"'},
            Freshness(lifetime=600.0),
        ),
        ({"Cache-Control": "max-age=600, no-cache=Set-Cookie"}, Freshness(600.0)),
        (
            {"Cache-Control": 'max-age=600, no-cache="Set-Cookie", no-cache'},
            Freshness(lifetime=0.0),
        ),
        (
            {"Cache-Control": "no-store, max-age=30"},
            Freshness(lifetime=None, storable=False),
        ),
        # Invalid or repeated max-age: stale, never a guess.
        ({"Cache-Control": "max-age=abc"}, Freshness(lifetime=0.0)),
        ({"Cache-Control": "max-age=-5"}, Freshness(lifetime=0.0)),
        ({"Cache-Control": "max-age"}, Freshness(lifetime=0.0)),
        ({"Cache-Control": "max-age=30, max-age=60"}, Freshness(lifetime=0.0)),
        # max-age wins over Expires.
        (
            {"Cache-Control": "max-age=30", "Expires": _http(T0 + timedelta(hours=1))},
            Freshness(lifetime=30.0),
        ),
        # Expires against Date, then against receipt when Date is absent.
        (
            {
                "Expires": _http(T0 + timedelta(seconds=90)),
                "Date": _http(T0 - timedelta(seconds=10)),
            },
            Freshness(lifetime=90.0),  # 100s lifetime minus 10s apparent age
        ),
        ({"Expires": _http(T0 + timedelta(seconds=45))}, Freshness(lifetime=45.0)),
        ({"Expires": "0"}, Freshness(lifetime=0.0)),
        # A numeric zone isn't an HTTP-date (RFC 9110 section 5.6.7): an
        # invalid Expires means already expired (RFC 9111 section 5.3).
        (
            {"Expires": _http(T0 + timedelta(seconds=45)).replace("GMT", "-0000")},
            Freshness(lifetime=0.0),
        ),
        ({"Expires": _http(T0 - timedelta(hours=1))}, Freshness(lifetime=0.0)),
        # Age reduces the remaining lifetime; an invalid Age is ignored
        # (RFC 9111 section 5.1: a cache SHOULD ignore it -- age_value 0).
        ({"Cache-Control": "max-age=30", "Age": "12"}, Freshness(lifetime=18.0)),
        ({"Cache-Control": "max-age=30", "Age": "40"}, Freshness(lifetime=0.0)),
        ({"Cache-Control": "max-age=30", "Age": "soon"}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=30", "Age": ""}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=30", "Age": '"5"'}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=30", "Age": "\xa05"}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=30", "Age": "\u0665"}, Freshness(lifetime=30.0)),
        ({"Cache-Control": "max-age=30", "Age": "-1"}, Freshness(lifetime=30.0)),
        # A quoted-pair in a quoted max-age is just the character it escapes.
        ({"Cache-Control": 'max-age="6\\0"'}, Freshness(lifetime=60.0)),
        # Vary: * never matches a request, so it is never stored.
        ({"Cache-Control": "max-age=60", "Vary": "*"}, Freshness(None, storable=False)),
        (
            {"Cache-Control": "max-age=60", "Vary": "Accept, *"},
            Freshness(None, storable=False),
        ),
        ({"Cache-Control": "max-age=60", "Vary": "Accept"}, Freshness(60.0)),
        ({"Cache-Control": 'max-age="\u0666\u0660\u0660"'}, Freshness(lifetime=0.0)),
    ],
)
def test_freshness_examples(headers: dict[str, str], expected: Freshness) -> None:
    assert _fresh(headers) == expected


def test_response_delay_is_counted_once() -> None:
    """max-age=30 with headers 4s after the request: RFC 9111 has it fresh
    until receipt + 30 - 4, which is request + 30 -- the lifetime is
    counted from the request, so the delay must not come off twice.
    """
    assert _fresh({"Cache-Control": "max-age=30"}, delay=4.0) == Freshness(30.0)
    assert _fresh({"Cache-Control": "max-age=30", "Age": "12"}, delay=4.0) == (
        Freshness(18.0)
    )
    # No Date: the receipt time stands in for it (RFC 9110), and the initial
    # age still applies -- 4s short of Expires, never past it.
    expires = {"Expires": _http(T0 + timedelta(seconds=45))}
    assert _fresh(expires, delay=4.0) == Freshness(41.0)


def test_repeated_cache_control_fields_merge() -> None:
    class TwoFields(dict[str, str]):
        def items(self):  # type: ignore[override]
            return [("Cache-Control", "max-age=30"), ("cache-control", "no-cache")]

    assert _fresh(TwoFields()) == Freshness(lifetime=0.0)


@pytest.mark.parametrize(
    "etag", ["*", '"a", "b"', "bare", 'W/"x" junk', 'w/"x"', '\xa0"v1"', '"v1"\u2028']
)
def test_an_etag_that_isnt_one_entity_tag_validates_nothing(etag: str) -> None:
    """``*`` or a list would change what If-None-Match means."""
    assert _validators({"ETag": etag}) is None
    assert _validators({"ETag": etag, "Last-Modified": MON}) == (
        Validators(etag=None, last_modified=MON)
    )


def test_a_non_ascii_etag_is_still_one_entity_tag() -> None:
    """obs-text is allowed in an entity-tag; it arrives decoded."""
    assert _validators({"ETag": '"€1"'}) == Validators('"€1"', None)


def test_a_last_modified_that_isnt_an_http_date_validates_nothing() -> None:
    assert _validators({"Last-Modified": "garbage"}) is None
    assert _validators({"ETag": '"1"', "Last-Modified": "Mon"}) == (
        Validators('"1"', None)
    )


@pytest.mark.parametrize(
    "expires",
    [
        "Thu, 30 Jul 2026 13:00:00 +0000",  # numeric zone
        "Thu, 30 Jul 2026 13:00:00 UTC",  # not GMT
        "30 Jul 2026 13:00:00 GMT",  # no weekday
        "Thu, 3 Jul 2026 13:00:00 GMT",  # one-digit day
        "Thu, 30 Jul 2026 13:00 GMT",  # no seconds
        "Wed, 30 Jul 2026 13:00:00 GMT",  # wrong weekday
        "Thu, 31 Feb 2026 13:00:00 GMT",  # the right shape, no such day
        "Thu, \u0663\u0660 Jul 2026 13:00:00 GMT",  # Arabic-Indic digits
        "Thu, 30 Jul \uff12\uff10\uff12\uff16 13:00:00 GMT",  # full-width digits
        "\xa0Thu, 30 Jul 2026 13:00:00 GMT",  # not optional whitespace
        "Thu, 30 Jul 2026 12:00:60 GMT",  # :60 that isn't a leap second
        "Thu, 30 Jul 2026 23:58:60 GMT",
        "Thu, 30 Jul 2026 1\u0663:00:00 GMT",  # an Arabic-Indic digit in the time
        "Thursday, \u0663\u0660-Jul-26 13:00:00 GMT",  # RFC 850, other digits
        "Thu Jul 30 13:00:00 \uff12\uff10\uff12\uff16",  # asctime, full-width year
        "Thu, 30-Jul-26 13:00:00 GMT",  # RFC 850 needs the long day name
        "Thursdayx, 30-Jul-26 13:00:00 GMT",
        "Thursday, 31-Feb-26 13:00:00 GMT",  # RFC 850, in no century
        "Thu Jul 2 13:00:00 2026",  # asctime pads a one-digit day with a space
    ],
)
def test_an_expires_that_isnt_an_http_date_is_already_expired(expires: str) -> None:
    """RFC 9111 section 5.3: a cache MUST treat invalid date formats as in
    the past -- not as whatever a lenient parser makes of them.
    """
    assert _fresh({"Date": _http(T0), "Expires": expires}) == Freshness(0.0)


@pytest.mark.parametrize(
    "expires",
    [
        "Thu, 30 Jul 2026 13:00:00 GMT",  # IMF-fixdate
        "Thursday, 30-Jul-26 13:00:00 GMT",  # RFC 850
        "Thu Jul 30 13:00:00 2026",  # asctime
    ],
)
def test_every_http_date_form_is_read(expires: str) -> None:
    assert _fresh({"Date": _http(T0), "Expires": expires}) == Freshness(3600.0)
    padded = f" {expires}\t"  # optional whitespace is space and tab
    assert _fresh({"Date": _http(T0), "Expires": padded}) == Freshness(3600.0)
    # RFC 9111 section 4.2: a cache recipient SHOULD match case-insensitively.
    for cased in (expires.lower(), expires.upper()):
        assert _fresh({"Date": _http(T0), "Expires": cased}) == Freshness(3600.0)


def test_freshness_of_reads_dates_as_the_cache_pins_them() -> None:
    """With no Date, the recorded Date is the receipt time at HTTP-date
    resolution (whole seconds), exactly as the cache stores it: received
    half a second past the second, half a second of age counts.
    """
    received = T0 + timedelta(milliseconds=500)
    fields = header_fields({"Cache-Control": "max-age=60"})
    assert freshness_module.freshness_of(
        fields, requested_at=received, received_at=received
    ) == Freshness(59.5)


def test_a_leap_second_counts_as_the_second_before_it() -> None:
    """RFC 9110 allows 23:59:60; datetime can't hold it, so arithmetic
    counts it as 23:59:59 (the POSIX convention).
    """
    assert freshness_module._http_date("Sat, 31 Dec 2016 23:59:60 GMT") == datetime(
        2016, 12, 31, 23, 59, 59, tzinfo=UTC
    )


@pytest.mark.parametrize(
    "form",
    [
        "Sat, 31 Dec 2016 23:59:60 GMT",
        "Saturday, 31-Dec-16 23:59:60 GMT",
        "Sat Dec 31 23:59:60 2016",
    ],
)
def test_a_leap_second_keeps_its_identity(form: str) -> None:
    """Canonical text keeps :60 apart from :59 in every form, so two dates
    are the same second exactly when their texts are equal.
    """
    canonical = freshness_module._canonical_date(form, T0)
    assert canonical == "Sat, 31 Dec 2016 23:59:60 GMT"
    before = freshness_module._canonical_date("Sat, 31 Dec 2016 23:59:59 GMT", T0)
    assert canonical != before


def _day_name(when: datetime) -> str:
    return ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
            "Sunday")[when.weekday()]  # fmt: skip


def test_an_rfc850_date_is_placed_by_its_own_receipt_time() -> None:
    """Received in 2090, "-90" is 2090: the receipt time places the year,
    for Expires and for Date alike -- not the wall clock (2026's "-90" is
    1990, whose weekday doesn't match).
    """
    received = datetime(2090, 7, 30, 12, tzinfo=UTC)

    def rfc850(when: datetime) -> str:
        return f"{_day_name(when)}, {when:%d-%b-%y %H:%M:%S} GMT"

    expires = {"Expires": rfc850(received + timedelta(hours=1))}
    assert freshness_module.freshness_of(
        header_fields(expires), requested_at=received, received_at=received
    ) == Freshness(3600.0)
    dated = {"Cache-Control": "max-age=3600", "Date": rfc850(received)}
    later = received + timedelta(minutes=30)
    assert freshness_module.freshness_of(
        header_fields(dated), requested_at=later, received_at=later
    ) == Freshness(1800.0)


def test_an_asctime_single_digit_day_is_space_padded() -> None:
    assert freshness_module._http_date("Thu Jan  1 00:00:00 2026") == datetime(
        2026, 1, 1, tzinfo=UTC
    )


def test_a_four_digit_year_is_taken_as_written() -> None:
    """Year 0026 is AD 26 -- long expired -- not 2026."""
    expires = "Tue, 10 Nov 0026 13:00:00 GMT"
    assert _fresh({"Date": _http(T0), "Expires": expires}) == Freshness(0.0)


@pytest.mark.parametrize(
    ("value", "year"),
    [
        ("Thursday, 30-Jul-26 12:00:00 GMT", 2026),
        # 2069 is less than 50 years after 2026, so "69" is 2069 (RFC 9110).
        ("Tuesday, 01-Jan-69 00:00:00 GMT", 2069),
        # 2077 is more than 50 years ahead: the past century's 1977.
        ("Saturday, 01-Jan-77 00:00:00 GMT", 1977),
    ],
)
def test_an_rfc850_year_follows_the_fifty_year_rule(value: str, year: int) -> None:
    parsed = freshness_module._http_date(value, T0)
    assert parsed is not None and parsed.year == year


@pytest.mark.parametrize(
    ("value", "now", "expected"),
    [
        # The rule compares instants, not years: from 2026-11-10, 1 Nov 2076
        # is within 50 years, 1 Dec 2076 is not (so it is 1976).
        (
            "Sunday, 01-Nov-76 00:00:00 GMT",
            datetime(2026, 11, 10, tzinfo=UTC),
            datetime(2076, 11, 1, tzinfo=UTC),
        ),
        (
            "Wednesday, 01-Dec-76 00:00:00 GMT",
            datetime(2026, 11, 10, tzinfo=UTC),
            datetime(1976, 12, 1, tzinfo=UTC),
        ),
        # 1 Dec 2076's own weekday is no longer a valid reading.
        ("Tuesday, 01-Dec-76 00:00:00 GMT", datetime(2026, 11, 10, tzinfo=UTC), None),
        # After 2050 the window reaches into the next century: from 2060,
        # "05" is 2105, not 2005.
        (
            "Thursday, 01-Jan-05 00:00:00 GMT",
            datetime(2060, 1, 1, tzinfo=UTC),
            datetime(2105, 1, 1, tzinfo=UTC),
        ),
        # From 1990, "20" is 2020 -- not 1920, and not a fixed 2000s century.
        (
            "Wednesday, 01-Jan-20 00:00:00 GMT",
            datetime(1990, 1, 1, tzinfo=UTC),
            datetime(2020, 1, 1, tzinfo=UTC),
        ),
        # Asked on a leap day: 50 years on is 28 Feb.
        (
            "Monday, 28-Feb-78 00:00:00 GMT",
            datetime(2028, 2, 29, tzinfo=UTC),
            datetime(2078, 2, 28, tzinfo=UTC),
        ),
        # On a leap day the limit is 28 Feb, 00:00: noon that day is past it.
        (
            "Tuesday, 28-Feb-78 12:00:00 GMT",
            datetime(2028, 2, 29, tzinfo=UTC),
            datetime(1978, 2, 28, 12, tzinfo=UTC),
        ),
        # From 9949 the limit is 9999 exactly, not the end of datetime.
        (
            "Sunday, 31-Dec-99 00:00:00 GMT",
            datetime(9949, 6, 1, tzinfo=UTC),
            datetime(9899, 12, 31, tzinfo=UTC),
        ),
        # Near the end of datetime the window simply ends there.
        (
            "Monday, 01-Jan-90 00:00:00 GMT",
            datetime(9990, 6, 1, tzinfo=UTC),
            datetime(9990, 1, 1, tzinfo=UTC),
        ),
    ],
)
def test_the_fifty_year_rule_compares_instants(
    value: str, now: datetime, expected: datetime | None
) -> None:
    assert freshness_module._http_date(value, now) == expected


def test_dates_do_not_depend_on_the_process_locale() -> None:
    """The weekday check must not use strftime("%a"), which follows LC_TIME."""
    try:
        previous = locale.setlocale(locale.LC_TIME)
        locale.setlocale(locale.LC_TIME, "de_DE.UTF-8")
    except locale.Error:
        pytest.skip("de_DE.UTF-8 is not installed")
    try:
        expires = _http(T0 + timedelta(hours=1))
        assert _fresh({"Date": _http(T0), "Expires": expires}) == Freshness(3600.0)
        assert _validators({"Last-Modified": THU}) == Validators(None, THU)
    finally:
        locale.setlocale(locale.LC_TIME, previous)


def test_validators_from_headers_and_back() -> None:
    assert _validators({}) is None
    validators = _validators({"etag": '"v1"', "Last-Modified": THU})
    assert validators == Validators(etag='"v1"', last_modified=THU)
    assert validators.request_headers() == {
        "If-None-Match": '"v1"',
        "If-Modified-Since": THU,
    }


# -- freshness_from_headers: properties -----------------------------------------


@given(
    max_age=st.integers(0, 10**6),
    age=st.integers(0, 10**6),
    delay=st.floats(0, 3600, allow_nan=False),
)
def test_lifetime_is_max_age_minus_age_clamped(
    max_age: int, age: int, delay: float
) -> None:
    freshness = _fresh(
        {"Cache-Control": f"max-age={max_age}", "Age": str(age)}, delay=delay
    )
    assert freshness.storable
    # Fresh until receipt + max_age - (age + delay); counted from the
    # request, which was ``delay`` earlier.
    expected = max_age - (age + delay) + delay
    assert freshness.lifetime == pytest.approx(max(0.0, expected), abs=1e-6)


@given(
    max_age=st.integers(0, 10**5),
    ages=st.tuples(st.integers(0, 10**5), st.integers(0, 10**5)),
)
def test_older_responses_are_never_fresher(max_age: int, ages: tuple[int, int]) -> None:
    younger, older = sorted(ages)
    fresh_young = _fresh({"Cache-Control": f"max-age={max_age}", "Age": str(younger)})
    fresh_old = _fresh({"Cache-Control": f"max-age={max_age}", "Age": str(older)})
    assert fresh_old.lifetime is not None and fresh_young.lifetime is not None
    assert fresh_old.lifetime <= fresh_young.lifetime


_PREFIX = st.lists(
    st.sampled_from(
        [
            "max-age=60",
            "public",
            "private",
            'ext="x',
            'ext="a, b"',
            '"',
            "\\",
            'foo"bar',
            'ext="a"b',
            "max-age=60 public",
            "ext=a;b",
        ]
    )
)


class _Fields(dict[str, str]):
    """Headers whose items() repeat a name, like aiohttp's multidict."""

    def __init__(self, pairs: list[tuple[str, str]]) -> None:
        super().__init__()
        self.pairs = pairs

    def items(self):  # type: ignore[override]
        return self.pairs


@given(prefix=_PREFIX, directive=st.sampled_from(["no-store", "no-cache"]))
def test_no_store_and_no_cache_always_win(prefix: list[str], directive: str) -> None:
    """Whatever comes first, a later no-store or no-cache in its own field
    is never hidden; in the same field, a broken prefix makes the whole
    field invalid -- stale now (RFC 9111 section 4.2.1) -- so it is never
    reused unrevalidated either.
    """
    expected = (
        Freshness(None, storable=False) if directive == "no-store" else Freshness(0.0)
    )
    same_field = ", ".join([*prefix, directive])
    assert _fresh({"Cache-Control": same_field}) in (expected, Freshness(0.0))
    two_fields = [("Cache-Control", ", ".join(prefix)), ("Cache-Control", directive)]
    assert _fresh(_Fields(two_fields)) == expected


@pytest.mark.parametrize(
    "header",
    [
        'max-age=60, foo"bar, no-store"',
        'max-age=60, private", no-store, x"',
    ],
)
def test_a_stray_quote_makes_the_field_invalid(header: str) -> None:
    """A quoted string may only be a directive's argument; a stray quote
    makes the field malformed: stale now, and an element it swallowed
    (``no-store`` inside the quotes) is no directive.
    """
    assert _fresh({"Cache-Control": header}) == Freshness(0.0)


@pytest.mark.parametrize(
    "header",
    [
        'max-age=60, ext="a"b, no-store',
        "no-store, max-age=60 x",
        "max-age=60 x, no-store",
        "no-store, foo;bar",
    ],
)
def test_a_malformed_element_never_hides_a_well_formed_no_store(header: str) -> None:
    """RFC 9111 section 5.2.2.5: commas mark the elements, so a no-store of
    its own is a directive whatever its neighbours are -- never stored."""
    assert _fresh({"Cache-Control": header}) == Freshness(None, storable=False)


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        # A missing comma: not a directive list, so stale now.
        ("max-age=600, no-cache no-store", Freshness(0.0)),
        ("no-store no-cache", Freshness(0.0)),
        ("max-age=600, public no-cache", Freshness(0.0)),
        ('foo="x"no-store', Freshness(0.0)),
        ("max-age=60 no-store", Freshness(0.0)),
        # Grammar alone: no BWS around "=", no text glued to a quoted string.
        ("max-age = 60", Freshness(0.0)),
        ('max-age=60, ext="a"b', Freshness(0.0)),
        ("max-age=60, ext=a;b", Freshness(0.0)),
        # Empty list elements are fine (RFC 9110 section 5.6.1).
        ("max-age=60,, public", Freshness(60.0)),
        # Any other separator breaks the field: stale now.
        ("no-cache;no-store", Freshness(0.0)),
        ("max-age=60;no-store", Freshness(0.0)),
        ("public/no-store", Freshness(0.0)),
        ("no-store:true", Freshness(0.0)),
        ("x=y=no-store", Freshness(0.0)),
        # Directive names are case-insensitive.
        ("No-Store", Freshness(None, storable=False)),
        ("NO-CACHE", Freshness(0.0)),
        ("NO-STORE;x", Freshness(0.0)),
        # Optional whitespace is space and tab (RFC 9110 section 5.6.3); any
        # other space character breaks the field.
        ("\xa0max-age=600", Freshness(0.0)),
        ("max-age=600\x85", Freshness(0.0)),
        ("max-age=600,\u2028private", Freshness(0.0)),
        ("\x1fmax-age=600", Freshness(0.0)),
        (" \tmax-age=600 \t, public", Freshness(600.0)),
        ("max-age=600,\xa0", Freshness(0.0)),  # an element of Unicode space
        ("\vmax-age=600", Freshness(0.0)),  # ASCII, but not OWS
        ("max-age=600\f", Freshness(0.0)),
        ("max-age=600\r", Freshness(0.0)),
        ('max-age=600, ext="tab\there \\"ok\\""', Freshness(600.0)),
    ],
)
def test_cache_control_follows_its_grammar(header: str, expected: Freshness) -> None:
    """RFC 9111 section 5.2: ``token [ "=" ( token / quoted-string ) ]``.
    A field breaking it is stale now (section 4.2.1).
    """
    assert _fresh({"Cache-Control": header}) == expected


def test_an_unterminated_quote_makes_the_field_invalid() -> None:
    assert _fresh({"Cache-Control": 'max-age=60, ext="x'}) == Freshness(0.0)
    two_fields = [("Cache-Control", 'max-age=60, ext="x'), ("Cache-Control", "a")]
    assert _fresh(_Fields(two_fields)) == Freshness(0.0)


_HEADER_TEXT = st.one_of(
    st.text(max_size=40),
    # Digit-heavy values: huge max-age / Age must not overflow (RFC 9111
    # section 1.2.2 caps delta-seconds at 2^31).
    st.integers(0, 6000).map(lambda n: "9" * n),
    st.integers(0, 6000).map(lambda n: f"max-age={'9' * n}"),
)


@given(header=_HEADER_TEXT, age=_HEADER_TEXT, date=_HEADER_TEXT)
def test_parser_is_total_and_never_negative(header: str, age: str, date: str) -> None:
    freshness = _fresh(
        {"Cache-Control": header, "Age": age, "Expires": header, "Date": date}
    )
    assert freshness.lifetime is None or freshness.lifetime >= 0


def test_huge_values_are_capped_not_crashes() -> None:
    huge = "9" * 5000
    assert _fresh({"Cache-Control": f"max-age={huge}"}) == Freshness(2_147_483_648.0)
    assert _fresh({"Cache-Control": "max-age=60", "Age": huge}) == Freshness(0.0)


@given(
    zeros=st.integers(0, 6000),
    max_age=st.integers(0, 3 * 10**9),
    age=st.integers(0, 3 * 10**9),
)
def test_leading_zeros_never_change_a_delta_seconds(
    zeros: int, max_age: int, age: int
) -> None:
    """RFC 9111 section 1.2.2 delta-seconds is 1*DIGIT: leading zeros carry
    no value, however many (int() alone refuses more than 4300 digits), and
    any value above 2^31 is read as 2^31 -- in max-age and Age alike."""
    pad = "0" * zeros
    capped_max_age = min(max_age, 2_147_483_648)
    capped_age = min(age, 2_147_483_648)
    padded = _fresh({"Cache-Control": f"max-age={pad}{max_age}", "Age": f"{pad}{age}"})
    assert padded == Freshness(float(max(0, capped_max_age - capped_age)))
    assert padded == _fresh({"Cache-Control": f"max-age={max_age}", "Age": str(age)})


def test_a_long_run_of_leading_zeros_reads_the_digits_after_it() -> None:
    pad = "0" * 5000
    assert _fresh({"Cache-Control": f"max-age={pad}60"}) == Freshness(60.0)
    assert _fresh({"Cache-Control": f'max-age="{pad}60"'}) == Freshness(60.0)
    assert _fresh({"Cache-Control": "max-age=60", "Age": f"{pad}20"}) == Freshness(40.0)
    assert _fresh({"Cache-Control": f"max-age={pad}"}) == Freshness(0.0)


def test_a_list_valued_age_uses_its_first_member() -> None:
    # Layered CDNs append: RFC 9111 has a cache use the first value.
    assert _fresh({"Cache-Control": "max-age=60", "Age": "50, 50"}) == Freshness(10.0)


def test_a_comma_inside_a_quoted_directive_is_not_a_separator() -> None:
    header = 'community="a, max-age=3600", max-age=10'
    assert _fresh({"Cache-Control": header}) == Freshness(10.0)
    assert _fresh({"Cache-Control": 'community="x, max-age=3600"'}) == Freshness(None)
    escaped = r'ext="a \" , max-age=3600", max-age=5'
    assert _fresh({"Cache-Control": escaped}) == Freshness(5.0)


def test_repeated_date_fields_use_the_first() -> None:
    class TwoExpires(dict[str, str]):
        def items(self):  # type: ignore[override]
            return [
                ("Expires", _http(T0 + timedelta(seconds=30))),
                ("Expires", _http(T0 + timedelta(hours=1))),
            ]

    assert _fresh(TwoExpires()) == Freshness(lifetime=30.0)


# -- FreshnessCache: examples ----------------------------------------------------


@dataclass
class _Clock:
    now: float = 0.0

    def __call__(self) -> float:
        return self.now


def _headers(
    validators: Validators | None, lifetime: float | None, *, storable: bool = True
) -> dict[str, str]:
    headers: dict[str, str] = {}
    if not storable:
        headers["Cache-Control"] = "no-store"
    elif lifetime is not None:
        headers["Cache-Control"] = f"max-age={int(lifetime)}"
    if validators is not None and validators.etag:
        headers["ETag"] = validators.etag
    if validators is not None and validators.last_modified:
        headers["Last-Modified"] = validators.last_modified
    return headers


def _r[T](
    value: T | None,
    validators: Validators | None,
    lifetime: float | None,
    *,
    storable: bool = True,
) -> Response[T]:
    """A response whose headers declare exactly this; zero response delay."""
    fields = header_fields(_headers(validators, lifetime, storable=storable))
    return Response(value, fields, T0, T0)


def _raw[T](value: T | None, headers: dict[str, str]) -> Response[T]:
    return Response(value, header_fields(headers), T0, T0)


@dataclass
class _Producer:
    """A scripted producer: one queued Response (or exception) per request."""

    queue: list[Response[str] | BaseException] = field(default_factory=list)
    seen: list[Validators | None] = field(default_factory=list)
    gate: asyncio.Event | None = None

    async def __call__(self, *, validators: Validators | None) -> Response[str]:
        self.seen.append(validators)
        if self.gate is not None:
            await self.gate.wait()
        item = self.queue.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


V1 = Validators(etag='"1"', last_modified=None)


async def test_fresh_entries_are_served_without_a_request() -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer([_r("a", V1, 30.0)])
    assert await cache.get("u", producer) == "a"
    clock.now = 29.9
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 1


async def test_freshness_counts_from_the_request_not_the_receipt() -> None:
    """A slow download doesn't add freshness: the clock starts at the request."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)

    async def slow(*, validators: Validators | None) -> Response[str]:
        clock.now += 5  # five seconds to download and parse
        return _r("a", None, 30.0)

    await cache.get("u", slow)
    clock.now = 30.0
    calls = []

    async def counting(*, validators: Validators | None) -> Response[str]:
        calls.append(validators)
        return _r("b", None, 30.0)

    assert await cache.get("u", counting) == "b"
    assert len(calls) == 1


async def test_expired_entries_revalidate_and_304_extends() -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer([_r("a", V1, 10.0), _r(None, V1, 10.0)])
    await cache.get("u", producer)
    clock.now = 10.0
    assert await cache.get("u", producer) == "a"
    assert producer.seen == [None, V1]  # second request was conditional
    clock.now = 19.0
    assert await cache.get("u", producer) == "a"  # 304 refreshed the lifetime
    assert len(producer.seen) == 2


async def test_min_interval_only_covers_responses_that_declared_nothing() -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock, min_interval=5.0)
    producer = _Producer(
        [
            _r("a", None, None),  # declared nothing: the interval applies
            _r("b", None, 0.0),  # declared "revalidate": binding
            _r("c", None, None, storable=False),  # no-store: never stored
            _r("d", None, None),
        ]
    )
    assert await cache.get("u", producer) == "a"
    clock.now = 4.0
    assert await cache.get("u", producer) == "a"
    clock.now = 5.0
    assert await cache.get("u", producer) == "b"
    assert await cache.get("u", producer) == "c"
    assert await cache.get("u", producer) == "d"
    assert len(producer.seen) == 4


async def test_must_revalidate_is_never_reused_once_stale() -> None:
    """RFC 9111 section 5.2.2.2: once stale, a must-revalidate response is
    never reused without revalidation -- with an opt-in heuristic interval
    too, which only covers a lifetime nothing declared.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock, min_interval=600.0)
    headers = {"Cache-Control": "max-age=5, must-revalidate", "ETag": '"1"'}
    producer = _Producer([_raw("a", headers), _raw(None, {"ETag": '"1"'})])
    assert await cache.get("u", producer) == "a"
    clock.now = 4.0
    assert await cache.get("u", producer) == "a"
    clock.now = 5.0
    assert await cache.get("u", producer) == "a"
    assert producer.seen == [None, V1]


async def test_no_store_on_a_304_drops_the_entry() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _r("a", V1, 0.0),
            _r(None, V1, None, storable=False),
            _r("b", None, 0.0),
        ]
    )
    await cache.get("u", producer)
    assert await cache.get("u", producer) == "a"
    assert await cache.get("u", producer) == "b"
    assert producer.seen == [None, V1, None]  # nothing left to revalidate


async def test_a_selecting_304_rotates_only_the_validators_it_carries() -> None:
    both = Validators(etag='"1"', last_modified=MON)
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _r("a", both, 0.0),
            # Same strong ETag (selects), new Last-Modified: rotates it.
            _r(None, Validators(etag='"1"', last_modified=TUE), 0.0),
            # Only a Last-Modified, matching what is now stored: selects.
            _r(None, Validators(etag=None, last_modified=TUE), 0.0),
            _r(None, V1, 0.0),
        ]
    )
    for _ in range(4):
        assert await cache.get("u", producer) == "a"
    assert producer.seen == [
        None,
        both,
        Validators(etag='"1"', last_modified=TUE),  # ETag kept
        Validators(etag='"1"', last_modified=TUE),
    ]


@pytest.mark.parametrize(
    "not_modified",
    [
        pytest.param({}, id="no-validator"),
        pytest.param({"ETag": '"2"'}, id="another-strong-etag"),
        pytest.param({"ETag": 'W/"2"'}, id="a-non-matching-weak-etag"),
        pytest.param({"Last-Modified": SUN}, id="a-non-matching-last-modified"),
    ],
)
async def test_a_304_that_selects_nothing_updates_nothing(
    not_modified: dict[str, str],
) -> None:
    """RFC 9111 section 4.3.4: such a 304 MUST NOT update the stored
    response -- it may describe another representation. The cache asks
    again unconditionally instead of renewing ``a`` for ten minutes.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    stored = {"ETag": '"1"', "Last-Modified": MON, "Cache-Control": "max-age=0"}
    producer = _Producer(
        [
            _raw("a", stored),
            _raw(None, {**not_modified, "Cache-Control": "max-age=600"}),
            _raw("b", {"Cache-Control": "max-age=0"}),
        ]
    )
    await cache.get("u", producer)
    assert await cache.get("u", producer) == "b"
    assert producer.seen == [None, Validators('"1"', MON), None]


@pytest.mark.parametrize(
    ("stored", "not_modified"),
    [
        # A strong 304 tag never selects a weak stored one.
        pytest.param({"ETag": 'W/"1"'}, {"ETag": '"1"'}, id="strong-vs-weak-stored"),
        # Weak validators must ALL correspond: another edge's copy.
        pytest.param(
            {"ETag": 'W/"1"', "Last-Modified": _http(T0)},
            {"ETag": 'W/"1"', "Last-Modified": _http(T0 + timedelta(days=1))},
            id="weak-tag-matches-last-modified-doesnt",
        ),
        # A Last-Modified the stored response never had corresponds to
        # nothing stored.
        pytest.param(
            {"ETag": 'W/"1"'},
            {"ETag": 'W/"1"', "Last-Modified": _http(T0)},
            id="last-modified-the-stored-copy-lacks",
        ),
        # A bare 304 against Last-Modified alone: the strict rule's cost --
        # a producer leaving Last-Modified off its 304s gets a full retry.
        pytest.param({"Last-Modified": THU}, {}, id="bare-304-vs-last-modified"),
    ],
)
async def test_a_304_must_match_every_validator_it_carries(
    stored: dict[str, str], not_modified: dict[str, str]
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw("a", {**stored, "Cache-Control": "max-age=0"}),
            _raw(None, {**not_modified, "Cache-Control": "max-age=600"}),
            _raw("b", {"Cache-Control": "max-age=0"}),
        ]
    )
    await cache.get("u", producer)
    assert await cache.get("u", producer) == "b"
    assert producer.seen[2] is None  # re-asked unconditionally


async def test_an_invalid_last_modified_is_no_validator_on_either_side() -> None:
    """A weak tag plus a Last-Modified that isn't an HTTP-date: the request
    carries only the tag, and the 304 repeating both selects on the tag --
    the invalid Last-Modified is absent, not a mismatch forcing a retry.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    both = {"ETag": 'W/"v1"', "Last-Modified": "garbage"}
    producer = _Producer(
        [
            _raw("a", {**both, "Cache-Control": "max-age=0"}),
            _raw(None, {**both, "Cache-Control": "max-age=60"}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    clock.now = 59.0
    assert await cache.get("u", producer) == "a"
    assert producer.seen == [None, Validators('W/"v1"', None)]


async def test_merged_dates_keep_the_meaning_they_arrived_with() -> None:
    """After a 304 merges its fields, each date still means what it meant
    on arrival: an RFC 850 "-76" that read as 2076 then is not re-read as
    1976 (an invalid date) against the older 200's arrival -- and one that
    was invalid on the 200 doesn't become fifty years of freshness when a
    later 304 is the reference.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    t1 = datetime(2026, 11, 10, 12, tzinfo=UTC)
    t2 = datetime(2026, 11, 11, 12, tzinfo=UTC)
    t3 = datetime(2026, 11, 12, 12, tzinfo=UTC)
    imf_2076 = "Wed, 11 Nov 2076 00:00:00 GMT"
    rfc850_76 = "Wednesday, 11-Nov-76 00:00:00 GMT"  # 2076 from t2, 1976 from t1
    producer = _Producer(
        [
            Response("a", header_fields({"Last-Modified": imf_2076}), t1, t1),
            Response(None, header_fields({"Last-Modified": rfc850_76}), t2, t2),
            Response(None, header_fields({"Last-Modified": rfc850_76}), t3, t3),
        ]
    )
    for _ in range(3):
        assert await cache.get("u", producer) == "a"
    assert producer.seen == [
        None,
        Validators(None, imf_2076),
        Validators(None, imf_2076),
    ]

    # Expires the other way round: invalid as read on the 200's arrival
    # (1976 is a Thursday), so a bare 304 later mustn't revive it as 2076.
    stale: FreshnessCache[str] = FreshnessCache(_Clock())
    expiring = _Producer(
        [
            Response(
                "b",
                header_fields({"ETag": '"1"', "Expires": rfc850_76, "Date": _http(t1)}),
                t1,
                t1,
            ),
            Response(None, header_fields({"ETag": '"1"'}), t2, t2),
        ]
    )
    await stale.get("u", expiring)
    await stale.get("u", expiring)
    assert stale._entries["u"].lifetime == 0.0


async def test_a_304_without_age_keeps_the_stored_age() -> None:
    """RFC 9111 section 3.2: a 304 replaces only the fields it carries, and
    section 5.1: a missing Age does not mean the origin was contacted. The
    200's Age stays, so the renewal is 30 - 20 seconds, not 30.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "max-age=30", "Age": "20", "ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
        ]
    )
    await cache.get("u", producer)
    clock.now = 10.0  # 30 - 20: stale
    await cache.get("u", producer)
    clock.now = 19.9  # renewed for 10s
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 2
    clock.now = 25.0  # past the 10s renewal: asks again
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 3


async def test_a_304s_content_length_never_replaces_the_stored_one() -> None:
    """RFC 9111 section 3.2: Content-Length describes the 304 itself."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw(
                "a",
                {"Content-Length": "512", "ETag": '"1"', "Cache-Control": "no-cache"},
            ),
            _raw(None, {"Content-Length": "0", "ETag": '"1"', "Age": "3"}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    fields = cache._entries["u"].fields
    assert fields["content-length"] == ("512",)
    assert fields["age"] == ("3",)


def _sent(value: str | None, headers: dict[str, str]) -> Response[str]:
    """A response; the request it answers is the one ``get`` predicted."""
    return Response(value, header_fields(headers), T0, T0)


VARY_COOKIE = {"Cache-Control": "max-age=600", "Vary": "Cookie", "ETag": '"1"'}


async def test_a_stored_response_answers_only_requests_its_vary_matches() -> None:
    """RFC 9111 section 4.1: a cookie set since the response was drawn
    changes the request it would stand in for -- so the cache asks, without
    the stored response's validators: they identify another variant (as the
    static dataset GET decides).
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    west = {"cookie": ("region=west",)}
    producer = _Producer([_sent("a", VARY_COOKIE), _sent("w", VARY_COOKIE)])
    assert await cache.get("u", producer, request_fields={}) == "a"
    assert await cache.get("u", producer, request_fields={}) == "a"
    assert len(producer.seen) == 1  # same request: fresh
    assert await cache.get("u", producer, request_fields=west) == "w"
    assert producer.seen[1] is None  # asked, unconditionally
    assert await cache.get("u", producer, request_fields=west) == "w"
    assert len(producer.seen) == 2  # now west's answer
    # Back to no cookie: that is no longer the request it answers.
    producer.queue.append(_sent("b", VARY_COOKIE))
    assert await cache.get("u", producer, request_fields={}) == "b"
    assert producer.seen[2] is None


async def test_predict_runs_again_once_a_waited_for_fetch_has_ended() -> None:
    """A call waiting behind another fetch of the key predicts its request
    once it may send: a cookie that fetch's answer set goes with it, so the
    copy drawn without it doesn't answer it under Vary: Cookie."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    jar: dict[str, tuple[str, ...]] = {}
    gate = asyncio.Event()
    seen: list[Validators | None] = []

    async def setting_a_cookie(*, validators: Validators | None) -> Response[str]:
        seen.append(validators)
        await gate.wait()
        jar["cookie"] = ("region=west",)  # its Set-Cookie
        return _sent("a", VARY_COOKIE)

    async def answering_west(*, validators: Validators | None) -> Response[str]:
        seen.append(validators)
        return _sent("w", VARY_COOKIE)

    first = asyncio.ensure_future(
        cache.get("u", setting_a_cookie, predict=lambda: dict(jar))
    )
    await _until_waiting()
    second = asyncio.ensure_future(
        cache.get("u", answering_west, predict=lambda: dict(jar))
    )
    await _until_waiting()
    gate.set()
    assert await first == "a"
    assert await second == "w"
    assert seen == [None, None]  # asked, unconditionally
    # Stored as answering the request with the cookie.
    assert await cache.get("u", answering_west, predict=lambda: dict(jar)) == "w"
    assert len(seen) == 2


async def test_predict_runs_again_before_an_unconditional_retry() -> None:
    """A 304 that doesn't identify the stored copy is asked again: the
    retry carries what the request now would (a cookie the 304 set), and
    its answer is stored as answering that request."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    jar: dict[str, tuple[str, ...]] = {}
    stale = {**VARY_COOKIE, "Cache-Control": "max-age=0"}
    queue = [
        _sent("a", stale),
        _sent(None, {"ETag": '"2"'}),  # identifies another response
        _sent("w", VARY_COOKIE),
    ]
    seen: list[Validators | None] = []

    async def producer(*, validators: Validators | None) -> Response[str]:
        seen.append(validators)
        response = queue.pop(0)
        if response.value is None:
            jar["cookie"] = ("region=west",)  # the 304's Set-Cookie
        return response

    assert await cache.get("u", producer, predict=lambda: dict(jar)) == "a"
    assert await cache.get("u", producer, predict=lambda: dict(jar)) == "w"
    assert seen[1] is not None
    assert seen[2] is None  # re-asked unconditionally
    assert await cache.get("u", producer, predict=lambda: dict(jar)) == "w"
    assert len(seen) == 3  # the retry's answer answers the cookie's request


@pytest.mark.parametrize(
    ("upcoming", "conditional"),
    [
        ({"x-region": ("east",)}, True),  # the request it answers
        ({"x-region": ("west",)}, False),  # another variant
        (None, False),  # unknown: confirms nothing
    ],
)
async def test_validators_go_only_with_a_request_the_stored_response_answers(
    upcoming: dict[str, tuple[str, ...]] | None, conditional: bool
) -> None:
    # Last-Modified alone: variants built at the same instant share it, so
    # a 304 for one would stand for the other.
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    varying = {"Cache-Control": "max-age=10", "Vary": "X-Region"}
    varying["Last-Modified"] = "Thu, 30 Jul 2026 00:00:00 GMT"
    producer = _Producer([_raw("east", varying), _raw("other", varying)])
    await cache.get("u", producer, request_fields={"x-region": ("east",)})
    clock.now = 10.0
    await cache.get("u", producer, request_fields=upcoming)
    sent = producer.seen[1]
    assert (sent is not None) is conditional
    if sent is not None:
        assert sent.last_modified == varying["Last-Modified"]


async def test_a_copy_seeded_with_a_vary_is_asked_for_unconditionally() -> None:
    # Its request fields are unknown: no request can be shown to match.
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = header_fields(
        {"Vary": "X-Region", "Last-Modified": "Thu, 30 Jul 2026 00:00:00 GMT"}
    )
    assert cache.seed("u", "kept", fields, "u")
    producer = _Producer([_raw("new", {})])
    assert await cache.get("u", producer, request_fields={}) == "new"
    assert producer.seen == [None]
    plain = FreshnessCache[str](_Clock())
    plain_fields = header_fields({"Last-Modified": "Thu, 30 Jul 2026 00:00:00 GMT"})
    assert plain.seed("u", "kept", plain_fields, "u")
    plain_producer = _Producer([_raw("new", {})])
    await plain.get("u", plain_producer, request_fields={})
    assert plain_producer.seen[0] is not None  # no Vary: still revalidated


@pytest.mark.parametrize(
    ("vary", "sent", "upcoming", "reused"),
    [
        # Fields Vary doesn't nominate never matter.
        ("Accept", {"cookie": ("a=1",)}, {"cookie": ("a=2",)}, True),
        # Names are case-insensitive; values are compared as predicted.
        ("ACCEPT", {"accept": ("a",)}, {"accept": ("a",)}, True),
        ("Accept", {"accept": ("a,b",)}, {"accept": ("b,a",)}, False),
        # Absent from both matches; absent from one doesn't.
        ("X-Region", {}, {}, True),
        ("X-Region", {}, {"x-region": ("west",)}, False),
        # A field only one request carries counts only if nominated.
        ("Accept", {"accept": ("a",)}, {"accept": ("a",), "x-region": ("w",)}, True),
    ],
)
async def test_vary_matching(
    vary: str,
    sent: dict[str, tuple[str, ...]],
    upcoming: dict[str, tuple[str, ...]],
    reused: bool,
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    headers = {"Cache-Control": "max-age=600", "Vary": vary}
    producer = _Producer([Response("a", header_fields(headers), T0, T0), _raw("b", {})])
    await cache.get("u", producer, request_fields=sent)
    assert await cache.get("u", producer, request_fields=upcoming) == (
        "a" if reused else "b"
    )


async def test_vary_counts_every_field_line() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = {"cache-control": ("max-age=600",), "vary": ("Accept", "X-Region")}
    producer = _Producer([Response("a", fields, T0, T0), _raw("b", {})])
    await cache.get("u", producer, request_fields={"x-region": ("east",)})
    assert await cache.get("u", producer, request_fields={"x-region": ("west",)}) == "b"


async def test_vary_star_on_its_own_field_line_is_never_stored() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = {"cache-control": ("max-age=600",), "vary": ("Accept", "*")}
    producer = _Producer([Response("a", fields, T0, T0)])
    assert await cache.get("u", producer) == "a"
    assert "u" not in cache._entries


async def test_an_unknown_request_confirms_no_vary() -> None:
    """Unknown request fields (None: a session with middlewares) can't be
    shown to match a Vary, so the cache asks; without a Vary the stored
    response is reused as usual.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    varying = Response("a", header_fields(VARY_COOKIE), T0, T0)
    producer = _Producer([varying, _raw("b", {"Cache-Control": "max-age=600"})])
    await cache.get("u", producer, request_fields=None)
    assert await cache.get("u", producer, request_fields=None) == "b"
    plain = Response("c", header_fields({"Cache-Control": "max-age=600"}), T0, T0)
    other: FreshnessCache[str] = FreshnessCache(_Clock())
    await other.get("u", _Producer([plain]), request_fields=None)
    assert await other.get("u", _Producer([]), request_fields=None) == "c"


async def test_a_request_with_other_fields_never_joins_one_in_flight() -> None:
    """It may draw another answer, so it runs its own request."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    gate = asyncio.Event()
    producer = _Producer(
        [_sent("east", VARY_COOKIE), _sent("west", VARY_COOKIE)], gate=gate
    )
    first = asyncio.ensure_future(cache.get("u", producer, request_fields={}))
    same = asyncio.ensure_future(cache.get("u", producer, request_fields={}))
    other = asyncio.ensure_future(
        cache.get("u", producer, request_fields={"cookie": ("region=west",)})
    )
    await asyncio.sleep(0)
    gate.set()
    assert await asyncio.gather(first, same, other) == ["east", "east", "west"]
    assert len(producer.seen) == 2


async def test_a_vary_star_response_is_never_reused() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "max-age=600", "Vary": "*"}),
            _raw("b", {"Cache-Control": "max-age=600", "Vary": "*"}),
        ]
    )
    assert await cache.get("u", producer) == "a"
    assert await cache.get("u", producer) == "b"
    assert "u" not in cache._entries


async def test_an_imf_last_modified_is_echoed_exactly() -> None:
    """Kept as sent -- a leap second's :60 included -- so If-Modified-Since
    is byte-identical to what the producer said.
    """
    leap = "Sat, 31 Dec 2016 23:59:60 GMT"
    rfc850 = "Saturday, 31-Dec-16 23:59:59 GMT"
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw("a", {"Last-Modified": leap, "Cache-Control": "max-age=0"}),
            _raw("b", {"Last-Modified": rfc850, "Cache-Control": "max-age=0"}),
            _raw("c", {"Cache-Control": "max-age=0"}),
        ]
    )
    for _ in range(3):
        await cache.get("u", producer)
    # The RFC 850 form, whose meaning hangs on when it is read, is sent
    # back as IMF-fixdate.
    assert producer.seen == [
        None,
        Validators(None, leap),
        Validators(None, "Sat, 31 Dec 2016 23:59:59 GMT"),
    ]


async def test_a_leap_second_last_modified_is_its_own_second() -> None:
    """An RFC 850 leap second is echoed as :60, and a 304 whose weak tag
    matches but whose Last-Modified is the second before selects nothing.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    weak = 'W/"x"'
    producer = _Producer(
        [
            _raw(
                "a",
                {
                    "ETag": weak,
                    "Last-Modified": "Saturday, 31-Dec-16 23:59:60 GMT",
                    "Cache-Control": "max-age=0",
                },
            ),
            _raw(
                None, {"ETag": weak, "Last-Modified": "Sat, 31 Dec 2016 23:59:59 GMT"}
            ),
            _raw("b", {"Cache-Control": "max-age=0"}),
        ]
    )
    await cache.get("u", producer)
    assert await cache.get("u", producer) == "b"  # re-asked unconditionally
    assert producer.seen == [
        None,
        Validators(weak, "Sat, 31 Dec 2016 23:59:60 GMT"),
        None,
    ]


async def test_a_non_utc_receipt_time_is_fine() -> None:
    """The Fetch protocol doesn't require UTC; pinning normalizes."""
    tokyo = ZoneInfo("Asia/Tokyo")
    received = T0.astimezone(tokyo)
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            Response(
                "a", header_fields({"Cache-Control": "max-age=60"}), received, received
            )
        ]
    )
    assert await cache.get("u", producer) == "a"


async def test_last_modified_is_compared_as_an_instant() -> None:
    """The same instant in RFC 850 form still selects the stored response."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    rfc850 = "Thursday, 30-Jul-26 12:00:00 GMT"
    producer = _Producer(
        [
            _raw("a", {"Last-Modified": _http(T0), "Cache-Control": "max-age=0"}),
            _raw(None, {"Last-Modified": rfc850, "Cache-Control": "max-age=60"}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    clock.now = 59.0
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 2


async def test_a_retry_counts_freshness_from_its_own_request() -> None:
    """The non-selecting 304 took 5s; the retry's max-age=10 starts at the
    retry, not at the first request.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    first = {"ETag": '"1"', "Cache-Control": "max-age=0"}
    queue = [
        _raw("a", first),
        _raw(None, {}),
        _raw("b", {"Cache-Control": "max-age=10"}),
    ]

    async def fetch(*, validators: Validators | None) -> Response[str]:
        item = queue.pop(0)
        if item.value is None:
            clock.now += 5
        return item

    await cache.get("u", fetch)
    assert await cache.get("u", fetch) == "b"  # at 0: 304 (to 5s), retry at 5
    clock.now = 14.0
    assert await cache.get("u", fetch) == "b"  # still fresh: 5 + 10 > 14
    assert not queue


@pytest.mark.parametrize("tags", [('W/"1"', 'W/"1"'), ('"1"', 'W/"1"')])
async def test_a_weak_etag_selects_by_weak_comparison(tags: tuple[str, str]) -> None:
    stored_tag, new_tag = tags
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer(
        [
            _raw("a", {"ETag": stored_tag, "Cache-Control": "max-age=0"}),
            _raw(None, {"ETag": new_tag, "Cache-Control": "max-age=60"}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    clock.now = 59.0
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 2


async def test_a_304_without_date_is_dated_at_receipt() -> None:
    """RFC 9110 section 6.6.1: a 304 with no Date takes its receipt time as
    Date, so the stored response's old Date can't age the renewal to 0.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    later = T0 + timedelta(seconds=120)
    first = {"Date": _http(T0), "Cache-Control": "max-age=60", "ETag": '"1"'}
    producer = _Producer(
        [
            _raw("a", first),
            Response(None, header_fields({"ETag": '"1"'}), later, later),
        ]
    )
    await cache.get("u", producer)
    clock.now = 120.0
    await cache.get("u", producer)
    clock.now = 179.0
    await cache.get("u", producer)
    assert len(producer.seen) == 2  # renewed for 60s from the 304


async def test_an_eagerly_finished_request_is_never_joined() -> None:
    """Under an eager task factory a request that never suspends finishes
    inside ensure_future; it must not be left for the next caller to join.
    """
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)
    try:
        cache: FreshnessCache[str] = FreshnessCache(_Clock())
        calls: list[Validators | None] = []

        async def instant(*, validators: Validators | None) -> Response[str]:
            calls.append(validators)
            return _r("a", None, 0.0)

        assert await cache.get("u", instant) == "a"
        assert not cache._in_flight
        assert await cache.get("u", instant) == "a"
        assert len(calls) == 2
    finally:
        loop.set_task_factory(None)


async def test_a_304_carrying_only_its_etag_keeps_the_stored_freshness() -> None:
    """RFC 9111 section 4.3.4: a 304 updates the stored fields it carries
    and leaves the rest. One carrying only its ETag after no-cache is still
    no-cache, so a caller's min_interval (only for "declared nothing")
    can't extend it.
    """
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock, min_interval=30.0)
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "no-cache", "ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    clock.now = 1.0
    await cache.get("u", producer)
    assert producer.seen == [None, V1, V1]


async def test_a_304s_own_fields_replace_the_stored_ones() -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "max-age=10", "ETag": '"1"'}),
            _raw(None, {"Cache-Control": "max-age=60", "ETag": '"1"'}),
        ]
    )
    await cache.get("u", producer)
    clock.now = 10.0
    await cache.get("u", producer)
    clock.now = 69.0
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 2  # the 304's max-age=60 replaced 10


async def test_the_lifetime_hook_runs_on_a_304_against_the_stored_value() -> None:
    """A long HTTP lifetime on a 304 can't outlast the body's own limit."""
    clock = _Clock()

    def lifetime(value: str, header: float | None, _requested: datetime) -> float:
        body = float(value.removeprefix("ttl="))
        return body if header is None else min(body, header)

    cache: FreshnessCache[str] = FreshnessCache(clock, lifetime=lifetime)
    producer = _Producer([_r("ttl=60", V1, 600.0), _r(None, V1, 600.0)])
    await cache.get("u", producer)
    clock.now = 61.0
    await cache.get("u", producer)  # 304, max-age=600 again
    clock.now = 125.0
    producer.queue.append(_r(None, V1, 600.0))
    await cache.get("u", producer)
    assert len(producer.seen) == 3  # the 304 renewed 60s, not 600s


async def test_a_304_without_cache_control_keeps_the_stored_lifetime() -> None:
    """Stored max-age=10 with a body allowing 300: a 304 carrying only its
    ETag keeps 10, under the hook too.
    """
    clock = _Clock()

    def lifetime(value: str, header: float | None, _requested: datetime) -> float:
        body = float(value.removeprefix("ttl="))
        return body if header is None else min(body, header)

    cache: FreshnessCache[str] = FreshnessCache(clock, lifetime=lifetime)
    producer = _Producer(
        [
            _raw("ttl=300", {"Cache-Control": "max-age=10", "ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
            _raw(None, {"ETag": '"1"'}),
        ]
    )
    await cache.get("u", producer)
    clock.now = 10.0
    await cache.get("u", producer)
    clock.now = 20.0
    await cache.get("u", producer)
    assert len(producer.seen) == 3


@pytest.mark.parametrize("bad", [float("inf"), float("-inf"), float("nan")])
async def test_a_non_finite_hook_lifetime_is_stale(bad: float) -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock, lifetime=lambda *_: bad)
    producer = _Producer([_r("a", None, None), _r("b", None, None)])
    await cache.get("u", producer)
    clock.now = 1e9
    assert await cache.get("u", producer) == "b"
    assert cache._entries["u"].lifetime == 0.0


def _dated(value: int) -> datetime:
    return datetime.fromtimestamp(value, UTC)


async def test_concurrent_callers_share_one_request_and_its_error() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([RuntimeError("boom")], gate=asyncio.Event())
    waiters = [asyncio.ensure_future(cache.get("u", producer)) for _ in range(5)]
    await asyncio.sleep(0)
    producer.gate.set()  # type: ignore[union-attr]
    results = await asyncio.gather(*waiters, return_exceptions=True)
    assert len(producer.seen) == 1
    assert all(isinstance(r, RuntimeError) for r in results)
    producer.gate = None
    producer.queue.append(_r("a", None, 30.0))
    assert await cache.get("u", producer) == "a"
    assert len(producer.seen) == 2


async def test_one_cancelled_waiter_does_not_cancel_the_others() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([_r("a", None, 30.0)], gate=asyncio.Event())
    first = asyncio.ensure_future(cache.get("u", producer))
    second = asyncio.ensure_future(cache.get("u", producer))
    await asyncio.sleep(0)
    first.cancel()
    await asyncio.sleep(0)
    producer.gate.set()  # type: ignore[union-attr]
    assert await second == "a"
    assert first.cancelled()
    assert len(producer.seen) == 1


async def test_an_abandoned_failure_is_not_reported_as_unretrieved() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([RuntimeError("boom")], gate=asyncio.Event())
    waiter = asyncio.ensure_future(cache.get("u", producer))
    await asyncio.sleep(0)
    waiter.cancel()
    producer.gate.set()  # type: ignore[union-attr]
    for _ in range(3):
        await asyncio.sleep(0)
    assert not cache._in_flight


async def test_a_finished_request_is_never_joined() -> None:
    """When the shared request answers, it has already left the in-flight
    table: a caller arriving in that same loop step makes its own request
    instead of reusing a no-cache (or failed) answer.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([_r("a", None, 0.0)], gate=asyncio.Event())
    waiter = asyncio.ensure_future(cache.get("u", producer))
    await asyncio.sleep(0)
    [task] = cache._in_flight.values()
    observed: list[tuple[bool, bool]] = []
    producer.gate.set()  # type: ignore[union-attr]
    # Runs right after the request's own step, before any done-callback.
    asyncio.get_running_loop().call_soon(
        lambda: observed.append((task.done(), bool(cache._in_flight)))
    )
    assert await waiter == "a"
    assert observed == [(True, False)]


async def test_a_request_cancelled_before_it_runs_leaves_no_trace() -> None:
    """Loop shutdown can cancel the shared request before its first step;
    the next call must make a fresh request, not await a dead one.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([_r("a", None, 30.0)])
    waiter = asyncio.ensure_future(cache.get("u", producer))
    await asyncio.sleep(0)  # get() has scheduled the request, not run it
    assert not producer.seen
    [task] = cache._in_flight.values()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    await asyncio.sleep(0)
    assert not cache._in_flight
    assert await cache.get("u", producer) == "a"


async def test_a_304_with_nothing_stored_is_a_bug_not_a_value() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer([_r(None, None, 0.0)])
    with pytest.raises(RuntimeError, match="unconditional"):
        await cache.get("u", producer)


# -- FreshnessCache: stateful model ---------------------------------------------


@dataclass(frozen=True)
class _Doc:
    version: int
    timestamp: int
    region: str = ""  # the variant, when the producer answers Vary: X-Region


def _model_lifetime(
    cache_control: str | None, date: int | None, age: int | None, received: datetime
) -> tuple[bool, float | None]:
    """(storable, lifetime) for the header shapes the fake producer sends.

    Requests are instantaneous here, so the lifetime is max-age less the
    initial age: the larger of Date's apparent age and Age. Date is whole
    seconds; a missing one is the (whole-second) receipt time. The apparent
    age is a datetime difference, as the cache takes it: the same instants
    as float epoch seconds (about 1.8e9) carry rounding error of about
    1e-7 s, which reads a response as fresh at the instant it goes stale.
    """
    if cache_control is None:
        return True, None
    if cache_control == "no-store":
        return False, None
    if cache_control == "no-cache":
        return True, 0.0
    max_age = float(cache_control.removeprefix("max-age="))
    dated = (
        datetime.fromtimestamp(date, UTC)
        if date is not None
        else received.replace(microsecond=0)
    )
    initial = max(0.0, (received - dated).total_seconds(), float(age or 0))
    return True, max(0.0, max_age - initial)


def _model_hop(
    hop: tuple[int, str | None], received: datetime
) -> tuple[bool, float | None]:
    """(storable, lifetime) of a redirect the fake producer answers through.

    It carries no Date or Age: dated at its (whole-second) receipt, like
    any response without Date. One declaring nothing is reusable only
    heuristically, which a 302 never is.
    """
    status, cache_control = hop
    if cache_control is None:
        return True, (0.0 if status == HTTPStatus.FOUND else None)
    return _model_lifetime(cache_control, None, None, received)


def _model_chain(
    final: tuple[bool, float | None],
    hop: tuple[int, str | None] | None,
    received: datetime,
) -> tuple[bool, float | None, float | None]:
    """(storable, lifetime, cap) of a response and the redirect to it.

    The shortest declared lifetime binds; a link declaring nothing makes
    the chain declare nothing, capped by the shortest that was declared.
    """
    if hop is None:
        return final[0], final[1], None
    hop_storable, hop_lifetime = _model_hop(hop, received)
    lifetimes = [final[1], hop_lifetime]
    known = [lifetime for lifetime in lifetimes if lifetime is not None]
    shortest = min(known) if known else None
    if len(known) < len(lifetimes):
        return final[0] and hop_storable, None, shortest
    return final[0] and hop_storable, shortest, None


_SHORT_DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_LONG_DAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
              "Sunday")  # fmt: skip
_MONTH_NAMES = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep",
                "Oct", "Nov", "Dec")  # fmt: skip


def _render(when: datetime, style: str) -> str:
    """An HTTP-date in one of RFC 9110's three forms."""
    month = _MONTH_NAMES[when.month - 1]
    if style == "rfc850":
        return (
            f"{_LONG_DAYS[when.weekday()]}, {when.day:02d}-{month}-"
            f"{when.year % 100:02d} {when:%H:%M:%S} GMT"
        )
    if style == "asctime":
        day = _SHORT_DAYS[when.weekday()]
        return f"{day} {month} {when.day:>2} {when:%H:%M:%S} {when.year}"
    return _http(when)


def _canonical(value: str | None) -> str | None:
    """The IMF-fixdate a cache keeps for a date, via email.utils (independent
    of the code under test; the machine's years are all 20xx).
    """
    if value is None:
        return None
    parsed = parsedate_to_datetime(value)
    # asctime carries no zone and parses naive; every HTTP-date is GMT.
    return _http(parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed)


def _model_selects(
    stored_etag: str | None, stored_lm: str | None, sent: dict[str, str]
) -> bool:
    """RFC 9111 section 4.3.4, restated for what the producer sends.

    A strong tag must equal the stored tag. Otherwise every validator sent
    must correspond: a weak tag to the stored tag's opaque part, a
    Last-Modified to the stored one (the producer always writes the same
    format, so text equality is the instant). Nothing sent corresponds only
    to nothing stored.
    """
    tag, lm = sent.get("ETag"), _canonical(sent.get("Last-Modified"))
    if tag is not None and not tag.startswith("W/"):
        return tag == stored_etag
    if tag is None and lm is None:
        return stored_etag is None and stored_lm is None
    tag_ok = tag is None or (
        stored_etag is not None and stored_etag.removeprefix("W/") == tag[2:]
    )
    return tag_ok and (lm is None or lm == stored_lm)


_STYLES_304 = st.sampled_from(
    [
        "full",
        "ageless",
        "redated",
        "validator_only",
        "weakened",
        "strengthened",
        "bare",
        "another",
    ]
)


class FreshnessMachine(RuleBasedStateMachine):
    """Random clocks, publishes, failures, older edge copies, calls and bursts.

    The fake producer records exactly what it served, header by header; a
    reference model applies the cache's documented rules to that record,
    and every call is checked against it: which requests were made with
    which validators, and what came back. The wall clock moves with the
    monotonic one; documents are stamped against it (a few seconds behind,
    slightly ahead, years ahead); responses carry Date (current, stale or
    none) and sometimes Age; ETags are strong or weak; and a 304 repeats
    the headers (with or without the Age), carries only its ETag, carries
    nothing, or names another representation -- the last two select
    nothing and must be re-asked. A producer may answer ``Vary: X-Region``
    while the client's region changes: a stored copy answers only the
    region it was drawn (or last revalidated) for. And it may answer through
    a 301 or 302 carrying its own Cache-Control, moving the feed to another
    URL: the chain is reused only as long as every link, and a 304 from the
    other URL selects nothing.
    """

    def __init__(self) -> None:
        super().__init__()
        self.clock = _Clock()
        self.cache: FreshnessCache[_Doc] = FreshnessCache(self.clock)
        self.min_interval = 0.0
        # Producer state.
        self.version = 1
        self.published = _Doc(1, self._wall() - 1000)
        self.cache_control: str | None = None
        self.validators_offered = True
        self.weak = False
        self.lm_offered = False
        self.date_style = "imf"
        self.date_mode = "now"
        self.age: int | None = None
        self.vary_offered = False
        self.hop: tuple[int, str | None] | None = None
        self.style_304 = "full"
        self.fail_next = False
        self.stale_next = False
        # Client state: the region every request carries.
        self.region = "east"
        # What the producer saw and served during one call:
        # (validators sent, headers served, document or None for a 304).
        self.log: list[tuple[Validators | None, dict[str, str], _Doc | None]] = []
        # Model of the cache.
        self.stored: _Doc | None = None
        self.stored_cc: str | None = None
        self.stored_etag: str | None = None
        self.stored_lm: str | None = None
        self.stored_date: int | None = None
        self.stored_age: int | None = None
        self.stored_vary: str | None = None
        self.stored_region = "east"
        self.stored_url = "direct"
        self.stored_unknown = False  # drawn by a redirected request
        self.stored_cap: float | None = None
        self.stored_at = 0.0
        self.stored_lifetime: float | None = None
        self.last_kind = "none"

    def _wall(self) -> int:
        # The receipt instant's whole second: one "now" for the whole test.
        return int(self._received().replace(microsecond=0).timestamp())

    def _received(self) -> datetime:
        # The instant the fake fetcher stamps on its response.
        return T0 + timedelta(seconds=self.clock.now)

    def _etag(self, doc: _Doc) -> str | None:
        if not self.validators_offered:
            return None
        tag = f'"{doc.version}.{doc.timestamp}{doc.region}"'
        return f"W/{tag}" if self.weak else tag

    def _lm(self, doc: _Doc) -> str | None:
        if not self.lm_offered:
            return None
        # Each variant its own Last-Modified, a second apart.
        modified = doc.timestamp + (doc.region == "west")
        return _render(datetime.fromtimestamp(modified, UTC), self.date_style)

    def _headers(self, etag: str | None, lm: str | None = None) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.cache_control is not None:
            headers["Cache-Control"] = self.cache_control
        if etag is not None:
            headers["ETag"] = etag
        if lm is not None:
            headers["Last-Modified"] = lm
        if self.date_mode != "none":
            date = self._wall() - (20 if self.date_mode == "stale" else 0)
            headers["Date"] = _render(
                datetime.fromtimestamp(date, UTC), self.date_style
            )
        if self.age is not None:
            headers["Age"] = str(self.age)
        if self.vary_offered:
            headers["Vary"] = "X-Region"
        return headers

    def _request_fields(self) -> dict[str, tuple[str, ...]]:
        return {"x-region": (self.region,)}

    def _url(self) -> str:
        return "direct" if self.hop is None else "moved"

    def _response(
        self, value: _Doc | None, headers: dict[str, str], now: datetime
    ) -> Response[_Doc]:
        """What the fetcher reports: through the redirect, if there is one
        (where only automatic headers can match the target's Vary)."""
        if self.hop is None:
            return Response(value, header_fields(headers), now, now, (), "direct")
        status, cache_control = self.hop
        hop_fields = header_fields(
            {"Cache-Control": cache_control} if cache_control else {}
        )
        return Response(
            value, header_fields(headers), now, now, [Hop(status, hop_fields)], "moved"
        )

    async def _fetch(self, *, validators: Validators | None) -> Response[_Doc]:
        await asyncio.sleep(0)  # let a burst pile up on the in-flight task
        if self.fail_next:
            self.fail_next = False
            self.log.append((validators, {}, None))
            raise ConnectionError("producer down")
        doc = self.published
        if self.vary_offered:
            doc = _Doc(doc.version, doc.timestamp, self.region)  # its variant
        if self.stale_next:
            self.stale_next = False
            # An older edge copy.
            doc = _Doc(doc.version, doc.timestamp - 50, doc.region)
        etag, lm = self._etag(doc), self._lm(doc)
        now = self._received()
        unchanged = validators is not None and (
            (etag is not None and validators.etag == etag)
            or (etag is None and lm is not None and validators.last_modified == lm)
        )
        # Another edge's copy: the same tag, a different Last-Modified.
        redated = _render(
            datetime.fromtimestamp(doc.timestamp + 3600, UTC), self.date_style
        )
        if unchanged and etag is None:
            # Last-Modified alone: the tag-shaped styles collapse to these.
            style = {"bare": "bare", "another": "bare", "redated": "redated"}.get(
                self.style_304, "lm_only"
            )
            headers = {
                "lm_only": {**self._headers(None), "Last-Modified": lm or ""},
                "redated": {**self._headers(None), "Last-Modified": redated},
                "bare": {},
            }[style]
            if self.style_304 == "ageless":
                headers.pop("Age", None)
            self.log.append((validators, headers, None))
            return self._response(None, headers, now)
        if unchanged:
            assert etag is not None
            headers = {
                "full": self._headers(etag, lm),
                # The full headers less the Age: the stored Age must stay
                # (RFC 9111 section 3.2 removes nothing a 304 lacks).
                "ageless": {
                    k: v for k, v in self._headers(etag, lm).items() if k != "Age"
                },
                "validator_only": {"ETag": etag},
                # A CDN weakening the tag (as compression does): selects by
                # weak comparison.
                "weakened": {
                    **self._headers(etag),
                    "ETag": f"W/{etag.removeprefix('W/')}",
                },
                # The opposite: a strong tag for a weak stored one -- selects
                # nothing (a strong validator must match strongly).
                "strengthened": {
                    **self._headers(etag),
                    "ETag": etag.removeprefix("W/"),
                },
                # A matching tag but another Last-Modified: selects only if
                # the tag is strong (a weak one needs every validator).
                "redated": {**self._headers(etag, lm), "Last-Modified": redated},
                "bare": {},
                "another": {"ETag": '"another"', "Cache-Control": "max-age=600"},
            }[self.style_304]
            self.log.append((validators, headers, None))
            return self._response(None, headers, now)
        headers = self._headers(etag, lm)
        self.log.append((validators, headers, doc))
        return self._response(doc, headers, now)

    def _stored_matches(self) -> bool:
        """Whether the stored copy answers the client's current request.

        Only then may its validators make the request conditional.
        """
        return self.stored_vary is None or (
            not self.stored_unknown and self.stored_region == self.region
        )

    def _expect_fresh(self) -> bool:
        if self.stored is None:
            return False
        if not self._stored_matches():
            return False  # drawn for another region (or unknown): no match
        age = self.clock.now - self.stored_at
        if self.stored_lifetime is not None:
            return age < self.stored_lifetime
        return age < self.min_interval and (
            self.stored_cap is None or age < self.stored_cap
        )

    async def _call(self, count: int) -> list[_Doc | BaseException]:
        return await asyncio.gather(
            *(
                self.cache.get(
                    "u",
                    self._fetch,
                    request_fields=self._request_fields(),
                )
                for _ in range(count)
            ),
            return_exceptions=True,
        )

    @rule(
        seconds=st.one_of(
            # Lifetime boundaries (just under / exactly at 5s, 10s and 30s),
            # where an off-by-one or a missed refresh would show.
            st.sampled_from([0.0, 1.0, 4.9, 5.0, 9.9, 10.0, 29.9, 30.0]),
            st.floats(0, 120, allow_nan=False),
        )
    )
    def advance(self, seconds: float) -> None:
        self.clock.now += seconds

    @rule(
        cache_control=st.sampled_from(
            [None, "no-store", "no-cache", "max-age=0", "max-age=5", "max-age=30"]
        ),
        validators=st.booleans(),
        weak=st.booleans(),
        last_modified=st.booleans(),
    )
    def publish(
        self,
        cache_control: str | None,
        validators: bool,
        weak: bool,
        last_modified: bool = False,
    ) -> None:
        self.version += 1
        self.published = _Doc(self.version, self._wall() - 5)
        self.cache_control = cache_control
        self.validators_offered, self.weak = validators, weak
        self.lm_offered = last_modified

    @rule()
    def publish_cacheable(self) -> None:
        """The common real-world shape: fresh for 30s, a strong ETag, full
        304s. Weighted in so store -> expire -> 304 -> fresh again happens.
        """
        self.publish(cache_control="max-age=30", validators=True, weak=False)
        self.style_304, self.date_mode = "full", "now"

    @rule(weak=st.booleans())
    def publish_dated_cacheable(self, weak: bool) -> None:
        """Fresh for 30s with Last-Modified, and a weak tag or none: the shapes
        where Last-Modified decides whether a 304 selects.
        """
        self.publish(cache_control="max-age=30", validators=weak, weak=True)
        self.lm_offered = True
        self.date_mode = "now"

    @rule(ahead=st.sampled_from([2, 10**8]))
    def publish_from_a_fast_clock(self, ahead: int) -> None:
        """A producer clock a little (no NTP) or years (a bug) ahead."""
        self.version += 1
        self.published = _Doc(self.version, self._wall() + ahead)

    @rule()
    def publish_corrected(self) -> None:
        """Back on real time after a fast clock."""
        self.version += 1
        self.published = _Doc(self.version, self._wall())

    @rule(style=_STYLES_304)
    def set_304_style(self, style: str) -> None:
        self.style_304 = style

    @rule(style=st.sampled_from(["rfc850", "asctime", "imf"]))
    def set_date_style(self, style: str) -> None:
        """Send Date and Last-Modified as RFC 850, asctime or IMF-fixdate."""
        self.date_style = style

    @rule(
        date_mode=st.sampled_from(["now", "stale", "none"]),
        age=st.sampled_from([None, None, 5]),
    )
    def set_message_age(self, date_mode: str, age: int | None) -> None:
        """Date current, 20s stale, or missing; maybe an Age."""
        self.date_mode, self.age = date_mode, age

    @rule(vary=st.booleans())
    def set_vary(self, vary: bool) -> None:
        """The producer answers ``Vary: X-Region`` (or stops)."""
        self.vary_offered = vary

    @rule(
        hop=st.sampled_from(
            [
                None,
                (301, None),
                (302, None),
                (301, "max-age=5"),
                (302, "max-age=30"),
                (301, "no-store"),
                (301, "no-cache"),
            ]
        )
    )
    def set_redirect(self, hop: tuple[int, str | None] | None) -> None:
        """The feed moves behind a redirect (or back): its own URL changes."""
        self.hop = hop

    @rule(region=st.sampled_from(["east", "west"]))
    def set_region(self, region: str) -> None:
        """The client's requests carry another region from now on."""
        self.region = region

    @initialize(interval=st.sampled_from([0.0, 10.0]))
    def set_min_interval(self, interval: float) -> None:
        # Fixed for a cache's life, as a handle's rt_min_interval is.
        self.min_interval = interval
        self.cache = FreshnessCache(self.clock, min_interval=interval)

    @rule()
    def fail_next_request(self) -> None:
        self.fail_next = True

    @rule()
    def serve_stale_edge_next(self) -> None:
        self.stale_next = True

    @precondition(lambda self: self.stored is not None and bool(self.stored_lifetime))
    @rule(style=_STYLES_304)
    def lapse_then_call_twice(self, style: str) -> None:
        """Let a declared lifetime lapse, revalidate, and call straight
        again: a selecting 304 must renew it -- with its own Date, Age and
        Cache-Control merged over the stored ones -- for the next call.
        """
        assert self.stored_lifetime is not None
        self.style_304 = style
        # Just past it: the exact instant is float-rounding territory, and
        # the examples pin the boundary itself.
        self.clock.now = self.stored_at + self.stored_lifetime + 0.001
        self.call(count=1)
        self.call(count=1)

    @precondition(lambda self: self.stored is not None and bool(self.stored_lifetime))
    @rule()
    def probe_the_lifetime_edge(self) -> None:
        """Call just before the modelled lifetime ends, then just after: a
        renewal of the wrong length (a stored Age dropped or kept wrongly,
        a field merged that shouldn't be) shows on one side or the other.
        """
        assert self.stored_lifetime is not None
        expiry = self.stored_at + self.stored_lifetime
        self.clock.now = max(self.clock.now, expiry - 0.5)
        self.call(count=1)
        self.clock.now = max(self.clock.now, expiry + 0.5)
        self.call(count=1)

    @rule()
    def renew_through_an_ageless_304(self) -> None:
        """Store a response carrying Age, let it lapse, renew it with a 304
        that has none, and probe the renewal's edges: the stored Age must
        still count (RFC 9111 section 3.2).
        """
        self.date_mode, self.age = "now", 5
        self.publish_cacheable()
        self.vary_offered, self.hop = False, None
        self.call(count=1)
        if self.stored is not None and self.stored_lifetime:
            self.lapse_then_call_twice(style="ageless")
            if self.stored is not None and self.stored_lifetime:
                self.probe_the_lifetime_edge()

    @precondition(lambda self: self.stored is not None and self.vary_offered)
    @rule(style=_STYLES_304)
    def move_region_then_call_twice(self, style: str) -> None:
        """A new region misses the stored copy; a selecting 304 makes it the
        new region's answer, so the very next call is fresh.
        """
        self.style_304 = style
        self.region = "west" if self.region == "east" else "east"
        self.call(count=1)
        self.call(count=1)

    @rule()
    def call_twice(self) -> None:
        """Back to back: a 304 that renewed freshness must answer the next."""
        self.call(count=1)
        self.call(count=1)

    @rule(count=st.integers(1, 4))
    def call(self, count: int) -> None:
        expect_fresh = self._expect_fresh()
        will_fail = self.fail_next and not expect_fresh
        sent = (
            Validators(
                etag=self.stored_etag,
                last_modified=self.stored_lm,
                url=self.stored_url,  # the resource they came from
            )
            if self.stored is not None
            and (self.stored_etag is not None or self.stored_lm is not None)
            and self._stored_matches()
            else None
        )
        self.log = []
        results = asyncio.run(self._call(count))
        if expect_fresh:
            assert self.log == []  # freshness: no request at all
            event(
                f"fresh hit after {self.last_kind}"
                + (" (declared lifetime)" if self.stored_lifetime else "")
            )
            assert all(r == self.stored for r in results)
            return
        # Sharing: a burst costs one request (two when a 304 is re-asked),
        # carrying exactly the stored validators.
        assert self.log and self.log[0][0] == sent
        if will_fail:
            assert len(self.log) == 1
            assert all(isinstance(r, ConnectionError) for r in results)
            return
        assert all(r == results[0] for r in results)
        _, headers, served = self.log[0]
        if served is None and "ETag" not in headers:
            event(
                "304 by Last-Modified alone"
                if "Last-Modified" in headers
                else "304 with no validator"
            )
        if served is None and (
            self._url() != self.stored_url
            or not _model_selects(self.stored_etag, self.stored_lm, headers)
        ):
            # A 304 that identifies nothing -- or speaks for another URL:
            # asked again, unconditionally.
            event(
                "304 from another URL: re-asked"
                if self._url() != self.stored_url
                else f"304 ({self.style_304}) selects nothing: re-asked"
            )
            assert len(self.log) == 2
            assert self.log[1][0] is None and self.log[1][2] is not None
            _, headers, served = self.log[1]
        else:
            assert len(self.log) == 1
        self.last_kind = "200" if served is not None else f"304 ({self.style_304})"
        event(f"request answered {self.last_kind}")
        assert results[0] == self._absorb(headers, served)

    def _absorb(self, headers: dict[str, str], served: _Doc | None) -> _Doc:
        """Apply the cache rules to what the producer served; return the answer."""
        received = self._received()
        date = (
            int(parsedate_to_datetime(_canonical(headers["Date"]) or "").timestamp())
            if "Date" in headers
            else int(received.replace(microsecond=0).timestamp())  # at receipt
        )
        age = int(headers["Age"]) if "Age" in headers else None
        if served is None:
            # A selecting 304: its fields replace the stored ones of the same
            # name; Date always (it is dated at receipt if it had none).
            assert self.stored is not None
            answer = self.stored
            if "Cache-Control" in headers:
                self.stored_cc = headers["Cache-Control"]
            if "ETag" in headers:
                self.stored_etag = headers["ETag"]
            if "Last-Modified" in headers:
                self.stored_lm = _canonical(headers["Last-Modified"])
            # A field the 304 lacks stays -- the stored Age included.
            if "Age" in headers:
                self.stored_age = age
            if "Vary" in headers:
                self.stored_vary = headers["Vary"]
            # It now answers the request that drew it.
            self.stored_region = self.region
            self.stored_unknown = self.hop is not None
            self.stored_date = date
            storable, lifetime, cap = _model_chain(
                _model_lifetime(
                    self.stored_cc, self.stored_date, self.stored_age, received
                ),
                self.hop,
                received,
            )
            if storable:
                self.stored_at, self.stored_lifetime = self.clock.now, lifetime
                self.stored_cap = cap
            else:
                self.stored = None
            return answer
        served_unknown = self.hop is not None
        # RFC 9111 section 4.3.3: a full response replaces the stored one,
        # an older edge copy included.
        if self.stored is not None and served.timestamp < self.stored.timestamp:
            event("older edge copy replaces the stored one")
        storable, lifetime, cap = _model_chain(
            _model_lifetime(headers.get("Cache-Control"), date, age, received),
            self.hop,
            received,
        )
        if not storable:
            self.stored = None
            return served
        if self.hop is not None:
            event(f"stored through a {self.hop[0]} ({self.hop[1]})")
        self.stored = served
        self.stored_cap = cap
        self.stored_url = self._url()
        self.stored_unknown = served_unknown
        self.stored_vary = headers.get("Vary")
        self.stored_region = self.region
        self.stored_cc = headers.get("Cache-Control")
        self.stored_etag = headers.get("ETag")
        self.stored_lm = _canonical(headers.get("Last-Modified"))
        self.stored_date, self.stored_age = date, age
        self.stored_at, self.stored_lifetime = self.clock.now, lifetime
        return served


FreshnessMachine.TestCase.settings = settings(max_examples=600, deadline=None)
TestFreshnessMachine = FreshnessMachine.TestCase


async def _until_waiting() -> None:
    """Let every scheduled request run up to the producer's gate."""
    for _ in range(10):
        await asyncio.sleep(0)


@pytest.mark.parametrize(
    "cache_control", ["no-store", "no-cache", "max-age=0", 'no-cache;"broken']
)
async def test_a_caller_arriving_after_the_request_was_sent_never_shares_it(
    cache_control: str,
) -> None:
    """RFC 9111 sections 5.2.2.4/5: a response that may not be reused can't
    answer any other request -- a caller that came after the request went
    out waits for it, then asks again; one that came before shares it.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    gate = asyncio.Event()
    producer = _Producer(
        [_raw("a", {"Cache-Control": cache_control}), _raw("b", {})], gate=gate
    )
    first = asyncio.ensure_future(cache.get("u", producer))
    before = asyncio.ensure_future(cache.get("u", producer))  # not yet sent
    await _until_waiting()
    assert len(producer.seen) == 1  # sent, and held at the producer
    after = asyncio.ensure_future(cache.get("u", producer))
    await _until_waiting()
    gate.set()
    assert await asyncio.gather(first, before, after) == ["a", "a", "b"]
    assert len(producer.seen) == 2


async def test_a_sent_request_is_never_joined_under_an_eager_task_factory() -> None:
    """An eager task factory sends the request inside ensure_future, before
    ``get`` could register it: it must not become joinable afterwards."""
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)
    try:
        cache: FreshnessCache[str] = FreshnessCache(_Clock())
        gate = asyncio.Event()
        producer = _Producer(
            [_raw("a", {"Cache-Control": "no-store"}), _raw("b", {})], gate=gate
        )
        first = asyncio.ensure_future(cache.get("u", producer))
        assert len(producer.seen) == 1  # already sent
        after = asyncio.ensure_future(cache.get("u", producer))
        await _until_waiting()
        gate.set()
        assert await asyncio.gather(first, after) == ["a", "b"]
        assert len(producer.seen) == 2
        assert not cache._sent
    finally:
        loop.set_task_factory(None)


async def test_a_session_with_middlewares_predicts_unknown_fields() -> None:
    """A middleware may add a header the prediction can't see: any Vary
    then goes unmatched (revalidated), not matched on a guess.
    """
    async with aiohttp.ClientSession() as session:
        assert freshness_module.request_fields(session, "http://p/", {}) == {}
        session._middlewares = (object(),)  # type: ignore[attr-defined]
        assert freshness_module.request_fields(session, "http://p/", {}) is None
    # A trace hook can add headers too, on every aiohttp version.
    async with aiohttp.ClientSession(trace_configs=[aiohttp.TraceConfig()]) as session:
        assert freshness_module.request_fields(session, "http://p/", {}) is None


async def test_fetches_with_other_fields_run_one_at_a_time() -> None:
    """Two callers with different fields: the second waits for the first,
    then finds its answer stored (no Vary) and makes no request at all.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    gate = asyncio.Event()
    producer = _Producer([_raw("a", {"Cache-Control": "max-age=600"})], gate=gate)
    first = asyncio.ensure_future(cache.get("u", producer, request_fields={}))
    other = asyncio.ensure_future(
        cache.get("u", producer, request_fields={"cookie": ("a=1",)})
    )
    await _until_waiting()
    gate.set()
    assert await asyncio.gather(first, other) == ["a", "a"]
    assert len(producer.seen) == 1


async def test_each_set_of_request_fields_shares_its_own_fetch() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    gate = asyncio.Event()
    vary = {"Cache-Control": "max-age=600", "Vary": "Cookie"}
    producer = _Producer(
        [_sent("plain", vary), _sent("west", vary)],
        gate=gate,
    )
    west = {"cookie": ("region=west",)}
    calls = [
        asyncio.ensure_future(cache.get("u", producer, request_fields=fields))
        for fields in ({}, {}, west, west)
    ]
    await _until_waiting()
    gate.set()
    assert await asyncio.gather(*calls) == ["plain", "plain", "west", "west"]
    assert len(producer.seen) == 2


def _hop(status: int = 301, **headers: str) -> Hop:
    """A redirect with these response headers (``_`` for ``-`` in names)."""
    return Hop(
        status, header_fields({k.replace("_", "-"): v for k, v in headers.items()})
    )


@pytest.mark.parametrize(
    ("hops", "final", "lifetime"),
    [
        ([_hop(Cache_Control="max-age=60")], "max-age=600", 60.0),  # shortest
        ([_hop(Cache_Control="max-age=6000")], "max-age=600", 600.0),
        # A 301 declaring nothing counts as min_interval (100 here)...
        ([_hop()], "max-age=600", 100.0),
        # ...never longer than another link declared.
        ([_hop(Cache_Control="max-age=60"), _hop()], "max-age=600", 60.0),
        # A declared 0 (no-cache) survives a hop declaring nothing.
        ([_hop()], "no-cache", 0.0),
        # A 302 or 307 with no freshness of its own may not be reused.
        ([_hop(302)], "max-age=600", 0.0),
        ([_hop(307)], "max-age=600", 0.0),
        ([_hop(302, Cache_Control="max-age=60")], "max-age=600", 60.0),
    ],
)
async def test_a_redirect_chain_is_reused_only_as_long_as_every_hop(
    hops: list[Hop], final: str, lifetime: float
) -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock(), min_interval=100.0)
    fields = header_fields({"Cache-Control": final})
    response = Response("a", fields, T0, T0, hops)
    await cache.get("u", _Producer([response]))
    assert cache._entries["u"].lifetime == lifetime


async def test_a_redirect_dated_at_receipt_goes_stale_exactly_at_its_lifetime() -> None:
    """A 301 carrying max-age=5 and no Date, received 0.75 s past a whole
    second, is dated at that second (cut, not rounded): its initial age is
    0.75 s, so the chain is fresh 4.25 s on less a moment and stale at
    exactly 4.25 s (fresh only while lifetime > age). Every value is exact
    in binary floating point. Found by the state machine once its model
    took the apparent age in float epoch seconds, whose rounding read a
    response stale at its lifetime as still fresh."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    received = T0 + timedelta(seconds=1.75)
    fields = header_fields({"Cache-Control": "max-age=30"})
    hops = [_hop(Cache_Control="max-age=5")]
    producer = _Producer(
        [
            Response("a", fields, received, received, hops),
            Response("b", fields, received, received, hops),
        ]
    )
    clock.now = 1.75
    assert await cache.get("u", producer) == "a"
    assert cache._entries["u"].lifetime == 4.25
    clock.now = 5.75
    assert await cache.get("u", producer) == "a"
    clock.now = 6.0
    assert await cache.get("u", producer) == "b"


async def test_min_interval_never_reuses_past_a_lifetime_the_chain_declared() -> None:
    """A bare 301 to a no-cache feed declares nothing as a chain, but the
    target's no-cache still binds: min_interval doesn't reuse it."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock, min_interval=30)
    fields = header_fields({"Cache-Control": "no-cache"})
    producer = _Producer(
        [
            Response("a", fields, T0, T0, [_hop()]),
            Response("b", fields, T0, T0, [_hop()]),
        ]
    )
    assert await cache.get("u", producer) == "a"
    clock.now = 1.0
    assert await cache.get("u", producer) == "b"


async def test_a_redirect_that_may_not_be_stored_keeps_nothing() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = header_fields({"Cache-Control": "max-age=600"})
    hops = [_hop(Cache_Control="no-store")]
    producer = _Producer(
        [
            Response("a", fields, T0, T0, hops),
            Response("b", fields, T0, T0, hops),
        ]
    )
    assert await cache.get("u", producer) == "a"
    assert "u" not in cache._entries
    assert await cache.get("u", producer) == "b"


async def test_request_fields_merge_as_aiohttp_sends() -> None:
    """A handle header replaces the session's whatever its case, a later
    spelling replaces an earlier one, and cookies are sorted by name: the
    explicit header parsed, with the jar's replacing a same-named one (as
    aiohttp rewrites it).
    """
    url = "http://feed.example/rt"
    async with aiohttp.ClientSession(
        headers={"X-Api-Key": "session", "Cookie": "z=1; a=0"},
        cookie_jar=aiohttp.CookieJar(unsafe=True),
    ) as session:
        session.cookie_jar.update_cookies({"a": "2"}, URL(url))
        fields = freshness_module.request_fields(
            session, url, {"x-api-key": "first", "X-API-KEY": "last"}
        )
        # A multidict repeating a name sends it once, its first value
        # (get_withholding sends dict(headers)).
        repeated = freshness_module.request_fields(
            session, url, CIMultiDict([("X-Tag", "a"), ("X-Tag", "b")])
        )
    assert fields["x-api-key"] == ("last",)
    assert fields["cookie"] == ("a=2", "z=1")
    assert repeated["x-tag"] == ("a",)


_PLAIN = ("a=1", "z=1")


@pytest.mark.parametrize(
    ("explicit", "jar", "expected"),
    [
        # The jar's cookie replaces the explicit one of its name.
        ([("Cookie", "z=1; a=0")], {"a": "1"}, _PLAIN),
        ([("Cookie", "a=0; z=1")], {}, ("a=0", "z=1")),
        ([], {"a": "1", "z": "1"}, _PLAIN),
        # A repeated name keeps its last value once rewritten...
        ([("Cookie", "a=0; a=1")], {"z": "1"}, _PLAIN),
        # ...and both when nothing rewrites the header.
        ([("Cookie", "a=0; a=1")], {}, ("a=0", "a=1")),
        # A name repeated in a multidict goes once, its first value
        # (dict(headers), as get_withholding sends them)...
        ([("Cookie", "a=1"), ("Cookie", "b=2")], {"z": "1"}, _PLAIN),
        # ...which every spelling of it reads.
        ([("Cookie", "b=2"), ("cookie", "a=1")], {"z": "1"}, ("b=2", "z=1")),
        ([("Cookie", "")], {"a": "1", "z": "1"}, _PLAIN),
        ([("Cookie", "a=1;")], {"z": "1"}, _PLAIN),
        # A gap before a pair: aiohttp 3.10 stops reading there, later
        # versions read on.
        ([("Cookie", "a=1;; z=0")], {"z": "1"}, None),
        ([("Cookie", "x=1;;y=2")], {"z": "1"}, None),
        ([("Cookie", "; a=1")], {"z": "1"}, None),
        # aiohttp's versions read these differently: unknown.
        ([("Cookie", "path=/x; a=1")], {"z": "1"}, None),
        ([("Cookie", "$Version=1; a=1")], {"z": "1"}, None),
        ([("Cookie", 'a="1"')], {"z": "1"}, None),
        ([("Cookie", "flag; a=1")], {"z": "1"}, None),
        ([("Cookie", "a = 1")], {"z": "1"}, None),
        ([("Cookie", "a=1 2")], {"z": "1"}, None),
    ],
)
async def test_predicted_cookies_are_the_ones_aiohttp_sends(
    explicit: list[tuple[str, str]],
    jar: dict[str, str],
    expected: tuple[str, ...] | None,
) -> None:
    """The prediction is what goes on the wire, in this aiohttp: a stored
    response varying by Cookie must never answer a request sending others.
    """
    sent: list[list[str]] = []

    async def record(request: web.Request) -> web.Response:
        sent.append(request.headers.getall("Cookie", []))
        return web.Response()

    app = web.Application()
    app.router.add_get("/rt", record)
    async with TestServer(app) as server:
        url = str(server.make_url("/rt"))
        async with aiohttp.ClientSession(
            cookie_jar=aiohttp.CookieJar(unsafe=True)
        ) as session:
            session.cookie_jar.update_cookies(jar, URL(url))
            headers = CIMultiDict(explicit)
            fields = freshness_module.request_fields(session, url, headers)
            async with get_withholding(
                session, url, params={}, headers=headers, total=None, secret=None
            ):
                pass
    if expected is None:
        assert fields is None
        return
    assert fields is not None
    assert fields.get("cookie", ()) == expected
    assert freshness_module._cookie_pairs(sent[0]) == expected


async def test_a_304_from_another_resource_selects_nothing() -> None:
    """The stored copy came from /u; a redirect now lands on /v, whose 304
    matches the forwarded ETag by coincidence. Entity tags identify one
    resource's representations (RFC 9110 section 8.8.3): the cache asks
    again, unconditionally, and stores what /v sends.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    tag = header_fields({"ETag": '"1"', "Cache-Control": "max-age=0"})
    producer = _Producer(
        [
            Response("old", tag, T0, T0, url="https://p/u"),
            Response(None, tag, T0, T0, [_hop()], url="https://p/v"),
            Response("new", tag, T0, T0, [_hop()], url="https://p/v"),
        ]
    )
    assert await cache.get("u", producer) == "old"
    assert await cache.get("u", producer) == "new"
    assert producer.seen == [None, Validators('"1"', None, "https://p/u"), None]


async def test_a_redirects_vary_counts_like_the_targets() -> None:
    """A 302 varying by Cookie answers only matching requests."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = header_fields({"Cache-Control": "max-age=600"})
    hops = [_hop(302, Cache_Control="max-age=600", Vary="Cookie")]
    producer = _Producer(
        [
            Response("east", fields, T0, T0, hops),
            Response("west", fields, T0, T0, hops),
        ]
    )
    east, west = {"cookie": ("r=east",)}, {"cookie": ("r=west",)}
    assert await cache.get("u", producer, request_fields=east) == "east"
    assert await cache.get("u", producer, request_fields=east) == "east"
    assert await cache.get("u", producer, request_fields=west) == "west"


async def test_an_abandoned_shared_failure_is_never_logged() -> None:
    """Every caller timed out, then the shared fetch failed: nobody can be
    told, and the loop's exception handler hears nothing either."""
    reports: list[str] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(
        lambda _loop, context: reports.append(context["message"])
    )
    try:
        cache: FreshnessCache[str] = FreshnessCache(_Clock())
        gate = asyncio.Event()
        producer = _Producer([ConnectionError("down")], gate=gate)
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.01):
                await cache.get("u", producer)
        gate.set()
        for _ in range(10):
            await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(None)
    assert reports == []


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
async def test_request_fields_predict_session_auth() -> None:
    async with aiohttp.ClientSession(auth=aiohttp.BasicAuth("u", "p")) as session:
        fields = freshness_module.request_fields(session, "http://feed.example/", {})
        explicit = freshness_module.request_fields(
            session, "http://feed.example/", {"Authorization": "Bearer x"}
        )
    assert fields["authorization"] == (aiohttp.BasicAuth("u", "p").encode(),)
    assert explicit["authorization"] == ("Bearer x",)


async def test_a_redirects_vary_is_replaced_never_accumulated() -> None:
    """Each 304 through a redirect varying by Accept-Encoding brings that
    Vary again: it replaces the hops' Vary, never piles onto the stored
    fields -- and a later direct response drops it entirely.
    """
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    target = header_fields({"ETag": '"1"', "Cache-Control": "max-age=0"})
    hops = [_hop(301, Cache_Control="max-age=3600", Vary="Accept-Encoding")]
    responses = [Response("a", target, T0, T0, hops, url="https://p/b")]
    responses += [
        Response(None, target, T0, T0, hops, url="https://p/b") for _ in range(5)
    ]
    producer = _Producer(responses)
    for _ in range(6):
        assert await cache.get("u", producer) == "a"
    entry = cache._entries["u"]
    assert entry.first_hop_vary == ("Accept-Encoding",)
    assert "vary" not in entry.fields
    producer.queue.append(Response(None, target, T0, T0, (), url="https://p/b"))
    await cache.get("u", producer)
    assert entry.first_hop_vary == ()
    assert not entry.redirected


async def test_a_304s_own_vary_replaces_the_stored_one() -> None:
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw("a", {"ETag": '"1"', "Cache-Control": "max-age=0", "Vary": "Accept"}),
            _raw(
                None,
                {"ETag": '"1"', "Cache-Control": "max-age=600", "Vary": "X-Region"},
            ),
            _raw("b", {}),
        ]
    )
    await cache.get("u", producer)
    await cache.get("u", producer)
    assert cache._entries["u"].fields["vary"] == ("X-Region",)
    assert await cache.get("u", producer, request_fields={"x-region": ("w",)}) == "b"


@pytest.mark.parametrize(
    ("sent", "upcoming", "reused"),
    [
        # aiohttp's own Accept-Encoding on every hop: confirmed.
        ({}, {}, True),
        # The client set it -- the same on both sides, or not.
        ({"accept-encoding": ("br",)}, {"accept-encoding": ("br",)}, True),
        ({}, {"accept-encoding": ("br",)}, False),
    ],
)
async def test_a_redirected_response_matches_vary_on_automatic_headers(
    sent: dict[str, tuple[str, ...]], upcoming: dict[str, tuple[str, ...]], reused: bool
) -> None:
    """Through a redirect only the automatic headers can be confirmed: a
    Vary: Accept-Encoding (nginx, Cloudflare) still lets a redirected feed
    be reused, a Vary on anything else never does."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = header_fields({"Cache-Control": "max-age=60", "Vary": "Accept-Encoding"})
    hops = [_hop(301, Cache_Control="max-age=3600")]
    producer = _Producer(
        [
            Response("a", fields, T0, T0, hops),
            Response("b", fields, T0, T0, hops),
        ]
    )
    await cache.get("u", producer, request_fields=sent)
    assert await cache.get("u", producer, request_fields=upcoming) == (
        "a" if reused else "b"
    )
    other = FreshnessCache[str](_Clock())
    cookie = header_fields({"Cache-Control": "max-age=60", "Vary": "Cookie"})
    second = _Producer(
        [
            Response("a", cookie, T0, T0, hops),
            Response("b", cookie, T0, T0, hops),
        ]
    )
    await other.get("u", second)
    assert await other.get("u", second) == "b"


async def test_a_no_store_request_never_updates_the_stored_response() -> None:
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "max-age=10", "ETag": '"1"'}),
            _raw(None, {"Cache-Control": "max-age=600", "ETag": '"1"'}),
        ]
    )
    await cache.get("u", producer)
    clock.now = 20.0
    no_store = {"cache-control": ("no-store",)}
    assert await cache.get("u", producer, request_fields=no_store) == "a"
    assert cache._entries["u"].fields["cache-control"] == ("max-age=10",)


def test_repeated_cookie_names_keep_their_order() -> None:
    """``a=2; a=1`` and ``a=1; a=2`` differ: a server may read the first."""
    pairs = freshness_module._cookie_pairs
    assert pairs(["a=2; a=1"]) != pairs(["a=1; a=2"])


def test_a_bare_cookie_differs_from_an_empty_value() -> None:
    """``a`` and ``a=`` are different cookies (RFC 6265bis: an empty name
    with value ``a``, against name ``a`` with an empty value)."""
    pairs = freshness_module._cookie_pairs
    assert pairs(["a"]) != pairs(["a="])
    assert pairs(["b=1; a"]) == ("a", "b=1")


def test_bare_cookies_keep_their_order() -> None:
    """``p; q`` and ``q; p`` differ: both parts are cookies with an empty
    name (RFC 6265bis), so a server reading the first sees another value --
    as for explicit empty names, and among them."""
    pairs = freshness_module._cookie_pairs
    assert pairs(["p; q"]) != pairs(["q; p"])
    assert pairs(["=x; =y"]) != pairs(["=y; =x"])
    assert pairs(["q; =x; p"]) == ("q", "=x", "p")
    assert pairs(["b=1; q; a=2; p"]) == ("q", "p", "a=2", "b=1")


async def test_a_request_max_age_edge_is_inclusive() -> None:
    """``max-age=N`` accepts a response exactly N seconds old."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer([_raw("a", {"Cache-Control": "max-age=600"}), _raw("b", {})])
    await cache.get("u", producer)
    clock.now = 10.0
    asked = {"cache-control": ("max-age=10",)}
    assert await cache.get("u", producer, request_fields=asked) == "a"


async def test_a_no_store_request_keeps_the_existing_entry() -> None:
    """Not storing the new response doesn't drop the one already stored."""
    clock = _Clock()
    cache: FreshnessCache[str] = FreshnessCache(clock)
    producer = _Producer(
        [
            _raw("a", {"Cache-Control": "max-age=10"}),
            _raw("b", {"Cache-Control": "max-age=600"}),
        ]
    )
    await cache.get("u", producer)
    clock.now = 20.0
    assert (
        await cache.get("u", producer, request_fields={"cache-control": ("no-store",)})
        == "b"
    )
    assert cache._entries["u"].value == "a"


async def test_the_first_redirects_vary_matches_the_original_request() -> None:
    """A cacheable 301 varying by X-Region answered the original request,
    the predicted one: the same region reuses the chain, another asks."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    fields = header_fields({"Cache-Control": "max-age=600"})
    hops = [_hop(301, Cache_Control="max-age=3600", Vary="X-Region")]
    east = {"x-region": ("east",)}
    producer = _Producer(
        [
            Response("a", fields, T0, T0, hops),
            Response("b", fields, T0, T0, hops),
        ]
    )
    await cache.get("u", producer, request_fields=east)
    assert await cache.get("u", producer, request_fields=east) == "a"
    assert await cache.get("u", producer, request_fields={"x-region": ("west",)}) == "b"


async def test_a_full_response_always_replaces_the_stored_one() -> None:
    """RFC 9111 section 4.3.3: after a conditional request the cache MUST
    use the full response -- even an older edge copy replaces a newer
    stored one."""
    cache: FreshnessCache[str] = FreshnessCache(_Clock())
    producer = _Producer(
        [
            _raw("newer", {"Cache-Control": "max-age=0", "ETag": '"2"'}),
            _raw("older", {"Cache-Control": "max-age=600", "ETag": '"1"'}),
        ]
    )
    assert await cache.get("u", producer) == "newer"
    assert await cache.get("u", producer) == "older"
    assert cache._entries["u"].value == "older"


# -- Unicode case folding never reads a date --------------------------------------

# Python's re folds case over Unicode: these match an ASCII letter under
# IGNORECASE (enumerated over every code point for the letters of the day and
# month names and GMT).
_LONG_S, _DOTTED_I, _DOTLESS_I = chr(0x17F), chr(0x130), chr(0x131)
_CASE_VARIANTS = {"s": _LONG_S, "S": _LONG_S, "i": _DOTTED_I + _DOTLESS_I}
_DATED = [
    "Sat, 01 Aug 2026 13:00:00 GMT",
    "Fri, 31 Jul 2026 13:00:00 GMT",
    "Saturday, 01-Aug-26 13:00:00 GMT",
    "Wednesday, 29-Jul-26 13:00:00 GMT",
    "Sat Aug  1 13:00:00 2026",
    "Tue, 01 Sep 2026 13:00:00 GMT",
]


@given(data=st.data())
def test_a_unicode_case_variant_of_a_name_is_no_http_date(data: st.DataObject) -> None:
    """RFC 9110 section 5.6.7: the names are ASCII ("case-sensitive" in
    the grammar, case-insensitive in practice): U+017F, a long s, is no
    "s", so a long-s "Sat" is no Sat and the Expires is invalid -- in the
    past (RFC 9111 section 5.3)."""
    date_text = data.draw(st.sampled_from(_DATED))
    positions = [i for i, char in enumerate(date_text) if char in _CASE_VARIANTS]
    position = data.draw(st.sampled_from(positions))
    variant = data.draw(st.sampled_from(_CASE_VARIANTS[date_text[position]]))
    spoofed = date_text[:position] + variant + date_text[position + 1 :]
    assert freshness_module._http_date(spoofed, T0) is None
    assert freshness_module._http_date(date_text, T0) is not None
    assert _fresh({"Date": _http(T0), "Expires": spoofed}) == Freshness(0.0)


# -- quoted-string: read left to right ---------------------------------------------


def _reference_quoted_string(text: str) -> bool:
    """RFC 9110 section 5.6.4, scanned a character at a time."""
    if len(text) < 2 or text[0] != '"':
        return False

    def visible(char: str) -> bool:
        return char == "\t" or not (char < " " or char == "\x7f")

    index = 1
    while index < len(text):
        char = text[index]
        if char == '"':
            return index == len(text) - 1
        if char == "\\":
            if index + 1 >= len(text) or not visible(text[index + 1]):
                return False
            index += 2
            continue
        if not visible(char):
            return False
        index += 1
    return False


@given(
    st.lists(
        # Each edge of the excluded control ranges, and its neighbours.
        st.sampled_from(
            [*'"\\a =!#[]~', "\xe9", "\x80", *"\x00\x01\x08\t\n\x0b\x1f\x7f"]
        ),
        max_size=8,
    ).map(lambda chars: '"' + "".join(chars))
)
def test_a_directive_argument_is_a_quoted_string_exactly_by_the_grammar(
    arg: str,
) -> None:
    parsed = freshness_module._directive(f"ext={arg}")
    is_token = freshness_module._TOKEN.fullmatch(arg) is not None
    assert (parsed is not None) == (is_token or _reference_quoted_string(arg))


@pytest.mark.parametrize(
    "glued",
    [
        r'ext="a\\"x\\""',  # the pair ends the backslash; x is outside
        r'ext="a\\"x',
        r'ext="\\"\\""',
    ],
)
def test_text_glued_after_a_closing_quote_makes_the_field_malformed(glued: str) -> None:
    """``"a\\"`` closes after its escaped backslash: what follows is outside
    any quoted-string, so the element breaks the grammar and the freshness
    is invalid -- stale now, the max-age beside it notwithstanding."""
    assert _fresh({"Cache-Control": f"max-age=60, {glued}"}) == Freshness(0.0)


def test_an_escaped_backslash_inside_a_quoted_string_is_fine() -> None:
    assert _fresh({"Cache-Control": r'ext="a\\b\"c", max-age=60'}) == Freshness(60.0)


@given(
    st.lists(st.sampled_from([*'"\\a 6', *"\t\n\x0b\x1f\x7f"]), max_size=8).map(
        lambda chars: '"' + "".join(chars)
    )
)
def test_a_max_age_counts_only_beside_a_well_formed_quoted_argument(arg: str) -> None:
    """The whole path, split then each directive: a max-age beside an
    extension argument counts exactly when the argument is a quoted-string;
    a malformed element makes the response stale (RFC 9111 section 4.2.1).
    Whitespace around an element is OWS, not part of it."""
    well_formed = _reference_quoted_string(arg.strip(" \t"))
    expected = Freshness(60.0) if well_formed else Freshness(0.0)
    assert _fresh({"Cache-Control": f"max-age=60, ext={arg}"}) == expected


@pytest.mark.parametrize(
    ("argument", "lifetime"),
    [('"60"', 60.0), (r'"6\0"', 60.0), (r'"\6\0"', 60.0), (r'"6\"', None)],
)
def test_a_quoted_max_age_reads_its_quoted_pairs(
    argument: str, lifetime: float | None
) -> None:
    """RFC 9111 section 5.2: a recipient reads max-age="60" as 60; a
    quoted-pair stands for its character, so "6\\0" is 60 too."""
    freshness = _fresh({"Cache-Control": f"max-age={argument}"})
    assert freshness == (
        Freshness(lifetime) if lifetime is not None else Freshness(0.0)
    )


@pytest.mark.parametrize("code", [*range(0x00, 0x22), 0x5C, *range(0x7E, 0x82), 0xFF])
@pytest.mark.parametrize("form", ['"{}"', '"\\{}"'], ids=["qdtext", "quoted-pair"])
def test_each_character_is_qdtext_or_quotable_by_the_grammar(
    code: int, form: str
) -> None:
    """Every control character, the edges around them, and backslash and
    DQUOTE themselves -- alone, and after a backslash."""
    arg = form.format(chr(code))
    parsed = freshness_module._directive(f"ext={arg}")
    assert (parsed is not None) == _reference_quoted_string(arg)


@pytest.mark.parametrize("etag", ['"v\udcff1"', 'W/"\udc80"', '"ok\udcc3\udca9"'])
def test_an_etag_holding_bytes_that_werent_utf8_validates_nothing(etag: str) -> None:
    """aiohttp decodes such bytes as lone surrogates and drops them when it
    sends the header, so If-None-Match would name another entity-tag -- one
    a 304 could answer for a representation never stored."""
    assert _validators({"ETag": etag}) is None


def test_an_etag_holding_utf8_text_still_validates() -> None:
    """Decoded UTF-8 goes back out as the same bytes."""
    validators = _validators({"ETag": '"caf\u00e9"'})
    assert validators is not None
    assert validators.request_headers()["If-None-Match"] == '"caf\u00e9"'
