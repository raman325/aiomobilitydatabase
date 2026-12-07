"""feed_url_problem: the library's own rule for a URL it would refuse."""

from __future__ import annotations

import pytest

from aiomobilitydatabase.feeds import SourceConnectionError, feed_url_problem
from aiomobilitydatabase.feeds._urls import _require_http_url


@pytest.mark.parametrize(
    ("url", "reason"),
    [
        ("https://example.com/gbfs.json", None),
        ("http://example.com/gtfs.zip", None),
        ("https://user:secret@example.com/rt.pb", None),
        ("ftp://example.com/gtfs.zip", "unsupported URL scheme"),
        ("not a url", "unsupported URL scheme"),
        ("https:///path", "the URL names no host"),
        ("https://[::1", "the URL doesn't parse"),
        (
            "https://u:p\x01w@example.com/",
            "the URL's credentials hold a control character",
        ),
        ("https://us:er:x@example.com/", None),
        ("\ud800", "the URL isn't UTF-8 text"),
    ],
)
def test_feed_url_problem_says_why_a_url_is_refused(
    url: str, reason: str | None
) -> None:
    assert feed_url_problem(url) == reason


@pytest.mark.parametrize(
    "url", ["ftp://secret.example.com/x", "https://u:p\x01w@secret.example.com/"]
)
def test_the_reason_never_shows_the_url(url: str) -> None:
    reason = feed_url_problem(url)
    assert reason is not None
    assert "secret" not in reason


def test_a_non_string_is_a_type_error() -> None:
    with pytest.raises(TypeError, match="url must be a str"):
        feed_url_problem(b"https://example.com/")  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com/x",
        "ftp://example.com/x",
        "https:///x",
        "https://[::1",
        "https://u:p\x01w@example.com/",
        "\ud800",
    ],
)
def test_it_is_the_rule_the_library_applies_to_a_feed_url(url: str) -> None:
    reason = feed_url_problem(url)
    if reason is None:
        _require_http_url(url, "a feed")
    else:
        with pytest.raises(SourceConnectionError, match=reason):
            _require_http_url(url, "a feed")
