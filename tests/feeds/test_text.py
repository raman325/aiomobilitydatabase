"""The one reading of blank and trimmed text, for every feed parser."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

from aiomobilitydatabase.feeds._language import is_preferred_language, language_tag
from aiomobilitydatabase.feeds._text import plain_text, trimmed_text

# Characters a value can carry: the ones at or below U+0020 (controls
# included), other Unicode whitespace, and content.
_CHARS = st.sampled_from(
    [chr(code) for code in range(0x21)] + ["\u00a0", "\u3000", "\u2028", "a", "0"]
)


def _around(text: str) -> int:
    """How many characters at or below U+0020 lead ``text``."""
    return next((i for i, char in enumerate(text) if ord(char) > 0x20), len(text))


@given(st.text(_CHARS, max_size=8))
def test_blank_is_nothing_but_characters_at_or_below_u0020(value: str) -> None:
    """One definition of blank for GTFS, GTFS-RT and GBFS: the static
    reader's (MobilityData's validator trims every character at or below
    U+0020, Java's String.trim). Other Unicode whitespace is the value's:
    U+3000 alone is a name, as it is in stops.txt."""
    blank = all(ord(char) <= 0x20 for char in value)
    assert (plain_text(value) is None) is blank
    assert plain_text(value) == (None if blank else value)  # kept as written


@given(st.text(_CHARS, max_size=8))
def test_trimmed_text_drops_only_those_characters_around_it(value: str) -> None:
    """Trimming takes the same characters off each end, and nothing else."""
    trimmed = trimmed_text(value)
    if all(ord(char) <= 0x20 for char in value):
        assert trimmed is None
        return
    start = _around(value)
    end = len(value) - _around(value[::-1])
    assert trimmed == value[start:end]


def test_a_non_string_is_no_text() -> None:
    assert plain_text(None) is None
    assert plain_text(b"S1") is None
    assert trimmed_text(7) is None


def test_a_language_tag_is_read_trimmed() -> None:
    """A language tag is one token: the shared trim applies, so " en" is
    English wherever a tag is read; a blank tag is no tag. Other Unicode
    whitespace is the tag's, which then names no language this library
    prefers."""
    assert language_tag(" en-US\t") == "en-US"
    assert language_tag("\x01") is None
    assert language_tag(None) is None
    assert is_preferred_language(" en")
    assert is_preferred_language("\ten_US\n")
    assert not is_preferred_language("\u3000en")
    assert not is_preferred_language(" ")
