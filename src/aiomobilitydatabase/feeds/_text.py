"""The one reading of blank and trimmed text, shared by every feed parser."""

from __future__ import annotations

# Around a value, what GTFS's "extra spaces" are trimmed as: every character
# at or below U+0020 -- as MobilityData's validator trims (Java's
# String.trim) -- and never other Unicode whitespace, which is the value's:
# a name of U+3000 alone is that name, and U+00A0 before a number no space.
# One set for GTFS, GTFS-RT and GBFS alike, for blank and for trimmed.
_TRIMMED = "".join(map(chr, range(0x21)))


def _trim(text: str) -> str:
    """Return ``text`` without the characters at or below U+0020 around it."""
    return text.strip(_TRIMMED)


def plain_text(value: object) -> str | None:
    """Return a string value as read: trimmed, or None when it is no text.

    The one reading of a text value in GTFS, GTFS-RT and GBFS alike, the
    static reader's: the characters at or below U+0020 around a value
    (:func:`_trim`'s, controls included) are no part of it -- GTFS asks
    producers to remove extra spaces because "many parsers consider the
    spaces to be part of the value, which may cause errors" -- so a
    realtime ``" S1"`` names the static stop ``"S1"``. That holds for
    every value: an id, a token (a date, a time, a version, a vocabulary
    value, a language tag, a media type) and free text alike, which
    keeps the spacing inside it.

    Blank is no text: a value of nothing but those characters means what
    an empty or absent one does -- no name, no id, no parent station, no
    start time -- as a static cell of them reads empty. Other Unicode
    whitespace (U+00A0, U+3000) is the value's, as in a static cell. A
    value that isn't a string (``None``; ``bytes`` upb hands back for a
    proto2 string that isn't UTF-8) is no text either.
    """
    if not isinstance(value, str):
        return None
    return _trim(value) or None
