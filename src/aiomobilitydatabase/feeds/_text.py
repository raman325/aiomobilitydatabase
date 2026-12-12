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
    """Return a string value as written, or None when it is no text.

    Blank is no text: a value of nothing but characters at or below
    U+0020 (:func:`_trim`'s, controls included) means what an empty or
    absent one does -- no name, no id, no parent station, no start time
    -- in GTFS, GTFS-RT and GBFS alike, as a static cell of them reads
    empty. GTFS asks producers to remove extra spaces because "many
    parsers consider the spaces to be part of the value"; read as a
    value, spaces alone would be one that names nothing, yet is not
    missing. Other Unicode whitespace (U+00A0, U+3000) is the value's, as
    in a static cell. A value that isn't a string (``None``; ``bytes`` upb
    hands back for a proto2 string that isn't UTF-8) is no text either.
    Text with content is kept as the feed gives it, spacing included.
    """
    return value if isinstance(value, str) and _trim(value) else None


def trimmed_text(value: object) -> str | None:
    """Return the text :func:`plain_text` keeps, without what is trimmed around it.

    For a value read as one token -- a date, a time -- where characters at
    or below U+0020 around it are no part of it, as around a static cell:
    the same ones :func:`plain_text` calls blank, so a blank value is None
    here too.
    """
    text = plain_text(value)
    return None if text is None else _trim(text)
