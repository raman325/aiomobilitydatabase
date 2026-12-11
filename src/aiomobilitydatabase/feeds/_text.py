"""The one reading of blank text, shared by every feed parser."""

from __future__ import annotations


def plain_text(value: object) -> str | None:
    """Return a string value as written, or None when it is no text.

    Blank is no text: a value of nothing but whitespace (``str.isspace``'s,
    Unicode spaces included) means what an empty or absent one does -- no
    name, no id, no parent station, no start time -- in GTFS, GTFS-RT and
    GBFS alike. GTFS asks producers to remove extra spaces because "many
    parsers consider the spaces to be part of the value"; read as a value,
    spaces alone would be one that names nothing, yet is not missing. A
    value that isn't a string (``None``; ``bytes`` upb hands back for a
    proto2 string that isn't UTF-8) is no text either. Text with content
    is kept as the feed gives it, spacing included.
    """
    return value if isinstance(value, str) and value.strip() else None


def trimmed_text(value: object) -> str | None:
    """Return the text :func:`plain_text` keeps, without whitespace around it.

    For a value read as one token -- a date, a time -- where whitespace
    around it is no part of it: the same whitespace :func:`plain_text`
    calls blank, so a blank value is None here too.
    """
    text = plain_text(value)
    return None if text is None else text.strip()
