"""The language the library prefers text in, shared by GTFS-RT and GBFS."""

from __future__ import annotations

from ._text import trimmed_text
from .const import GBFS_LANGUAGE_PREFERENCE


def language_tag(value: object) -> str | None:
    """Return a language tag as read, wherever one is: trimmed, or None.

    A tag is one token, so it is read trimmed by the shared rule
    (:func:`~._text.trimmed_text`): " en" is "en", and a blank tag is no
    tag (None), as an absent one.
    """
    return trimmed_text(value)


def is_preferred_language(tag: object) -> bool:
    """Return True if a language tag names the preferred language.

    The tag is read as :func:`language_tag` reads it. BCP 47 tags ignore
    case, and a tag names its language by its primary subtag ("en-US" is
    English); "en_US", common though not BCP 47, reads the same way.
    """
    text = language_tag(tag)
    return (
        text is not None
        and text.replace("_", "-").split("-")[0].casefold() == GBFS_LANGUAGE_PREFERENCE
    )
