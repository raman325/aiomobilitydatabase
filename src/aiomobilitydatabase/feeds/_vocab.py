"""Spec enumerations at the model boundary: unknown values become None.

Shared by the GTFS-RT and GBFS layers (protobuf-free, so GBFS keeps working
without the ``feeds`` extra), as the static side's ``_enum_or_none`` is for
GTFS's integer vocabularies.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from ._text import plain_text


def vocab_or_none[StrEnumT: StrEnum](
    enum_cls: type[StrEnumT], name: Any
) -> StrEnumT | None:
    """Return the member named ``name``, or None for any other value.

    Each spec adds members over time (protobuf bindings and GBFS minor
    versions alike), so a value the model enum doesn't know -- from a feed
    newer than this library -- degrades to None ("unknown"), never raises;
    so does a value that is no string at all. The name is read as every
    value is (:func:`~._text.plain_text`): " docked" is ``docked``.
    """
    if (text := plain_text(name)) is None:
        return None
    try:
        return enum_cls(text)
    except ValueError:
        return None
