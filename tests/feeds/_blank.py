"""The blank rule, restated for test oracles: characters at or below U+0020."""

from __future__ import annotations

_AT_OR_BELOW_SPACE = "".join(chr(code) for code in range(0x21))


def is_blank(text: str) -> bool:
    """Whether ``text`` is nothing but characters at or below U+0020."""
    return all(ord(char) <= 0x20 for char in text)


def trim(text: str) -> str:
    """``text`` without the characters at or below U+0020 around it."""
    return text.strip(_AT_OR_BELOW_SPACE)


def as_read(text: str) -> str | None:
    """``text`` as every feed reads a value: trimmed, and None when blank."""
    return None if is_blank(text) else trim(text)
