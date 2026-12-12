"""The one reading of a number written as text, shared by every feed parser."""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from decimal import (
    MAX_EMAX,
    MIN_EMIN,
    ROUND_HALF_EVEN,
    Context,
    Decimal,
    InvalidOperation,
)

from ._text import _trim

# ASCII only: a sign, digits with an optional fraction (or a bare fraction),
# an optional exponent. float() alone also reads other scripts' digits,
# PEP 515 grouping ("1_0"), "inf", "nan" and surrounding Unicode whitespace.
_ASCII_NUMBER = re.compile(
    r"([+-]?)([0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE]([+-]?)[0-9]+)?"
)

# The decimal context every exact reading is made in, whatever the thread's
# is: an exponent past what Decimal holds raises InvalidOperation, never
# reads as NaN (as it would where the thread's context doesn't trap it).
EXACT_CONTEXT = Context(
    prec=28,
    rounding=ROUND_HALF_EVEN,
    Emin=MIN_EMIN,
    Emax=MAX_EMAX,
    traps=[InvalidOperation],
    flags=[],
)


def ascii_number(text: str) -> float | None:
    """Return the finite number ``text`` spells in ASCII, or None.

    Trimmed as every feed's text is (:func:`._text._trim`: the characters
    at or below U+0020); ``1e999`` (no finite double) is None like any
    other non-number.
    """
    stripped = _trim(text)
    if not _ASCII_NUMBER.fullmatch(stripped):
        return None
    number = float(stripped)
    return number if math.isfinite(number) else None


def exact_number(text: str) -> Decimal | None:
    """Return the value ``text`` spells in ASCII, exactly, or None.

    The same spellings as :func:`ascii_number`, read as written rather than
    rounded to the nearest double: ``90.000000000000001`` is past 90, though
    its double is 90.0. A value Decimal cannot hold (an exponent past about
    10**18 digits) comes back as a signed infinity when it is that far from
    zero, or a signed zero when it is that close to it -- its place against
    any ordinary limit, and its nearest double, unchanged. Read in
    :data:`EXACT_CONTEXT`, whatever the thread's decimal context.
    """
    stripped = _trim(text)
    if not (match := _ASCII_NUMBER.fullmatch(stripped)):
        return None
    try:
        return Decimal(stripped, EXACT_CONTEXT)
    except InvalidOperation:
        sign, digits, exponent_sign = match.groups()
        zero = not digits.strip("0.") or exponent_sign == "-"
        return Decimal(f"{sign}{'0' if zero else 'Infinity'}")


def past_limit(
    double: float, limit: int, written: Callable[[], Decimal | None]
) -> bool:
    """Report whether a number is past ``[-limit, limit]`` as written.

    ``double`` is its nearest double, and ``written()`` its exact value.
    Rounding to a double never crosses a number a double holds exactly, as
    a whole limit is: a double inside the range is a number inside it, and
    one outside a number outside. Only a double ON a limit can be either
    (90.000000000000001 and 89.99999999999999999 both round to 90.0), so
    only then is the exact value read -- a Decimal per number would cost
    a large file several times its parse.
    """
    if abs(double) != limit:
        return not -limit <= double <= limit
    exact = written()
    assert exact is not None  # the double came from the same spelling
    return exact.copy_abs() > limit  # abs() would round to the context
