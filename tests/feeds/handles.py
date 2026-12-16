"""Closes the TransitFeedHandles a test's client hands out.

A handle holds a SQLite connection that only :meth:`TransitFeedHandle.close`
releases; the client's own ``close()`` leaves it open (docs/behavior.md). A
test that drops a handle unclosed leaks that connection, which Python 3.13+
reports as a ``ResourceWarning`` when it is collected, and the suite's
``filterwarnings`` turns that warning into an error.
"""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from aiomobilitydatabase.feeds.client import MobilityFeedsClient
from aiomobilitydatabase.feeds.public_catalog import PublicCatalog
from aiomobilitydatabase.feeds.transit import TransitFeedHandle

_OPENERS = ("get_transit_feed", "get_transit_feed_from_urls")


def _recording(
    open_handle: Callable[..., Awaitable[TransitFeedHandle]],
    handles: list[TransitFeedHandle],
) -> Callable[..., Awaitable[TransitFeedHandle]]:
    """Wrap ``open_handle`` to add each handle it returns to ``handles``."""

    async def opened(*args: Any, **kwargs: Any) -> TransitFeedHandle:
        handle = await open_handle(*args, **kwargs)
        handles.append(handle)
        return handle

    return opened


@asynccontextmanager
async def closing_handles(
    *sources: MobilityFeedsClient | PublicCatalog,
) -> AsyncIterator[None]:
    """On exit, close every handle the ``sources`` handed out meanwhile.

    A source is a client or its ``public_catalog``: each opens handles of
    its own. For a client fixture whose tests take handles and don't close
    them; a handle a test closes itself is closed again here, a no-op.
    """
    handles: list[TransitFeedHandle] = []
    openers = [
        (source, name)
        for source in sources
        for name in _OPENERS
        if hasattr(source, name)
    ]
    for source, name in openers:
        setattr(source, name, _recording(getattr(source, name), handles))
    try:
        yield
    finally:
        for source, name in openers:
            delattr(source, name)
        for handle in handles:
            handle.close()
