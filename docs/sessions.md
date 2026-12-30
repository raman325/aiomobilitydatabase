# Session injection

Using an externally managed `aiohttp` session with the catalog and feeds clients.

With an externally managed session (e.g. Home Assistant's shared session), the
client never closes it. One shared session serves both catalog requests and
feeds fetches (GTFS-RT polls, GBFS documents, dataset zip downloads) when
passed to `MobilityFeedsClient`:

```python
import asyncio

import aiohttp

from aiomobilitydatabase import MobilityDatabaseClient


async def main() -> None:
    async with aiohttp.ClientSession() as session:
        client = MobilityDatabaseClient("YOUR_REFRESH_TOKEN", session)
        try:
            metadata = await client.get_metadata()
        finally:
            await client.close()  # session remains open; you own it


asyncio.run(main())
```

A `MobilityDatabaseClient` made on its own owns the session it creates when
none is passed: `close()` closes it, and the next request opens a new one.
An injected session it never closes; once you close it, a request raises
`RuntimeError`.

An injected session carries no credential of its own (see
[errors](errors.md)): no `auth`, no credential default header or unscoped
cookie, and no `trust_env=True`, with which aiohttp sends a `.netrc` login
as the credentials of every request. Such a session raises `ValueError`.

`MobilityFeedsClient` follows one rule for everything it hands out: feed
handles, `public_catalog` and `catalog` take the feeds client's session at
each request. With no session passed, `close()` closes the one it owns; an
object kept past `close()` and used again opens a new owned session, which
the next `close()` closes. With an injected session, everything uses it, and
nothing closes it. So `catalog` never owns a session itself: its own
`close()` closes nothing, and after the feeds client's `close()` the
property makes a new catalog client (one kept from before goes on working).
