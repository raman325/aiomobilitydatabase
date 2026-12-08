"""Which credentials a GBFS file is fetched with.

A file's own URL credentials beat the credentials carried from the
discovery URL (its userinfo, or a caller Authorization header), which beat
nothing; a file at another origin than the discovery URL's gets none.
"""

from __future__ import annotations

import base64
from collections.abc import AsyncGenerator
from typing import Any

import aiohttp
import pytest

from aiomobilitydatabase.feeds import (
    MobilityFeedsClient,
    SourceAuthenticationError,
    SourceConnectionError,
)
from aiomobilitydatabase.feeds._redirects import get_withholding

from tests.mock_server import MockApi

DISCOVERY_PATH = "/gbfs/gbfs.json"
INFO_PATH = "/gbfs/system_information.json"
INFO = {
    "last_updated": 0,
    "ttl": 0,
    "version": "2.3",
    "data": {"system_id": "sys-1", "name": "Bikes", "timezone": "UTC"},
}


def _userinfo(url: str, user: str = "user", password: str = "secret") -> str:
    return url.replace("http://", f"http://{user}:{password}@", 1)


def _basic(user: str, password: str) -> str:
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


def _discovery(info_url: str) -> dict[str, Any]:
    feeds = [{"name": "system_information", "url": info_url}]
    return {
        "last_updated": 0,
        "ttl": 0,
        "version": "2.3",
        "data": {"en": {"feeds": feeds}},
    }


def _authorization(api: MockApi, path: str) -> str | None:
    # The last request for ``path`` (discovery is asked again: its ttl is 0).
    request = [request for request in api.requests if request.path == path][-1]
    found = [v for k, v in request.headers.items() if k.lower() == "authorization"]
    return found[0] if found else None


@pytest.fixture
async def elsewhere() -> AsyncGenerator[MockApi, None]:
    """A second server: another origin than ``mock_api``'s."""
    api = MockApi()
    await api.start()
    try:
        yield api
    finally:
        await api.stop()


# -- A file's own credentials beat a carried Authorization header --------------------


async def test_a_file_s_own_credentials_replace_a_carried_authorization(
    mock_api: MockApi,
) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(_userinfo(mock_api.url(INFO_PATH))))
    mock_api.get(INFO_PATH, payload=INFO)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            mock_api.url(DISCOVERY_PATH), headers={"Authorization": "Bearer Tok"}
        )
        assert (await handle.get_system_info()).system_id == "sys-1"
    assert _authorization(mock_api, DISCOVERY_PATH) == "Bearer Tok"
    assert _authorization(mock_api, INFO_PATH) == _basic("user", "secret")


@pytest.mark.parametrize(
    ("headers", "sent"),
    [
        pytest.param({"Authorization": "Bearer Tok"}, False, id="authorization-only"),
        pytest.param({"Authorization": "Bearer Tok", "X-Trace": "t"}, True, id="more"),
    ],
)
async def test_a_replaced_authorization_doesnt_count_as_sent(
    mock_api: MockApi, headers: dict[str, str], sent: bool
) -> None:
    # The file's credentials are the producer's data, not the caller's; the
    # caller's other headers still count.
    mock_api.get(DISCOVERY_PATH, payload=_discovery(_userinfo(mock_api.url(INFO_PATH))))
    mock_api.get(INFO_PATH, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            mock_api.url(DISCOVERY_PATH), headers=headers
        )
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.get_system_info()
    assert caught.value.credentials_sent is sent


async def test_a_same_origin_location_s_credentials_replace_it_too(
    mock_api: MockApi,
) -> None:
    moved = "/gbfs/moved.json"
    mock_api.get(DISCOVERY_PATH, payload=_discovery(mock_api.url(INFO_PATH)))
    mock_api.get(
        INFO_PATH, status=302, headers={"Location": _userinfo(mock_api.url(moved))}
    )
    mock_api.get(moved, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            mock_api.url(DISCOVERY_PATH), headers={"Authorization": "Bearer Tok"}
        )
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.get_system_info()
    assert _authorization(mock_api, INFO_PATH) == "Bearer Tok"
    assert _authorization(mock_api, moved) == _basic("user", "secret")
    assert caught.value.credentials_sent is False


async def test_url_credentials_replace_a_given_authorization_header(
    mock_api: MockApi,
) -> None:
    # The boundary's rule, on every path: a URL taken from data names its
    # own credentials, and they replace a carried Authorization header.
    mock_api.get("/f", status=401)
    async with (
        aiohttp.ClientSession() as session,
        get_withholding(
            session,
            _userinfo(mock_api.url("/f")),
            params={},
            headers={"Authorization": "Bearer Tok"},
            total=5,
            secret=None,
        ) as (response, _history, carried),
    ):
        assert response.status == 401
    assert _authorization(mock_api, "/f") == _basic("user", "secret")
    assert carried.headers == frozenset()


async def test_an_api_key_placed_in_authorization_still_conflicts(
    mock_api: MockApi,
) -> None:
    # A key the catalog says goes in Authorization is the caller's, and the
    # URL's credentials the data's: which wins isn't decided, so neither goes.
    async with aiohttp.ClientSession() as session:
        with pytest.raises(SourceConnectionError, match="can't both be sent"):
            async with get_withholding(
                session,
                _userinfo(mock_api.url("/f")),
                params={},
                headers={"Authorization": "key"},
                total=5,
                secret="Authorization",
            ):
                pass
    assert mock_api.requests == []


# -- A discovery URL's credentials go to the files at its origin ---------------------


async def test_discovery_credentials_go_to_same_origin_files(mock_api: MockApi) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(mock_api.url(INFO_PATH)))
    mock_api.get(INFO_PATH, payload=INFO)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            _userinfo(mock_api.url(DISCOVERY_PATH))
        )
        assert (await handle.get_system_info()).system_id == "sys-1"
    assert _authorization(mock_api, DISCOVERY_PATH) == _basic("user", "secret")
    assert _authorization(mock_api, INFO_PATH) == _basic("user", "secret")


async def test_discovery_credentials_a_file_was_refused_with_count_as_sent(
    mock_api: MockApi,
) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(mock_api.url(INFO_PATH)))
    mock_api.get(INFO_PATH, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            _userinfo(mock_api.url(DISCOVERY_PATH))
        )
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.get_system_info()
    assert caught.value.credentials_sent is True
    assert caught.value.url == mock_api.url(INFO_PATH)


async def test_a_file_at_another_origin_gets_no_discovery_credentials(
    mock_api: MockApi, elsewhere: MockApi
) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(elsewhere.url(INFO_PATH)))
    elsewhere.get(INFO_PATH, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            _userinfo(mock_api.url(DISCOVERY_PATH))
        )
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.get_system_info()
    assert _authorization(elsewhere, INFO_PATH) is None
    assert caught.value.credentials_sent is False


async def test_a_file_s_own_credentials_beat_the_discovery_s(mock_api: MockApi) -> None:
    info_url = _userinfo(mock_api.url(INFO_PATH), "other", "pw")
    mock_api.get(DISCOVERY_PATH, payload=_discovery(info_url))
    mock_api.get(INFO_PATH, status=401)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            _userinfo(mock_api.url(DISCOVERY_PATH))
        )
        with pytest.raises(SourceAuthenticationError) as caught:
            await handle.get_system_info()
    assert _authorization(mock_api, INFO_PATH) == _basic("other", "pw")
    assert caught.value.credentials_sent is False


async def test_discovery_credentials_follow_a_redirect_only_within_the_origin(
    mock_api: MockApi, elsewhere: MockApi
) -> None:
    mock_api.get(DISCOVERY_PATH, payload=_discovery(mock_api.url(INFO_PATH)))
    mock_api.get(INFO_PATH, status=302, headers={"Location": elsewhere.url(INFO_PATH)})
    elsewhere.get(INFO_PATH, payload=INFO)
    async with MobilityFeedsClient() as client:
        handle = await client.get_gbfs_feed_from_url(
            _userinfo(mock_api.url(DISCOVERY_PATH))
        )
        assert (await handle.get_system_info()).system_id == "sys-1"
    assert _authorization(mock_api, INFO_PATH) == _basic("user", "secret")
    assert _authorization(elsewhere, INFO_PATH) is None
