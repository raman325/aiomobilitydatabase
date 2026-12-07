"""Shared test fixtures: mock server + catalog client."""

from collections.abc import AsyncGenerator

import pytest
from hypothesis import settings

from aiomobilitydatabase.client import MobilityDatabaseClient

from tests.mock_server import MockApi

# A shared CI runner can stall a single example for hundreds of milliseconds,
# so a per-example deadline measures the runner, not the code. Properties
# still run every example; an explicit @settings(...) inherits this default.
settings.register_profile("default", deadline=None)
settings.load_profile("default")


@pytest.fixture
async def mock_api() -> AsyncGenerator[MockApi, None]:
    """A loopback mock API server."""
    api = MockApi()
    await api.start()
    try:
        yield api
    finally:
        await api.stop()


@pytest.fixture
async def client(mock_api: MockApi) -> AsyncGenerator[MobilityDatabaseClient, None]:
    """A client that owns its session, pointed at the loopback mock server."""
    base_url = str(mock_api.server.make_url("")).rstrip("/")
    async with MobilityDatabaseClient(
        "test-refresh-token", base_url=base_url
    ) as mdb_client:
        yield mdb_client
