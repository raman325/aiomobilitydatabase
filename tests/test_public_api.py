"""The public API surface must be importable from the package root."""

import subprocess
import sys

import aiomobilitydatabase


def test_public_exports() -> None:
    for name in (
        "MobilityDatabaseClient",
        "Feed",
        "GtfsFeed",
        "GtfsRtFeed",
        "GbfsFeed",
        "GtfsDataset",
        "SearchResults",
        "DataType",
        "FeedStatus",
        "EntityType",
        "RequestMethod",
        "MobilityDatabaseError",
        "MobilityDatabaseAuthenticationError",
        "__version__",
    ):
        assert hasattr(aiomobilitydatabase, name), name
        assert name in aiomobilitydatabase.__all__, name


def test_circle_is_one_class_at_the_root_and_in_feeds() -> None:
    import aiomobilitydatabase.feeds  # noqa: PLC0415
    import aiomobilitydatabase.feeds.geo  # noqa: PLC0415

    assert "Circle" in aiomobilitydatabase.__all__
    assert aiomobilitydatabase.Circle is aiomobilitydatabase.feeds.Circle
    assert aiomobilitydatabase.Circle is aiomobilitydatabase.feeds.geo.Circle
    for name in ("great_circle_m", "in_circle"):
        assert not hasattr(aiomobilitydatabase, name), name


def test_the_root_package_loads_no_feeds_module() -> None:
    """The feeds layer needs its extra: the root must not import it."""
    code = (
        "import sys, aiomobilitydatabase\n"
        "from aiomobilitydatabase import Circle\n"
        "feeds = 'aiomobilitydatabase.feeds'\n"
        "loaded = [m for m in sys.modules if m.startswith(feeds)]\n"
        "assert not loaded, loaded\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)
