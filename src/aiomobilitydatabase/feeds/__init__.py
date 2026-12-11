"""Typed async consumption of Mobility Database transit and GBFS feeds.

GBFS works with the base install. GTFS and GTFS-RT (``TransitFeedHandle``,
``MobilityFeedsClient.get_transit_feed*``) need the ``feeds`` extra
(``pip install aiomobilitydatabase[feeds]``) for protobuf; using them
without it raises an ``ImportError`` naming the extra.
"""

from typing import TYPE_CHECKING, Any

from . import _extra
from ._realtime_sources import is_live, takes_api_key
from ._stations import group_stations
from ._urls import feed_url_problem
from .client import MobilityFeedsClient
from .exceptions import (
    FeedClosedError,
    FeedParseError,
    MobilityFeedsError,
    PublicCatalogParseError,
    SourceAuthenticationError,
    SourceConnectionError,
    StaticDataInterruptedError,
    StaticDataUnavailableError,
    WrongFeedTypeError,
)
from .gbfs import GbfsFeedHandle
from .geo import Circle, great_circle_m, in_circle
from .models import (
    Agency,
    AlertCause,
    AlertEffect,
    AlertImage,
    AlertSeverity,
    AlertsQuery,
    ArrivalsQuery,
    BikesAllowed,
    BookingRule,
    BookingType,
    BookingWindow,
    CarriageDetail,
    CongestionLevel,
    EntitySelector,
    FeedInfo,
    FlexLocation,
    FlexPolygon,
    Frequency,
    GbfsAlert,
    GbfsAlertType,
    GbfsFormFactor,
    GbfsPricingPlan,
    GbfsPropulsionType,
    GbfsStation,
    GbfsSystemInfo,
    GbfsSystemRegion,
    GbfsVehicle,
    GbfsVehicleType,
    LocationGroup,
    NearbyStation,
    OccupancyStatus,
    OnDemandService,
    OnDemandWindow,
    PickupDropOffType,
    PublicGbfsFeed,
    PublicGtfsFeed,
    PublicGtfsRtFeed,
    Route,
    ServiceAlert,
    StaticBuildPhase,
    StaticBuildProgress,
    StationGroup,
    Stop,
    StopArrival,
    StopLocationType,
    TripQuery,
    TripSelector,
    UpcomingTrip,
    VehiclePosition,
    VehicleStopStatus,
    WheelchairAccess,
)
from .public_catalog import PublicCatalog

if TYPE_CHECKING:
    from .transit import TransitFeedHandle


if not TYPE_CHECKING:

    def __getattr__(name: str) -> Any:
        """Load TransitFeedHandle on first access, so GBFS needs no protobuf."""
        if name == "TransitFeedHandle":
            return _extra.load_transit_handle()
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "Agency",
    "AlertCause",
    "AlertEffect",
    "AlertImage",
    "AlertSeverity",
    "AlertsQuery",
    "ArrivalsQuery",
    "BikesAllowed",
    "BookingRule",
    "BookingType",
    "BookingWindow",
    "CarriageDetail",
    "Circle",
    "CongestionLevel",
    "EntitySelector",
    "FeedClosedError",
    "FeedInfo",
    "FeedParseError",
    "FlexLocation",
    "FlexPolygon",
    "Frequency",
    "GbfsAlert",
    "GbfsAlertType",
    "GbfsFeedHandle",
    "GbfsFormFactor",
    "GbfsPricingPlan",
    "GbfsPropulsionType",
    "GbfsStation",
    "GbfsSystemInfo",
    "GbfsSystemRegion",
    "GbfsVehicle",
    "GbfsVehicleType",
    "LocationGroup",
    "MobilityFeedsClient",
    "MobilityFeedsError",
    "NearbyStation",
    "OccupancyStatus",
    "OnDemandService",
    "OnDemandWindow",
    "PickupDropOffType",
    "PublicCatalog",
    "PublicCatalogParseError",
    "PublicGbfsFeed",
    "PublicGtfsFeed",
    "PublicGtfsRtFeed",
    "Route",
    "ServiceAlert",
    "SourceAuthenticationError",
    "SourceConnectionError",
    "StaticBuildPhase",
    "StaticBuildProgress",
    "StaticDataInterruptedError",
    "StaticDataUnavailableError",
    "StationGroup",
    "Stop",
    "StopArrival",
    "StopLocationType",
    "TransitFeedHandle",
    "TripQuery",
    "TripSelector",
    "UpcomingTrip",
    "VehiclePosition",
    "VehicleStopStatus",
    "WheelchairAccess",
    "WrongFeedTypeError",
    "feed_url_problem",
    "great_circle_m",
    "group_stations",
    "in_circle",
    "is_live",
    "takes_api_key",
]
