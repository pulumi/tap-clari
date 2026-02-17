"""Clari tap class."""

from __future__ import annotations

import sys

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_clari import streams

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override


class TapClari(Tap):
    """Singer tap for Clari."""

    name = "tap-clari"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "api_key",
            th.StringType,
            required=True,
            secret=True,
            title="API Key",
            description="Clari API key (sent as 'apikey' header)",
        ),
        th.Property(
            "forecast_ids",
            th.ArrayType(th.StringType),
            required=True,
            title="Forecast IDs",
            description="Forecast tab IDs to export from Clari",
        ),
        th.Property(
            "time_period",
            th.StringType,
            title="Time Period",
            description="Time period for forecast export, e.g. '2025_Q1'",
        ),
        th.Property(
            "types_to_export",
            th.ArrayType(th.StringType),
            title="Types to Export",
            description=(
                "Subset of export types: forecast, quota, "
                "forecast_updated, adjustment, crm_total, crm_closed"
            ),
        ),
        th.Property(
            "currency",
            th.StringType,
            title="Currency",
            description="ISO currency code for export values",
        ),
        th.Property(
            "export_poll_interval",
            th.IntegerType,
            default=10,
            title="Export Poll Interval",
            description="Seconds between export job status poll attempts",
        ),
        th.Property(
            "export_poll_max_attempts",
            th.IntegerType,
            default=120,
            title="Export Poll Max Attempts",
            description="Maximum number of poll attempts before timeout",
        ),
    ).to_dict()

    @override
    def discover_streams(self) -> list:
        """Return a list of discovered streams."""
        return [
            streams.ForecastStream(self),
        ]


if __name__ == "__main__":
    TapClari.cli()
