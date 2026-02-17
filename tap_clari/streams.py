"""Stream type classes for tap-clari."""

from __future__ import annotations

from typing import TYPE_CHECKING

from singer_sdk import typing as th

from tap_clari.client import ClariExportStream

if TYPE_CHECKING:
    from collections.abc import Iterable

    import requests
    from singer_sdk.helpers.types import Context


class ForecastStream(ClariExportStream):
    """Clari Forecast export stream.

    The export results endpoint returns JSON with:
    - entries: list of forecast value records
    - users: lookup table for user details
    - fields: lookup table for field metadata
    - timePeriods: lookup table for time period details
    - timeFrames: lookup table for time frame details

    Records are denormalized by joining entries with the lookup tables.
    """

    name = "forecast"
    path = "/export/forecast/{forecast_id}"
    primary_keys: list[str] = []
    replication_key = None

    # All export types supported by the Clari API.
    ALL_EXPORT_TYPES = [
        "forecast",
        "quota",
        "forecast_updated",
        "adjustment",
        "crm_total",
        "crm_closed",
    ]

    schema = th.PropertiesList(
        # Context
        th.Property("forecast_id", th.StringType),
        # Entry value fields (present depending on field type)
        th.Property("forecast_value", th.NumberType),
        th.Property("quota_value", th.NumberType),
        th.Property("aggregation_total", th.NumberType),
        th.Property("aggregation_closed", th.NumberType),
        th.Property("updated_by", th.StringType),
        th.Property("updated_on", th.IntegerType),
        th.Property("currency_code", th.StringType),
        th.Property("currency_symbol", th.StringType),
        th.Property("is_updated", th.BooleanType),
        th.Property("time_frame_id", th.StringType),
        th.Property("time_period_id", th.StringType),
        th.Property("field_id", th.StringType),
        th.Property("user_id", th.StringType),
        # Denormalized from users lookup
        th.Property("user_name", th.StringType),
        th.Property("user_email", th.StringType),
        th.Property("user_crm_id", th.StringType),
        th.Property("hierarchy_name", th.StringType),
        th.Property("parent_hierarchy_name", th.StringType),
        # Denormalized from fields lookup
        th.Property("field_name", th.StringType),
        th.Property("field_type", th.StringType),
        # Denormalized from timePeriods lookup
        th.Property("time_period_type", th.StringType),
        th.Property("time_period_label", th.StringType),
        th.Property("time_period_start_date", th.StringType),
        th.Property("time_period_end_date", th.StringType),
        # Denormalized from timeFrames lookup
        th.Property("time_frame_start_date", th.StringType),
        th.Property("time_frame_end_date", th.StringType),
    ).to_dict()

    @property
    def partitions(self) -> list[dict]:
        """Return one partition per forecast_id from config."""
        return [
            {"forecast_id": fid}
            for fid in self.config.get("forecast_ids", [])
        ]

    def get_export_body(self, context: Context | None) -> dict:
        """Return the POST body for creating a forecast export job."""
        body: dict = {
            "exportFormat": "JSON",
            "schedule": "NONE",
            "typesToExport": self.config.get("types_to_export", self.ALL_EXPORT_TYPES),
        }
        if self.config.get("time_period"):
            body["timePeriod"] = self.config["time_period"]
        if self.config.get("currency"):
            body["currency"] = self.config["currency"]
        return body

    def parse_export_results(
        self, response: requests.Response, context: Context | None,
    ) -> Iterable[dict]:
        """Parse the JSON export results into denormalized record dicts.

        Joins entries with users, fields, timePeriods, and timeFrames lookups.
        """
        data = response.json()
        entries = data.get("entries", [])
        if not entries:
            return

        # Build lookup dicts keyed by their respective IDs
        users_by_id = {u["userId"]: u for u in data.get("users", [])}
        fields_by_id = {f["fieldId"]: f for f in data.get("fields", [])}
        periods_by_id = {p["timePeriodId"]: p for p in data.get("timePeriods", [])}
        frames_by_id = {t["timeFrameId"]: t for t in data.get("timeFrames", [])}

        forecast_id = context["forecast_id"] if context else ""

        for entry in entries:
            user = users_by_id.get(entry.get("userId"), {})
            field = fields_by_id.get(entry.get("fieldId"), {})
            period = periods_by_id.get(entry.get("timePeriodId"), {})
            frame = frames_by_id.get(entry.get("timeFrameId"), {})
            currency = entry.get("currency", {})

            yield {
                "forecast_id": forecast_id,
                # Entry value fields
                "forecast_value": entry.get("forecastValue"),
                "quota_value": entry.get("quotaValue"),
                "aggregation_total": entry.get("aggregationTotal"),
                "aggregation_closed": entry.get("aggregationClosed"),
                "updated_by": entry.get("updatedBy"),
                "updated_on": entry.get("updatedOn"),
                "currency_code": currency.get("code") if currency else None,
                "currency_symbol": currency.get("symbol") if currency else None,
                "is_updated": entry.get("isUpdated"),
                "time_frame_id": entry.get("timeFrameId"),
                "time_period_id": entry.get("timePeriodId"),
                "field_id": entry.get("fieldId"),
                "user_id": entry.get("userId"),
                # User details
                "user_name": user.get("name"),
                "user_email": user.get("email"),
                "user_crm_id": user.get("crmId"),
                "hierarchy_name": user.get("hierarchyName"),
                "parent_hierarchy_name": user.get("parentHierarchyName"),
                # Field details
                "field_name": field.get("fieldName"),
                "field_type": field.get("fieldType"),
                # Time period details
                "time_period_type": period.get("type"),
                "time_period_label": period.get("label"),
                "time_period_start_date": period.get("startDate"),
                "time_period_end_date": period.get("endDate"),
                # Time frame details
                "time_frame_start_date": frame.get("startDate"),
                "time_frame_end_date": frame.get("endDate"),
            }
