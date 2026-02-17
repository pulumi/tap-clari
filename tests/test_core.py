"""Tests for tap-clari."""

from tap_clari.tap import TapClari

SAMPLE_CONFIG = {
    "api_key": "test-api-key",
    "forecast_ids": ["test_forecast"],
}


def test_tap_instantiation():
    """Test that the tap can be instantiated with valid config."""
    tap = TapClari(config=SAMPLE_CONFIG)
    assert tap.name == "tap-clari"


def test_tap_discovery():
    """Test that discover returns the forecast stream with correct schema."""
    tap = TapClari(config=SAMPLE_CONFIG)
    catalog = tap.catalog_dict
    streams = {s["stream"]: s for s in catalog["streams"]}
    assert "forecast" in streams

    forecast = streams["forecast"]
    props = forecast["schema"]["properties"]
    expected_fields = [
        "forecast_id", "user", "email", "crm_user_id", "role",
        "parent_role", "timeframe", "field", "week", "start_day",
        "end_day", "data_type", "data_value", "_sdc_raw",
    ]
    for field in expected_fields:
        assert field in props, f"Missing field: {field}"


def test_forecast_stream_partitions():
    """Test that the forecast stream generates partitions from config."""
    tap = TapClari(config={
        "api_key": "test-api-key",
        "forecast_ids": ["fc1", "fc2", "fc3"],
    })
    stream = tap.streams["forecast"]
    partitions = stream.partitions
    assert len(partitions) == 3
    assert partitions[0] == {"forecast_id": "fc1"}
    assert partitions[1] == {"forecast_id": "fc2"}
    assert partitions[2] == {"forecast_id": "fc3"}


def test_forecast_stream_export_body():
    """Test export body generation with optional config."""
    tap = TapClari(config={
        "api_key": "test-api-key",
        "forecast_ids": ["fc1"],
        "time_period": "2025_Q1",
        "types_to_export": ["forecast", "quota"],
        "currency": "USD",
    })
    stream = tap.streams["forecast"]
    body = stream.get_export_body({"forecast_id": "fc1"})
    assert body["exportFormat"] == "JSON"
    assert body["schedule"] == "NONE"
    assert body["timePeriod"] == "2025_Q1"
    assert body["typesToExport"] == ["forecast", "quota"]
    assert body["currency"] == "USD"


def test_forecast_stream_export_body_minimal():
    """Test export body with minimal config (no optional fields)."""
    tap = TapClari(config=SAMPLE_CONFIG)
    stream = tap.streams["forecast"]
    body = stream.get_export_body({"forecast_id": "test_forecast"})
    assert body == {"exportFormat": "JSON", "schedule": "NONE"}
