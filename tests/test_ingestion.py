from datetime import date

from src.common.models import FAR_FUTURE
from src.ingestion.fred import FredExtractor
from src.ingestion.raw_store import write_raw
from src.ingestion.world_bank import WorldBankExtractor


def test_fred_parse_keeps_missing_and_vintage():

    payload = {
        "observations": [
            {
                "date": "2024-01-01",
                "value": ".",
                "realtime_start": "2024-02-01",
                "realtime_end": "2024-02-28",
            },
            {
                "date": "2024-01-01",
                "value": "3.7",
                "realtime_start": "2024-03-01",
                "realtime_end": "9999-12-31",
            },
        ]
    }

    rows = FredExtractor().parse(
        "UNRATE",
        "US",
        payload,
    )

    assert len(rows) == 2
    assert rows[0].value is None
    assert rows[1].value == 3.7
    assert rows[1].realtime_start == date(2024, 3, 1)
    assert rows[1].realtime_end == FAR_FUTURE


def test_write_raw_is_atomic_and_checksummed(tmp_path):

    raw = write_raw(
        tmp_path,
        "FRED",
        "UNRATE",
        {"observations": []},
    )

    assert raw.path.exists()
    assert len(raw.sha256) == 64
    assert raw.size_bytes > 0

    assert not list(tmp_path.rglob("*.tmp"))


def test_fred_parse_wide_historical_vintages():
    payload = {
        "observations": [
            {
                "date": "2024-01-01",
                "UNRATE_20240201": "3.7",
                "UNRATE_20240301": "3.8",
            },
            {
                "date": "2024-02-01",
                "UNRATE_20240201": ".",
                "UNRATE_20240301": "3.9",
            },
        ]
    }

    records = FredExtractor().parse("UNRATE", "US", payload)

    assert len(records) == 4

    assert records[0].value == 3.7
    assert records[0].realtime_start == date(2024, 2, 1)
    assert records[0].realtime_end == date(2024, 2, 29)

    assert records[1].value == 3.8
    assert records[1].realtime_start == date(2024, 3, 1)
    assert records[1].realtime_end == FAR_FUTURE

    assert records[2].value is None


def test_world_bank_parse_annual_observations():
    payload = {
        "observations": [
            {
                "date": "2024",
                "value": 371747087751.306,
            },
            {
                "date": "2023",
                "value": None,
            },
        ]
    }

    records = WorldBankExtractor().parse(
        "NY.GDP.MKTP.CD",
        "PAK",
        payload,
    )

    assert len(records) == 2
    assert records[0].source == "WORLD_BANK"
    assert records[0].series_id == "NY.GDP.MKTP.CD"
    assert records[0].entity == "PAK"
    assert records[0].obs_date == date(2024, 1, 1)
    assert records[0].value == 371747087751.306
    assert records[1].value is None
