"""FRED API extractor with historical vintage support."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta

from src.common.config import get_settings
from src.common.models import FAR_FUTURE, Observation
from src.ingestion.base import BaseExtractor
from src.ingestion.http_client import build_session, get_json

log = logging.getLogger(__name__)

URL = "https://api.stlouisfed.org/fred/series/observations"
PAGE_SIZE = 100_000


def _d(value: str) -> date:
    """Convert an ISO date string to a Python date."""
    return datetime.strptime(value, "%Y-%m-%d").date()


class FredExtractor(BaseExtractor):
    source_name = "FRED"

    def fetch(
        self,
        series_id: str,
        entity: str = "US",
        observation_start: str | None = None,
        observation_end: str | None = None,
    ) -> dict:

        settings = get_settings()

        if not settings.fred_api_key:
            raise RuntimeError("FRED_API_KEY is missing.")

        session = build_session()

        observations = []
        offset = 0
        total = None

        log.info("Starting FRED extraction: %s", series_id)

        try:
            while True:
                params = {
                    "series_id": series_id,
                    "api_key": settings.fred_api_key,
                    "file_type": "json",
                    "limit": PAGE_SIZE,
                    "offset": offset,
                    "sort_order": "asc",
                    "realtime_start": "1776-07-04",
                    "realtime_end": "9999-12-31",
                    "output_type": 2,
                }

                if observation_start:
                    params["observation_start"] = observation_start

                if observation_end:
                    params["observation_end"] = observation_end

                data = get_json(session, URL, params)

                if "error_code" in data:
                    raise RuntimeError(data.get("error_message", "FRED API error"))

                if total is None:
                    total = int(data["count"])
                    log.info(
                        "%s | Expected records: %d",
                        series_id,
                        total,
                    )

                page = data.get("observations", [])

                if not page:
                    break

                observations.extend(page)
                offset += len(page)

                log.info(
                    "%s | Retrieved %d / %d",
                    series_id,
                    len(observations),
                    total,
                )

                if offset >= total:
                    break

        finally:
            session.close()

        if total is None or len(observations) != total:
            raise RuntimeError(
                f"Incomplete extraction for {series_id}. "
                f"Expected {total}, received {len(observations)}"
            )

        log.info(
            "Extraction completed: %s | Total: %d",
            series_id,
            len(observations),
        )

        return {
            "metadata": {
                "source": "FRED API",
                "series_id": series_id,
                "extracted_at": datetime.now(UTC).isoformat(),
                "total_records": len(observations),
                "observation_start": observation_start,
                "observation_end": observation_end,
                "output_type": 2,
            },
            "observations": observations,
        }

    def parse(
        self,
        series_id: str,
        entity: str,
        payload: dict,
    ) -> list[Observation]:
        """Convert standard or wide-format FRED data into observations."""

        rows = payload.get("observations", [])

        if not rows:
            return []

        # FORMAT 1: Standard FRED observation response.
        if "value" in rows[0]:
            records = []

            for row in rows:
                raw_value = row["value"]
                value = None if raw_value == "." else float(raw_value)

                records.append(
                    Observation(
                        source=self.source_name,
                        series_id=series_id,
                        entity=entity,
                        obs_date=_d(row["date"]),
                        value=value,
                        realtime_start=_d(row.get("realtime_start", "1900-01-01")),
                        realtime_end=_d(row.get("realtime_end", "9999-12-31")),
                    )
                )

            return records

        # FORMAT 2: Wide-format historical vintage response.
        vintage_columns = sorted(
            key
            for key in rows[0]
            if key.startswith(f"{series_id}_") and len(key) == len(series_id) + 9
        )

        if not vintage_columns:
            raise ValueError(
                f"No standard value field or vintage columns found "
                f"for FRED series {series_id}."
            )

        vintage_dates = [
            datetime.strptime(
                column[len(series_id) + 1 :],
                "%Y%m%d",
            ).date()
            for column in vintage_columns
        ]

        vintage_ranges = []

        for index, start_date in enumerate(vintage_dates):
            if index + 1 < len(vintage_dates):
                end_date = vintage_dates[index + 1] - timedelta(days=1)
            else:
                end_date = FAR_FUTURE

            vintage_ranges.append((vintage_columns[index], start_date, end_date))

        records = []

        for row in rows:
            observation_date = _d(row["date"])

            for column, vintage_start, vintage_end in vintage_ranges:
                raw_value = row.get(column, ".")

                value = None if raw_value in (".", None, "") else float(raw_value)

                records.append(
                    Observation(
                        source=self.source_name,
                        series_id=series_id,
                        entity=entity,
                        obs_date=observation_date,
                        value=value,
                        realtime_start=vintage_start,
                        realtime_end=vintage_end,
                    )
                )

        log.info(
            "Parsed %d observation-vintage records for %s",
            len(records),
            series_id,
        )

        return records
