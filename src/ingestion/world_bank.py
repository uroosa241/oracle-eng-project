from __future__ import annotations

import logging
from datetime import date, datetime

from src.common.models import FAR_FUTURE, NO_VINTAGE, Observation
from src.ingestion.base import BaseExtractor
from src.ingestion.http_client import build_session, get_json

log = logging.getLogger(__name__)

BASE_URL = "https://api.worldbank.org/v2"
PAGE_SIZE = 1000


class WorldBankExtractor(BaseExtractor):
    """Extract annual economic indicators from the World Bank API."""

    source_name = "WORLD_BANK"

    def fetch(
        self,
        series_id: str,
        entity: str = "PAK",
        observation_start: str | None = None,
        observation_end: str | None = None,
    ) -> dict:
        country = entity.upper()

        if not country.isalpha() or len(country) != 3:
            raise ValueError(
                "World Bank country must be a 3-letter ISO code, e.g. PAK."
            )

        start_year = observation_start or "1960"
        end_year = observation_end or str(date.today().year)

        if not start_year.isdigit() or not end_year.isdigit():
            raise ValueError("World Bank date range must use four-digit years.")

        if int(start_year) > int(end_year):
            raise ValueError("Start year cannot be after end year.")

        url = f"{BASE_URL}/country/{country}/indicator/{series_id}"
        session = build_session()

        all_records = []
        first_metadata = None

        log.info(
            "Starting World Bank extraction: %s | Country: %s",
            series_id,
            country,
        )

        try:
            page_number = 1

            while True:
                params = {
                    "date": f"{start_year}:{end_year}",
                    "format": "json",
                    "per_page": PAGE_SIZE,
                    "page": page_number,
                }

                response = get_json(session, url, params)

                if (
                    not isinstance(response, list)
                    or len(response) != 2
                    or not isinstance(response[0], dict)
                ):
                    raise RuntimeError(
                        f"Unexpected World Bank API response for {series_id}."
                    )

                metadata, records = response

                if "message" in metadata:
                    raise RuntimeError(f"World Bank API error: {metadata['message']}")

                if not isinstance(records, list):
                    raise TypeError(f"Invalid records returned for {series_id}.")

                if first_metadata is None:
                    first_metadata = metadata

                    log.info(
                        "%s | Expected records: %s | Pages: %s",
                        series_id,
                        metadata.get("total", 0),
                        metadata.get("pages", 0),
                    )

                all_records.extend(records)

                total_pages = int(metadata.get("pages", 1))

                log.info(
                    "%s | Retrieved page %d of %d",
                    series_id,
                    page_number,
                    total_pages,
                )

                if page_number >= total_pages:
                    break

                page_number += 1

        finally:
            session.close()

        if first_metadata is None:
            raise RuntimeError("World Bank API returned no metadata.")

        expected = int(first_metadata.get("total", 0))

        if len(all_records) != expected:
            raise RuntimeError(
                f"Incomplete World Bank extraction for {series_id}: "
                f"expected {expected}, received {len(all_records)}."
            )

        log.info(
            "World Bank extraction completed: %s | Records: %d",
            series_id,
            len(all_records),
        )

        return {
            "metadata": {
                "source": "World Bank Indicators API v2",
                "country": country,
                "series_id": series_id,
                "start_year": start_year,
                "end_year": end_year,
                "total_records": len(all_records),
                "pages": first_metadata.get("pages", 1),
                "extracted_at": datetime.now().astimezone().isoformat(),
            },
            "observations": all_records,
        }

    def parse(
        self,
        series_id: str,
        entity: str,
        payload: dict,
    ) -> list[Observation]:
        rows = payload.get("observations", [])
        records = []

        for row in rows:
            year = row.get("date")

            if not year or not str(year).isdigit():
                raise ValueError(f"Invalid World Bank observation year: {year}")

            raw_value = row.get("value")
            value = None if raw_value is None else float(raw_value)

            records.append(
                Observation(
                    source=self.source_name,
                    series_id=series_id,
                    entity=entity.upper(),
                    obs_date=date(int(year), 1, 1),
                    value=value,
                    realtime_start=NO_VINTAGE,
                    realtime_end=FAR_FUTURE,
                )
            )

        log.info(
            "Parsed %d World Bank observations for %s",
            len(records),
            series_id,
        )

        return records
