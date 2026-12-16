import argparse
import logging
from datetime import datetime
from pathlib import Path

from src.common.config import get_settings
from src.common.logging_config import setup_logging
from src.ingestion.fred import FredExtractor
from src.ingestion.raw_store import write_raw
from src.ingestion.world_bank import WorldBankExtractor

log = logging.getLogger(__name__)


def valid_date(value: str) -> str:
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date: {value}. Use YYYY-MM-DD."
        ) from exc

    return value


def valid_year(value: str) -> str:
    if not value.isdigit() or len(value) != 4:
        raise argparse.ArgumentTypeError(f"Invalid year: {value}. Use YYYY.")

    return value


def main() -> None:
    parser = argparse.ArgumentParser(
        description="FRED and World Bank data ingestion pipeline"
    )

    parser.add_argument(
        "--source",
        choices=["fred", "world_bank"],
        default="fred",
        help="Data source: fred or world_bank",
    )

    parser.add_argument(
        "--series",
        required=True,
        help="FRED series ID or World Bank indicator code",
    )

    parser.add_argument(
        "--entity",
        help="Entity code: US for FRED, PAK for World Bank",
    )

    parser.add_argument("--start-date", type=valid_date)
    parser.add_argument("--end-date", type=valid_date)
    parser.add_argument("--start-year", type=valid_year)
    parser.add_argument("--end-year", type=valid_year)

    args = parser.parse_args()

    setup_logging(log_file=Path("logs/fetch.log"))

    if args.source == "fred":
        if args.start_year or args.end_year:
            parser.error("Use --start-date and --end-date with FRED.")

        if args.start_date and args.end_date and args.start_date > args.end_date:
            parser.error("Start date cannot be after end date.")

        entity = args.entity or "US"
        extractor = FredExtractor()

        payload = extractor.fetch(
            args.series,
            entity,
            args.start_date,
            args.end_date,
        )

        source_name = "FRED"

    else:
        if args.start_date or args.end_date:
            parser.error("Use --start-year and --end-year with World Bank.")

        if args.start_year and args.end_year and args.start_year > args.end_year:
            parser.error("Start year cannot be after end year.")

        entity = args.entity or "PAK"
        extractor = WorldBankExtractor()

        payload = extractor.fetch(
            args.series,
            entity,
            args.start_year,
            args.end_year,
        )

        source_name = "WORLD_BANK"

    raw = write_raw(
        get_settings().raw_dir,
        source_name,
        args.series,
        payload,
    )

    records = extractor.parse(
        args.series,
        entity,
        payload,
    )

    log.info("Source: %s", source_name)
    log.info("Series: %s", args.series)
    log.info("Entity: %s", entity)
    log.info("Parsed observations: %d", len(records))
    log.info("Raw file: %s", raw.path)
    log.info("SHA256: %s", raw.sha256)


if __name__ == "__main__":
    main()
