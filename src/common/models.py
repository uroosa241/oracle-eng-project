from __future__ import annotations

from dataclasses import dataclass
from datetime import date

# Sentinel dates prevent NULL values in Oracle composite keys.
NO_VINTAGE = date(1900, 1, 1)
FAR_FUTURE = date(9999, 12, 31)


@dataclass(frozen=True)
class Observation:
    source: str
    series_id: str
    entity: str
    obs_date: date
    value: float | None
    realtime_start: date = NO_VINTAGE
    realtime_end: date = FAR_FUTURE
