from dataclasses import dataclass
from datetime import date


NO_VINTAGE = date(1900, 1, 1)


@dataclass(frozen=True)
class Observation:
    source: str
    series_id: str
    entity: str
    obs_date: date
    value: float | None
    realtime_start: date = NO_VINTAGE