"""Base contract for all ingestion sources."""

from __future__ import annotations

from abc import ABC, abstractmethod

from src.common.models import Observation


class BaseExtractor(ABC):
    source_name: str

    @abstractmethod
    def fetch(
        self,
        series_id: str,
        entity: str,
        observation_start: str | None = None,
        observation_end: str | None = None,
    ) -> dict:
        """Fetch source data."""

    @abstractmethod
    def parse(
        self,
        series_id: str,
        entity: str,
        payload: dict,
    ) -> list[Observation]:
        """Convert raw payload into validated observations."""
