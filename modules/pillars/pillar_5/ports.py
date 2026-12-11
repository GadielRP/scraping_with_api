"""Interfaces between the memory application, SQL lookup and audit readers."""

from datetime import datetime
from typing import Protocol
from .calculation_models import MemoryQueryKey, MemorySample, PopulationFilters


class MemorySamplePersistenceError(RuntimeError):
    """The audit sample could not be captured; the evaluation must roll back."""


class PriceMemoryReader(Protocol):
    def summarize(
        self,
        *,
        key: MemoryQueryKey,
        current_event_id: int,
        current_starts_at: datetime,
        population_filters: PopulationFilters
    ) -> MemorySample: ...
