"""Pure selection of pre-start events eligible for Oddspapi odds requests."""

from __future__ import annotations

import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import datetime

from infrastructure.persistence.repositories import EventOddsSourceState
from modules.jobs.pre_start_check_job.moment_policy import is_live_odds_moment
from modules.odds_ingestion import (
    restrict_candidates_to_allowed_moments as _restrict_candidates_to_allowed_moments,
    should_extract_odds,
)

from .constants import ODDSPAPI_SOURCE

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class OddspapiPreStartCandidate:
    """Minimum data required to request one Oddspapi odds endpoint."""

    event_id: int
    fixture_id: str | None
    minutes_until_start: int | float | None
    has_odds: bool | None = None
    source_sport_id: str | None = None
    is_live: bool = False
    competition_id: int | None = None
    starts_at: datetime | None = None
    home_participant: str | None = None
    away_participant: str | None = None
    event_label: str | None = None
    competition_slug: str | None = None
    sport: str | None = None


def _canonical_event_id(event_info: dict) -> int | None:
    value = event_info.get("event_id")
    if value is None:
        value = (event_info.get("event_data") or {}).get("id")
    if isinstance(value, bool):
        return None
    try:
        event_id = int(value)
    except (TypeError, ValueError):
        return None
    return event_id if event_id > 0 else None


def _is_live_moment(minutes_until_start: int | float | None) -> bool:
    return is_live_odds_moment(minutes_until_start)


def restrict_candidates_to_allowed_moments(
    candidates: list[dict],
    allowed_moments: Collection[int] | None,
    *,
    provider: str = "Oddspapi",
) -> list[dict]:
    """Delegate to the shared provider moment allowlist with Oddspapi as default."""
    return _restrict_candidates_to_allowed_moments(
        candidates,
        allowed_moments,
        provider=provider,
    )


def select_oddspapi_pre_start_candidates(
    events_to_process: list[dict],
    source_states: dict[int, dict[str, EventOddsSourceState]] | None = None,
) -> list[OddspapiPreStartCandidate]:
    """Select events using the timing decision made by the main orchestrator."""
    candidates: list[OddspapiPreStartCandidate] = []
    for event_info in events_to_process or []:
        if not should_extract_odds(event_info):
            continue
        event_id = _canonical_event_id(event_info)
        if event_id is None:
            continue
        source_state = (source_states or {}).get(event_id, {}).get(ODDSPAPI_SOURCE)
        minutes_until_start = event_info.get("minutes_until_start")
        event_data = event_info.get("event_data") or {}
        home_participant = (
            event_data.get("home_team")
            or event_data.get("home_participant")
            or event_info.get("home_team")
            or event_info.get("home_participant")
        )
        away_participant = (
            event_data.get("away_team")
            or event_data.get("away_participant")
            or event_info.get("away_team")
            or event_info.get("away_participant")
        )
        event_label = (
            event_data.get("label")
            or event_data.get("slug")
            or event_info.get("label")
            or event_info.get("slug")
        )
        if not event_label and home_participant and away_participant:
            event_label = f"{home_participant} vs {away_participant}"

        candidates.append(
            OddspapiPreStartCandidate(
                event_id=event_id,
                fixture_id=source_state.source_event_id if source_state else None,
                minutes_until_start=minutes_until_start,
                has_odds=source_state.has_odds if source_state else None,
                source_sport_id=source_state.source_sport_id if source_state else None,
                is_live=_is_live_moment(minutes_until_start),
                competition_id=event_data.get("competition_id"),
                competition_slug=event_data.get("competition_slug"),
                sport=event_data.get("sport"),
                starts_at=event_data.get("starts_at"),
                home_participant=home_participant,
                away_participant=away_participant,
                event_label=event_label,
            )
        )
    return candidates
