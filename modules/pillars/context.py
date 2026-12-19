from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

from modules.competition.berth_allocation_engine.models import BerthAllocation
from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.competitive_rules import CompetitionRules, StandingsFormatResolution

from shared.temporal import as_utc

logger = logging.getLogger(__name__)


@dataclass
class ParticipantContext:
    participant_id: Optional[int]
    source: Optional[str]
    source_participant_id: Optional[int]
    name: str
    slug: Optional[str]
    short_name: Optional[str]
    code_name: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


@dataclass
class CompetitionContext:
    """The stored competition of an event, then the sporting facts bound to it for that event."""

    competition_id: Optional[int]
    source: Optional[str]
    source_tournament_id: Optional[int]
    source_unique_tournament_id: Optional[int]
    canonical_name: Optional[str]
    display_name: str
    slug: Optional[str]
    unique_slug: Optional[str]
    competitive_rules: CompetitionRules | None = None
    # Size and length of the event's own season, resolved once from the profile: the one place P1 modules
    # read them. The profile's catalogue of other seasons is not part of the context.
    current_season_format: StandingsFormatResolution | None = None
    # The competition's table, by club name, with the results available before ``current_standings_cutoff``
    # (the event's kickoff). The only copy: every consumer reads its rows here.
    current_standings: dict[str, dict] | None = None
    current_standings_cutoff: datetime | None = None
    berth_allocation: BerthAllocation | None = None

    @property
    def name(self) -> Optional[str]:
        return self.display_name or self.canonical_name

    @property
    def provider_identity(self) -> CompetitionIdentity | None:
        """The provider identity sporting profiles are keyed by; None without a source and unique tournament.

        A missing tournament id scopes the identity to the tournament family, as CompetitionIdentity allows.
        """
        if not self.source or self.source_unique_tournament_id is None:
            return None
        return CompetitionIdentity(
            source_unique_tournament_id=self.source_unique_tournament_id,
            source_tournament_id=self.source_tournament_id,
            source=self.source,
            competition_name=self.name,
        )


@dataclass(frozen=True, slots=True)
class EventIdentity:
    """Lightweight, immutable projection of an event for calculation pillars and mining adapters."""
    event_id: int
    participants_label: str
    starts_at: datetime
    minutes_until_start: Optional[int]
    sport: str
    round: Optional[str] = None
    competition_id: Optional[int] = None
    competition_name: Optional[str] = None
    season_id: Optional[int] = None
    season_name: Optional[str] = None
    season_year: Optional[int] = None
    home_team_name: Optional[str] = None
    away_team_name: Optional[str] = None
    country: Optional[str] = None


@dataclass
class EventContext:
    event_id: int
    custom_id: Optional[str]
    sport: str
    season_id: Optional[int]
    season_name: Optional[str]
    season_year: Optional[int]
    starts_at: datetime
    minutes_until_start: Optional[int]
    discovery_source: Optional[str]
    home: ParticipantContext
    away: ParticipantContext
    competition: CompetitionContext
    participants_label: str
    slug: Optional[str] = None
    gender: Optional[str] = None
    country: Optional[str] = None
    round: Optional[str] = None
    observations: list[dict] = field(default_factory=list)
    streak_analysis: Optional[Any] = None
    dual_report: Optional[Any] = None
    success: bool = True
    alert_sent: bool = False
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    def to_identity(self) -> EventIdentity:
        return EventIdentity(
            event_id=self.event_id,
            participants_label=self.participants_label,
            starts_at=self.starts_at,
            minutes_until_start=self.minutes_until_start,
            sport=self.sport,
            round=self.round,
            competition_id=self.competition.competition_id,
            competition_name=self.competition.name,
            season_id=self.season_id,
            season_name=self.season_name,
            season_year=self.season_year,
            home_team_name=self.home.name,
            away_team_name=self.away.name,
            country=self.country,
        )


def _clean_text(value) -> Optional[str]:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def _build_participant_context(participant, name: str) -> ParticipantContext:
    return ParticipantContext(
        participant_id=participant.participant_id,
        source=participant.source,
        source_participant_id=participant.source_participant_id,
        name=name,
        slug=participant.slug,
        short_name=participant.short_name,
        code_name=participant.code_name,
        created_at=participant.created_at,
        updated_at=participant.updated_at,
    )


def build_event_context(
    event_obj,
    minutes_until_start: Optional[int] = None,
    observations: Optional[list[dict]] = None,
    success: bool = True,
) -> Optional[EventContext]:
    """Build the EventContext of an event whose normalized relations are loaded.

    Participants and competition come only from the loaded relations. When one is
    missing the context cannot be built and None is returned.
    """
    home_participant = event_obj.__dict__.get("home_participant")
    away_participant = event_obj.__dict__.get("away_participant")
    competition_ref = event_obj.__dict__.get("competition_ref")
    season = event_obj.__dict__.get("season")
    starts_at = getattr(event_obj, "starts_at", None)

    home_name = _clean_text(getattr(home_participant, "name", None))
    away_name = _clean_text(getattr(away_participant, "name", None))
    competition_display_name = _clean_text(getattr(competition_ref, "display_name", None))
    missing = [
        label for label, value in (
            ("home_participant", home_participant),
            ("home_participant.name", home_name),
            ("away_participant", away_participant),
            ("away_participant.name", away_name),
            ("competition_ref", competition_ref),
            ("competition_ref.display_name", competition_display_name),
            ("starts_at", starts_at),
        ) if not value
    ]
    if missing:
        logger.warning(
            "Normalized EventContext unavailable: event_id=%s missing_normalized_context_fields=%s",
            getattr(event_obj, "id", "?"), ",".join(missing),
        )
        return None

    return EventContext(
        event_id=getattr(event_obj, "id", 0),
        custom_id=getattr(event_obj, "custom_id", None),
        slug=getattr(event_obj, "slug", None),
        sport=getattr(event_obj, "sport", None) or "Unknown",
        gender=getattr(event_obj, "gender", None),
        country=getattr(event_obj, "country", None),
        round=getattr(event_obj, "round", None),
        season_id=getattr(event_obj, "season_id", None),
        season_name=season.name if season else None,
        season_year=season.year if season else None,
        starts_at=as_utc(starts_at, field_name="event_context.starts_at"),
        minutes_until_start=minutes_until_start,
        discovery_source=getattr(event_obj, "discovery_source", None),
        home=_build_participant_context(home_participant, home_name),
        away=_build_participant_context(away_participant, away_name),
        competition=build_competition_context(competition_ref),
        participants_label=f"{home_name} vs {away_name}",
        observations=observations or [],
        success=success,
        alert_sent=bool(getattr(event_obj, "alert_sent", False)),
        created_at=getattr(event_obj, "created_at", None),
        updated_at=getattr(event_obj, "updated_at", None),
    )


def build_competition_context(competition_ref) -> CompetitionContext:
    """The CompetitionContext of a stored competition, before sporting rules are bound to it."""
    return CompetitionContext(
        competition_id=competition_ref.competition_id,
        source=competition_ref.source,
        source_tournament_id=competition_ref.source_tournament_id,
        source_unique_tournament_id=competition_ref.source_unique_tournament_id,
        canonical_name=competition_ref.canonical_name,
        display_name=_clean_text(competition_ref.display_name),
        slug=_clean_text(competition_ref.slug),
        unique_slug=_clean_text(competition_ref.unique_slug),
    )
