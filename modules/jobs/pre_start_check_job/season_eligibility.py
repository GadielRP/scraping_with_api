"""Shared regular-season eligibility for pre-start alert and pillar evaluation."""

import logging
from datetime import datetime

from modules.pillars.context import EventContext
from modules.standings.calculator import read_season_completion_ratio

logger = logging.getLogger(__name__)
MINIMUM_SEASON_COMPLETION_RATIO = 0.10


def meets_minimum_season_completion(
    context: EventContext, as_of: datetime, ratios: dict[tuple[int, int, datetime], float | None],
) -> bool:
    competition = context.competition
    profile = competition.competitive_rules
    cutoff = min(as_of, context.starts_at)
    ratio = None
    if (profile is not None and profile.number_of_teams and context.season_year is not None
            and profile.regular_season_games(context.season_year) and competition.competition_id is not None):
        key = (competition.competition_id, context.season_year, cutoff)
        if key not in ratios:
            ratios[key] = read_season_completion_ratio(
                profile=profile, season_year=context.season_year,
                competition_id=competition.competition_id, cutoff=cutoff,
            )
        ratio = ratios[key]

    if ratio is None:
        logger.info("Season completion unavailable: event_id=%s competition_id=%s season_year=%s",
                    context.event_id, competition.competition_id, context.season_year)
        return True
    if ratio < MINIMUM_SEASON_COMPLETION_RATIO:
        logger.info(
            "Skipping pre-start alerts and pillars: event_id=%s competition_id=%s season_year=%s "
            "reason=BELOW_MINIMUM_SEASON_COMPLETION ratio=%.6f minimum=%.2f cutoff=%s",
            context.event_id, competition.competition_id, context.season_year,
            ratio, MINIMUM_SEASON_COMPLETION_RATIO, cutoff,
        )
        return False
    return True
