"""Shared regular-season eligibility for pre-start alert and pillar evaluation."""

import logging
from datetime import datetime

from modules.pillars.context import EventContext
from modules.standings.calculator import read_season_progress
from modules.standings.season_progress import SeasonProgress

logger = logging.getLogger(__name__)
MINIMUM_SEASON_COMPLETION_RATIO = 0.10


def meets_minimum_season_completion(
    context: EventContext, as_of: datetime, progress_by_scope: dict[tuple[int, int, datetime], SeasonProgress],
) -> bool:
    """Gate on the progress of the candidate's own edition; a query error propagates.

    Unknown and incompatible formats have no ratio and keep the current admission policy.
    """
    competition = context.competition
    profile = competition.competitive_rules
    cutoff = min(as_of, context.starts_at)
    progress = None
    if profile is not None and context.season_year is not None and competition.competition_id is not None:
        key = (competition.competition_id, context.season_year, cutoff)
        if key not in progress_by_scope:
            progress_by_scope[key] = read_season_progress(
                profile=profile, season_year=context.season_year,
                competition_id=competition.competition_id, cutoff=cutoff,
            )
        progress = progress_by_scope[key]

    if progress is None or progress.ratio is None:
        fmt = progress.standings_format if progress is not None else None
        logger.info(
            "Season completion unavailable: event_id=%s competition_id=%s season_year=%s "
            "format_status=%s reason=%s",
            context.event_id, competition.competition_id, context.season_year,
            fmt.status if fmt is not None else "UNKNOWN",
            progress.reason if progress is not None else "MISSING_COMPETITION_SCOPE",
        )
        return True
    if progress.ratio < MINIMUM_SEASON_COMPLETION_RATIO:
        logger.info(
            "Skipping pre-start alerts and pillars: event_id=%s competition_id=%s season_year=%s "
            "reason=BELOW_MINIMUM_SEASON_COMPLETION ratio=%.6f minimum=%.2f cutoff=%s",
            context.event_id, competition.competition_id, context.season_year,
            progress.ratio, MINIMUM_SEASON_COMPLETION_RATIO, cutoff,
        )
        return False
    return True
