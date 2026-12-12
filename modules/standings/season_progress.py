"""League-wide progress of a regular-season cut, read against its edition's configured format.

This is the single format resolution behind the standings policy, the progress stored in
snapshots and timelines, M7's opponent strength and the pre-start season gate.
"""

from datetime import datetime
from typing import Iterable, NamedTuple

from modules.competition.competitive_rules import CompetitionRules, StandingsFormatResolution

from .ranking import select_standings_policy

REGULAR_SEASON = "regular_season"


class SeasonProgress(NamedTuple):
    ratio: float | None
    reason: str | None
    standings_format: StandingsFormatResolution
    standings_policy: str = "in_season"


def regular_season_cancelled_games(profile: CompetitionRules, season_year: int | None, as_of: datetime) -> int:
    """Games permanently cancelled in the edition and announced by ``as_of``."""
    return sum(
        games for year, effective_at, games in profile.regular_season_cancellations
        if year == season_year and as_of >= datetime.fromisoformat(effective_at)
    )


def resolve_season_progress(profile: CompetitionRules, season_year: int | None, as_of: datetime,
                            games_played: Iterable[int]) -> SeasonProgress:
    """Progress of the edition's clubs, sized by the edition's configured format.

    An unknown or incompatible format has no ratio and keeps the in-season sequence. ``as_of``
    only selects the cancellations announced by then.
    """
    games = list(games_played)
    fmt = profile.resolve_standings_format(season_year, REGULAR_SEASON, observed_teams=len(games))
    if fmt.status != "CONFIRMED":
        return SeasonProgress(None, "INCOMPATIBLE_SEASON_FORMAT" if fmt.status == "INCOMPATIBLE" else fmt.reason, fmt)
    if fmt.games_per_team is None:
        return SeasonProgress(None, "SEASON_FORMAT_UNCONFIGURED", fmt)
    ratio, policy = select_standings_policy(
        games, number_of_teams=fmt.number_of_teams, games_per_team=fmt.games_per_team,
        cancelled_games=regular_season_cancelled_games(profile, season_year, as_of),
    )
    return SeasonProgress(ratio, "INCOMPATIBLE_SEASON_FORMAT" if ratio is None else None, fmt, policy)


__all__ = ["REGULAR_SEASON", "SeasonProgress", "regular_season_cancelled_games", "resolve_season_progress"]
