"""Standings computed from stored results at a cutoff, with a cache.

Used by the matchup streak alert, the P1 pillar and the standings script.
"""


import logging
import re
from collections import Counter, defaultdict
from datetime import datetime
from itertools import repeat
from typing import Any, Dict, Iterable, List, Optional, Tuple

from sqlalchemy import select, text

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.models import Season
from infrastructure.persistence.repositories.disciplinary_incident_repository import DisciplinaryIncidentRepository
from infrastructure.persistence.repositories.season_aggregate_totals_repository import read_season_card_records
from modules.competition.competition_profiles import get_competition_profile
from modules.competition.rule_terms import GroupingMethod, RankingIssue, RankingMetric, RankingScope, RankingStatus
from modules.competition.standings_rows import standing_group, standing_identity
from modules.events.result_availability import available_at
from shared.temporal import from_unix_timestamp

from infrastructure.persistence.repositories.competition_repository import get_competition_profile_for_local_id
from modules.competition.competitive_rules import CompetitionRules
from modules.discipline.contracts import IncidentType
from modules.discipline.policies import accumulate_football_fair_play
from .telegram_report import format_standings_table_for_telegram
from .ranking import normalize_result_subtype, rank_division_seeded, rank_standings
from .season_progress import REGULAR_SEASON, SeasonProgress, resolve_season_progress

logger = logging.getLogger(__name__)


FOOTBALL_CARD_STATS = (("yellow_cards", "yellow_card"), ("red_cards", "red_card"))
SECOND_YELLOW_CARD_STAT = ("second_yellow_dismissals", IncidentType.RED_CARD_SECOND_YELLOW.value)


_QUARTERS_AND_OVERTIME = re.compile(r"(\d+)-(\d+)-(\d+)-(\d+)((?:-?\(\d+\))*)")


def _regulation_scores(home_sets, away_sets, home_score, away_score):
    """Four-quarter totals from period strings such as ``23-23-31-24-(16)``.

    Each parenthesised number is an overtime period. The totals are trusted only when the
    quarters plus overtime reproduce both final scores; otherwise the regulation score is unknown.
    """
    totals = []
    for sets in (home_sets, away_sets):
        parsed = _QUARTERS_AND_OVERTIME.fullmatch((sets or "").strip())
        if parsed is None:
            return None, None
        overtime = sum(int(points) for points in re.findall(r"\((\d+)\)", parsed.group(5)))
        totals.append((sum(int(points) for points in parsed.groups()[:4]), overtime))
    (home_regulation, home_overtime), (away_regulation, away_overtime) = totals
    if home_regulation + home_overtime != home_score or away_regulation + away_overtime != away_score:
        return None, None
    return home_regulation, away_regulation


def _create_team_stats(group: Optional[str]) -> Dict[str, object]:
    return {
        "wins": 0,
        "losses": 0,
        "draws": 0,
        "ties": 0,
        "ot_losses": 0,
        "regulation_wins": 0,
        "regulation_overtime_wins": 0,
        "ot_so_wins": 0,
        "goals_for": 0,
        "goals_against": 0,
        "games_played": 0,
        "away_goals": 0,
        "home_goals": 0,
        "away_goal_diff": 0,
        "home_goal_diff": 0,
        "away_wins": 0,
        "group": group,
        "points": 0,
        "pct": None,
    }


def _finalize_team_stats(stats: Dict[str, object], profile: CompetitionRules) -> None:
    stats["goal_diff"] = stats["goals_for"] - stats["goals_against"]
    stats["points"] = profile.scoring.points(stats)
    games = stats["games_played"]
    basis = profile.standings.percentage_basis
    if basis == "wins":
        stats["pct"] = stats["wins"] / games if games else 0.0
    elif basis == "points":
        stats["pct"] = stats["points"] / (games * profile.scoring.maximum_per_game) if games else 0.0
    else:
        stats["pct"] = None
    if profile.standings.fair_play_weights:
        stats["fair_play_points"] = profile.standings.fair_play_points(stats)


def _build_team_standing_payload(
    stats: Dict[str, object],
    position_meta: Dict[str, object],
    profile: CompetitionRules,
    group_name: Optional[str] = None,
) -> Dict[str, object]:
    payload = dict(stats)
    payload.update(position_meta)
    position = position_meta.get("position")

    # Engine-level aliases kept for downstream callers that still expect them.
    payload["rank"] = position
    payload["gp"] = stats.get("games_played")
    payload["diff"] = stats.get("goal_diff")
    if payload.pop("missing_regulation_scores", False):
        for field in ("goals_for", "goals_against", "goal_diff", "diff", "home_goals",
                      "away_goals", "home_goal_diff", "away_goal_diff"):
            payload[field] = None
    payload["standings_method"] = profile.standings.name
    payload["ranking_metric"] = profile.standings.primary_metric.name
    payload["group"] = group_name
    payload.setdefault("conference", group_name)
    return payload


def _apply_game_result(
    team_stats, home_team, away_team, home_score, away_score, winner, result_subtype=None,
) -> None:
    """Count outcomes once; scoring rules assign points when a snapshot is built."""
    home, away = team_stats[home_team], team_stats[away_team]
    home["home_goals"] += home_score
    home["home_goal_diff"] += home_score - away_score
    away["away_goals"] += away_score
    away["away_goal_diff"] += away_score - home_score
    for own, scored, conceded in ((home, home_score, away_score), (away, away_score, home_score)):
        own["goals_for"] += scored
        own["goals_against"] += conceded
        own["games_played"] += 1
    if winner == "X":
        for stats in (home, away):
            stats["draws"] += 1
            stats["ties"] += 1
    elif winner in {"1", "2"}:
        won, lost = (home, away) if winner == "1" else (away, home)
        won["wins"] += 1
        lost["losses"] += 1
        subtype = normalize_result_subtype(result_subtype, winner)
        if winner == "2":
            won["away_wins"] += 1
        if subtype != "SO":
            won["regulation_overtime_wins"] += 1
        if subtype in {"OT", "SO"}:
            won["ot_so_wins"] += 1
            lost["ot_losses"] += 1
        else:
            won["regulation_wins"] += 1


def _register_team(team_stats, record, side, profile, season_id):
    """Keep a contradictory or missing membership unresolved for the rest of the cut."""
    name = record[f"{side}_team"]
    stats = team_stats.get(name)
    method = profile.grouping_method
    if method == GroupingMethod.LEAGUE_WIDE:
        if stats is None:
            team_stats[name] = _create_team_stats(None)
        return

    parent = record.get(f"{side}_group")
    division = record.get(f"{side}_division")
    group = division if method == GroupingMethod.DIVISION else parent
    parent_field = "league" if method == GroupingMethod.LEAGUE else "conference"
    if stats is not None and (
        stats["group"] == "UNKNOWN" or (stats.get(parent_field), stats.get("division")) == (parent, division)
    ):
        return
    if not group or not parent or (profile.has_divisions and not division) or stats is not None:
        logger.warning(
            "Standings group mapping %s for season %s team '%s' competition=%s participant=%s",
            "conflicting" if stats is not None else "missing", record.get("season_id") or season_id, name,
            record.get("competition_id"), record.get(f"{side}_participant_identity"),
        )
        group, parent, division = "UNKNOWN", "UNKNOWN", None
    if stats is None:
        stats = team_stats[name] = _create_team_stats(group)
    stats["group"] = group
    stats[parent_field] = parent
    if profile.has_divisions:
        stats["division"] = division


def _register_match_record(
    record: Dict[str, Any],
    team_stats: Dict[str, Dict[str, object]],
    profile: CompetitionRules,
    season_id: Optional[int],
) -> None:
    """Ensure both teams exist in team_stats and apply one match result."""
    home_team = record["home_team"]
    away_team = record["away_team"]

    for side in ("home", "away"):
        _register_team(team_stats, record, side, profile, season_id)

    home_score, away_score = record["home_score"], record["away_score"]
    if profile.standings.regulation_scores_only:
        home_score, away_score = record.get("regulation_home_score"), record.get("regulation_away_score")
        if home_score is None or away_score is None:
            # Keep the decision and game count, but never publish a partial four-quarter total.
            team_stats[home_team]["missing_regulation_scores"] = True
            team_stats[away_team]["missing_regulation_scores"] = True
            home_score = away_score = 0
    _apply_game_result(
        team_stats=team_stats,
        home_team=home_team,
        away_team=away_team,
        home_score=home_score,
        away_score=away_score,
        winner=record["winner"],
        result_subtype=record.get("result_subtype"),
    )
    for side, team in (("home", home_team), ("away", away_team)):
        stats = team_stats[team]
        identity = record.get(f"{side}_participant_identity")
        if identity is not None:
            # A reused display name cannot silently merge provider participants.
            if "participant_identity" not in stats:
                stats["participant_identity"] = identity
            elif stats["participant_identity"] != identity:
                if profile.grouping_method != GroupingMethod.LEAGUE_WIDE:
                    raise ValueError(f"Conflicting participant IDs for {team} in season {record['season_id']}")
                stats["participant_identity"] = None
        for stat, _ in FOOTBALL_CARD_STATS:
            key = f"{side}_{stat}"
            if key in record:
                stats[stat] = stats.get(stat, 0) + (record[key] or 0)
        second_yellow_key = f"{side}_{SECOND_YELLOW_CARD_STAT[0]}"
        if second_yellow_key in record:
            accumulate_football_fair_play(
                stats, record.get(f"{side}_yellow_cards"), record.get(f"{side}_red_cards"), record[second_yellow_key],
            )


def _fair_play_carryover_snapshots(profile, season_id, season_year, cutoffs):
    competition = profile.fair_play_carryover
    if competition is None:
        yield from repeat(None, len(cutoffs))
        return

    with db_manager.get_session() as session:
        if season_year is None:
            season_year = session.scalar(select(Season.year).where(Season.id == season_id))
        records = read_season_card_records(
            session, (competition,), season_year=season_year, kickoff_cutoff=from_unix_timestamp(cutoffs[-1]),
        ) if season_year is not None else []

    # The carried tournament's length is that of its own edition (None while unconfigured).
    prior_profile = get_competition_profile(competition, season_year)
    expected_games = prior_profile.resolve_standings_format(season_year, REGULAR_SEASON).games_per_team
    totals = defaultdict(dict)
    index = 0
    for cutoff in cutoffs:
        cutoff_dt = from_unix_timestamp(cutoff)
        while index < len(records) and records[index][0] < cutoff_dt:
            _, participant, yellow, red, second_yellow = records[index]
            accumulate_football_fair_play(totals[participant], yellow, red, second_yellow)
            index += 1
        yield totals, expected_games


def _cut_progress(profile, season_year, as_of, team_stats) -> SeasonProgress:
    return resolve_season_progress(profile, season_year, as_of,
                                   (stats["games_played"] for stats in team_stats.values()))


def _edition_year(season_year, match_records):
    """The requested edition, or the one its results belong to when only a season id was given."""
    if season_year is not None or not match_records:
        return season_year
    return match_records[0].get("season_year")


def _finalize_standings_snapshot(
    team_stats: Dict[str, Dict[str, object]],
    profile: CompetitionRules,
    match_records: Optional[List[Dict[str, object]]],
    progress: SeasonProgress,
    carryover=None,
    previous_ranks=None,
) -> Dict[str, Dict]:
    """Build a standings payload from running stats without mutating them."""
    finalized_stats = {team: dict(stats) for team, stats in team_stats.items()}
    for stats in finalized_stats.values():
        if previous_ranks:
            stats["previous_season_rank"] = previous_ranks.get(standing_identity(stats))
        if carryover is not None:
            prior_totals, expected_games = carryover
            identity = stats.get("participant_identity") or {}
            prior = prior_totals.get((identity.get("source"), identity.get("source_participant_id")), {})
            # An unknown carried length leaves fair play unmeasurable instead of read against another edition.
            stats["fair_play_games_expected"] = (
                stats["games_played"] + expected_games if expected_games is not None else None
            )
            for key, count in prior.items():
                stats[key] = stats.get(key, 0) + count
        _finalize_team_stats(stats, profile)
    # Progress is read across the whole competition, before grouping into zones or conferences.
    completion_ratio, standings_policy = progress.ratio, progress.standings_policy
    snapshot = build_standings_snapshot(
        finalized_stats, profile, match_records,
        season_completion_ratio=completion_ratio, standings_policy=standings_policy,
    )
    # Opponent strength (M4, M7) is measured against the whole league, not within a conference or zone.
    league = snapshot if profile.grouping_method == GroupingMethod.LEAGUE_WIDE else build_standings_snapshot(
        finalized_stats, profile, match_records,
        season_completion_ratio=completion_ratio, standings_policy=standings_policy,
        ranking_scope=RankingScope.GLOBAL,
    )
    for team, row in snapshot.items():
        global_rank = league[team]
        row.update(
            league_position=global_rank["position"],
            league_ranking_status=global_rank["ranking_status"],
            league_ranking_reason=global_rank["ranking_reason"],
        )
    return snapshot


def build_standings_snapshot(
    team_stats: Dict[str, Dict[str, object]],
    profile: CompetitionRules,
    match_records: Optional[List[Dict[str, object]]] = None,
    *,
    season_completion_ratio: Optional[float] = None,
    standings_policy: str = "in_season",
    ranking_scope: RankingScope | None = None,
) -> Dict[str, Dict]:
    """Rank a snapshot by its profile grouping or an explicit objective scope."""
    standings: Dict[str, Dict] = {}

    grouped_teams: Dict[Optional[str], List[Tuple[str, Dict[str, object]]]] = {}
    for team_name, stats in team_stats.items():
        if ranking_scope is not None:
            group_name = None if ranking_scope == RankingScope.GLOBAL else standing_group(stats, ranking_scope) or "UNKNOWN"
        else:
            group_name = None if profile.grouping_method == GroupingMethod.LEAGUE_WIDE else stats.get("group") or "UNKNOWN"
        grouped_teams.setdefault(group_name, []).append((team_name, stats))

    incomplete_draw = "UNKNOWN" in grouped_teams
    # Division and pooled (global) cuts rank plainly: they choose the leaders and the remaining seeds.
    seeded = profile.division_seeded_table and ranking_scope not in (RankingScope.DIVISION, RankingScope.GLOBAL)
    rank = rank_division_seeded if seeded else rank_standings
    for group_name, teams in grouped_teams.items():
        sorted_teams, positions = rank(
            teams, profile, match_records, standings_policy=standings_policy,
        )

        for team_name, stats in sorted_teams:
            pos_meta = positions[team_name]
            pos_meta.update(season_completion_ratio=season_completion_ratio, standings_policy=standings_policy)
            if incomplete_draw:
                pos_meta.update(position=None, ranking_order=None, ranking_status=RankingStatus.UNRESOLVED,
                                ranking_reason=RankingIssue.MISSING_GROUP_MEMBERSHIP)
            standings[team_name] = _build_team_standing_payload(stats, pos_meta, profile, group_name)

    return standings


def _build_league_totals_context(
    *,
    season_id: Optional[int],
    cutoff_timestamp: float,
    sport: Optional[str],
    source_unique_tournament_id: Optional[int],
    source_tournament_id: Optional[int],
    match_records: List[Dict[str, object]],
    team_stats: Dict[str, Dict[str, object]],
    standings: Dict[str, Dict],
) -> Dict[str, Any]:
    teams: Dict[str, Dict[str, Any]] = {}

    for team_name, stats in team_stats.items():
        games_played = int(stats.get("games_played", 0) or 0)
        goals_for = int(stats.get("goals_for", 0) or 0)
        goals_against = int(stats.get("goals_against", 0) or 0)
        teams[team_name] = {
            "team_name": team_name,
            "games_played": games_played,
            "goals_for": goals_for,
            "goals_against": goals_against,
            "team_total_per_game": (
                (goals_for + goals_against) / games_played if games_played > 0 else None
            ),
            "game_totals": [],
            "results": [],
            "standing": standings.get(team_name, {}),
        }

    matches: List[Dict[str, Any]] = []
    for record in match_records:
        game_total = int(record["home_score"]) + int(record["away_score"])
        start_timestamp = int(record["startTimestamp"])
        match_payload = {
            "event_id": int(record["event_id"]),
            "startTimestamp": start_timestamp,
            "home_team": record["home_team"],
            "away_team": record["away_team"],
            "home_score": int(record["home_score"]),
            "away_score": int(record["away_score"]),
            "winner": record["winner"],
            "result_subtype": record.get("result_subtype"),
            **{key: record[key] for key in ("matchday", "home_group", "away_group", "home_division", "away_division")
               if key in record},
            "game_total": game_total,
        }
        matches.append(match_payload)

        home_team_name = record["home_team"]
        away_team_name = record["away_team"]
        winner = record["winner"]

        if winner == "X":
            home_result_code = "X"
            away_result_code = "X"
        elif winner == "1":
            home_result_code = "1"
            away_result_code = "2"
        elif winner == "2":
            home_result_code = "2"
            away_result_code = "1"
        else:
            home_result_code = "X"
            away_result_code = "X"

        home_entry = teams.get(home_team_name)
        if home_entry is not None:
            home_entry["game_totals"].append(game_total)
            home_entry["results"].append({
                "event_id": int(record["event_id"]),
                "startTimestamp": start_timestamp,
                "team_role": "home",
                "opponent_name": away_team_name,
                "team_score": int(record["home_score"]),
                "opponent_score": int(record["away_score"]),
                "game_total": game_total,
                "team_result_code": home_result_code,
            })

        away_entry = teams.get(away_team_name)
        if away_entry is not None:
            away_entry["game_totals"].append(game_total)
            away_entry["results"].append({
                "event_id": int(record["event_id"]),
                "startTimestamp": start_timestamp,
                "team_role": "away",
                "opponent_name": home_team_name,
                "team_score": int(record["away_score"]),
                "opponent_score": int(record["home_score"]),
                "game_total": game_total,
                "team_result_code": away_result_code,
            })

    return {
        "source": "db_standings_calculator",
        "season_id": season_id,
        "cutoff_timestamp": cutoff_timestamp,
        "cutoff_rule": "available_at < cutoff_dt",
        "sport": sport,
        "source_unique_tournament_id": source_unique_tournament_id,
        "source_tournament_id": source_tournament_id,
        "match_count": len(match_records),
        "team_count": len(teams),
        "matches": matches,
        "teams": teams,
    }


def _serialize_match_records(match_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Return a public-safe copy of match records without datetime objects."""
    serialized_records: List[Dict[str, Any]] = []
    for record in match_records:
        serialized_records.append({
            "event_id": record["event_id"],
            "startTimestamp": record["startTimestamp"],
            "home_team": record["home_team"],
            "away_team": record["away_team"],
            "home_score": record["home_score"],
            "away_score": record["away_score"],
            "winner": record["winner"],
            "result_subtype": record.get("result_subtype"),
            "game_total": record["game_total"],
            **{key: record[key] for key in ("matchday", "home_group", "away_group", "home_division", "away_division")
               if key in record},
            **{f"{side}_participant_identity": record[f"{side}_participant_identity"]
               for side in ("home", "away") if f"{side}_participant_identity" in record},
            **{f"{side}_{stat}": record[f"{side}_{stat}"]
               for side in ("home", "away") for stat, _ in (*FOOTBALL_CARD_STATS, SECOND_YELLOW_CARD_STAT)
               if f"{side}_{stat}" in record},
        })
    return serialized_records


def _match_record_from_row(row, regulation_scores_only: bool) -> Dict[str, Any]:
    """One standings match record, carrying the instant its result becomes available."""
    home_score = int(row.home_score)
    away_score = int(row.away_score)
    winner = row.winner
    starts_at = row.starts_at
    record = {
        "event_id": int(row.event_id),
        "season_id": getattr(row, "season_id", None),
        "season_year": getattr(row, "season_year", None),
        "starts_at": starts_at,
        "available_at": available_at(starts_at, getattr(row, "finished_at", None), getattr(row, "sport", None)),
        "startTimestamp": int(starts_at.timestamp()),
        "home_team": row.home_team,
        "away_team": row.away_team,
        "home_score": home_score,
        "away_score": away_score,
        "winner": winner,
        "result_subtype": normalize_result_subtype(getattr(row, "result_subtype", None), winner),
        "game_total": home_score + away_score,
    }
    if hasattr(row, "home_group"):
        record.update(competition_id=row.competition_id, home_group=row.home_group, away_group=row.away_group,
                      home_division=row.home_division, away_division=row.away_division)
    if regulation_scores_only:
        record["regulation_home_score"], record["regulation_away_score"] = _regulation_scores(
            getattr(row, "home_sets", None), getattr(row, "away_sets", None), home_score, away_score,
        )
    matchday = getattr(row, "matchday", None)
    if isinstance(matchday, str) and matchday.isdecimal():
        record["matchday"] = int(matchday)
        record["matchday_available_at"] = row.matchday_available_at
    for side in ("home", "away"):
        source = getattr(row, f"{side}_participant_source", None)
        source_id = getattr(row, f"{side}_source_participant_id", None)
        if source and source_id is not None:
            record[f"{side}_participant_identity"] = {"source": source, "source_participant_id": int(source_id)}
    return record


def _attach_card_totals(football_records: List[Dict[str, Any]], profile: CompetitionRules) -> None:
    """Add per-side card counts to football records; an unrecorded count stays None."""
    include_second_yellow = any(stat == SECOND_YELLOW_CARD_STAT[0] for stat, _ in profile.standings.fair_play_weights)
    totals = DisciplinaryIncidentRepository(db_manager).get_event_card_totals(
        "sofascore", [record["event_id"] for record in football_records], include_second_yellow=include_second_yellow,
    )
    card_stats = (*FOOTBALL_CARD_STATS, SECOND_YELLOW_CARD_STAT) if include_second_yellow else FOOTBALL_CARD_STATS
    for record in football_records:
        for side in ("home", "away"):
            for stat, kind in card_stats:
                record[f"{side}_{stat}"] = totals.get((record["event_id"], side, kind))


def _regular_season_scope(cutoff, competition_id, unique_tournament_id, season_year, season_id):
    where = "WHERE v.round = 'regular_season' AND v.starts_at < :cutoff_dt"
    params = {"cutoff_dt": cutoff}
    if competition_id is not None:
        where += " AND v.competition_id = :competition_id"
        params["competition_id"] = int(competition_id)
    elif unique_tournament_id is not None:
        where += " AND v.source_unique_tournament_id = :source_unique_tournament_id"
        params["source_unique_tournament_id"] = unique_tournament_id

    if season_year is not None:
        where += " AND v.season_year = :season_year"
        params["season_year"] = int(season_year)
    else:
        where += " AND v.season_id = :season_id"
        params["season_id"] = int(season_id)
    return where, params


def read_season_progress(*, profile: CompetitionRules, season_year: int, competition_id: int,
                         cutoff: datetime) -> SeasonProgress:
    """Read competition progress without building or caching rankings or team histories."""
    where, params = _regular_season_scope(cutoff, competition_id, None, season_year, None)
    query = text(f"""
        SELECT v.home_team, v.away_team, v.starts_at, v.finished_at, v.sport
        FROM season_events_with_results v
        {where}
    """)
    played = Counter()
    with db_manager.get_session() as session:
        for row in session.execute(query, params):
            if available_at(row.starts_at, row.finished_at, row.sport) < cutoff:
                played.update((row.home_team, row.away_team))
    return resolve_season_progress(profile, season_year, cutoff, played.values())


class HistoricalStandingsCalculator:
    """Compute standings at any point in time for a collected season."""

    def __init__(self):
        self._cache: Dict[Tuple[Optional[int], float, str, Optional[int], Optional[int], Optional[int], Optional[int]], Dict[str, Any]] = {}

    def _fetch_match_records_before_cutoff(
        self,
        season_id: Optional[int],
        cutoff_timestamp: float,
        source_unique_tournament_id: Optional[int],
        competition_id: Optional[int] = None,
        season_year: Optional[int] = None,
        *,
        profile: CompetitionRules,
    ) -> List[Dict[str, Any]]:
        cutoff_dt = from_unix_timestamp(cutoff_timestamp)
        # Period scores are read only where the rules compare regulation scores; LEFT JOIN keeps
        # the games that carry no periods.
        regulation_scores_only = profile.standings.regulation_scores_only
        group_columns = group_joins = ""
        if profile.grouping_method != GroupingMethod.LEAGUE_WIDE:
            group_columns = """
                , v.competition_id, hg.group_name AS home_group, ag.group_name AS away_group,
                  hg.division_name AS home_division, ag.division_name AS away_division"""
            group_joins = """
                LEFT JOIN competition_season_group_memberships hg
                    ON hg.competition_id = v.competition_id AND hg.season_id = v.season_id
                    AND hg.participant_id = e.home_participant_id
                LEFT JOIN competition_season_group_memberships ag
                    ON ag.competition_id = v.competition_id AND ag.season_id = v.season_id
                    AND ag.participant_id = e.away_participant_id
            """
        needs_matchday = any(RankingMetric.BALANCED_AWAY_GOALS in step.metrics
                             for step in profile.standings.closing_projection_criteria)
        query_sql = """
            SELECT
                v.event_id, v.season_id, v.season_year, v.starts_at, v.home_team, v.away_team,
                v.home_score, v.away_score, v.winner, v.result_subtype, v.sport, v.finished_at,
                hp.source AS home_participant_source,
                hp.source_participant_id AS home_source_participant_id,
                ap.source AS away_participant_source,
                ap.source_participant_id AS away_source_participant_id{regulation_columns}{matchday_column}{group_columns}
            FROM season_events_with_results v
            JOIN events e ON e.id = v.event_id
            LEFT JOIN participants hp ON hp.participant_id = e.home_participant_id
            LEFT JOIN participants ap ON ap.participant_id = e.away_participant_id{regulation_join}{matchday_join}{group_joins}
        """.format(
            group_columns=group_columns,
            group_joins=group_joins,
            regulation_columns=", r.home_sets, r.away_sets" if regulation_scores_only else "",
            regulation_join=" LEFT JOIN results r ON r.event_id = v.event_id" if regulation_scores_only else "",
            matchday_column=", matchday.value AS matchday, matchday.received_at AS matchday_available_at" if needs_matchday else "",
            matchday_join="""
            LEFT JOIN LATERAL (
                SELECT COALESCE(o.payload #>> '{event,roundInfo,round}', o.payload #>> '{roundInfo,round}') AS value,
                       o.received_at
                FROM event_outcome_observations o
                WHERE o.event_id = e.id AND o.source = 'sofascore' AND o.received_at < :cutoff_dt
                  AND COALESCE(o.payload #>> '{event,roundInfo,round}', o.payload #>> '{roundInfo,round}') IS NOT NULL
                ORDER BY o.received_at, o.observation_id LIMIT 1
            ) matchday ON true""" if needs_matchday else "",
        )
        where, query_params = _regular_season_scope(
            cutoff_dt, competition_id, source_unique_tournament_id, season_year, season_id,
        )
        # The event id breaks kickoff ties so the stored inputs and their fingerprints are reproducible.
        query = text(f"{query_sql}\n{where}\nORDER BY v.starts_at, v.event_id")

        match_records: List[Dict[str, Any]] = []
        football_records: List[Dict[str, Any]] = []
        with db_manager.get_session() as session:
            for row in session.execute(query, query_params):
                record = _match_record_from_row(row, regulation_scores_only)
                # Started is not finished: an event still in play at the cutoff has a stored score
                # that was not known then.
                if record["available_at"] >= cutoff_dt:
                    continue
                if getattr(row, "sport", None) == "Football":
                    football_records.append(record)
                match_records.append(record)

        _attach_card_totals(football_records, profile)
        return match_records

    def _previous_season_ranks(self, profile, season_id, season_year, cutoff, competition_id, unique_id):
        if not any(RankingMetric.PREVIOUS_SEASON_RANK in step.metrics
                   for step in profile.standings.in_season_criteria):
            return {}
        if season_year is None:
            with db_manager.get_session() as session:
                season_year = session.scalar(select(Season.year).where(Season.id == season_id))
        if season_year is None:
            return {}
        matches = self._fetch_match_records_before_cutoff(
            season_id, cutoff, unique_id, competition_id, season_year - 1, profile=profile,
        )
        stats = {}
        for match in matches:
            _register_match_record(match, stats, profile, season_id)
        # Only a completed previous edition, measured against its own configured format, ranks the ties.
        progress = _cut_progress(profile, season_year - 1, from_unix_timestamp(cutoff), stats)
        if progress.ratio != 1.0:
            return {}
        standings = _finalize_standings_snapshot(stats, profile, matches, progress)
        return {
            identity: row["rank"] for name, row in standings.items()
            if row["rank"] is not None and (identity := standing_identity(row, name)) is not None
        }

    def calculate_standings_bundle_at(
        self,
        season_id: Optional[int],
        cutoff_timestamp: float,
        sport: str = None,
        source_unique_tournament_id: Optional[int] = None,
        source_tournament_id: Optional[int] = None,
        competition_id: Optional[int] = None,
        season_year: Optional[int] = None,
        send_debug_standings: bool = False,
    ) -> Dict[str, Any]:
        cache_key = (
            season_id,
            cutoff_timestamp,
            sport or "",
            source_unique_tournament_id,
            source_tournament_id,
            competition_id,
            season_year,
        )
        if cache_key in self._cache:
            cached_bundle = self._cache[cache_key]
            # Cached bundles are always stored normalized; return a copy so
            # callers cannot mutate the cached payload.
            if send_debug_standings:
                logger.info(format_standings_table_for_telegram(cached_bundle["standings"], "Current standings"))
            return {
                **cached_bundle,
                "match_records": _serialize_match_records(cached_bundle.get("match_records", [])),
            }

        try:
            bundle = self._calculate_standings_bundle_internal(
                season_id=season_id,
                cutoff_timestamp=cutoff_timestamp,
                sport=sport,
                source_unique_tournament_id=source_unique_tournament_id,
                source_tournament_id=source_tournament_id,
                competition_id=competition_id,
                season_year=season_year,
            )
            bundle = {
                **bundle,
                "match_records": _serialize_match_records(bundle.get("match_records", [])),
            }
            if send_debug_standings:
                logger.info(format_standings_table_for_telegram(bundle["standings"], "Current standings"))
            if not any(row.get("ranking_reason") == RankingIssue.MISSING_GROUP_MEMBERSHIP
                       for row in bundle["standings"].values()):
                self._cache[cache_key] = bundle
            return bundle
        except Exception as exc:
            logger.error("Error computing standings for season %s: %s", season_id, exc)
            return {
                "standings": {},
                "match_records": [],
                "league_totals_context": None,
                "status": "ERROR",
                "error": str(exc),
            }


    def calculate_standings_timeline(
        self,
        season_id: int,
        cutoff_timestamps: Iterable[float],
        source_unique_tournament_id: Optional[int] = None,
        competition_id: Optional[int] = None,
        season_year: Optional[int] = None,
        *,
        progress_by_cutoff: dict[float, SeasonProgress] | None = None,
    ) -> Dict[float, Dict[str, Dict]]:
        """Compute standings snapshots for many cutoffs with one league fetch.

        Returns a mapping of each requested cutoff timestamp to the same
        standings payload that calculate_standings_bundle_at()["standings"] would produce for that
        cutoff, but performing a single league-wide SQL query instead of one
        per cutoff. An optional mapping receives the progress each snapshot was ranked with,
        including zero-result cuts, only after a successful calculation.
        On failure every cutoff maps to an empty dict.
        """
        unique_cutoffs = sorted({float(cutoff) for cutoff in cutoff_timestamps})
        if not unique_cutoffs:
            return {}

        try:
            snapshots, progress = self._calculate_standings_timeline_internal(
                season_id=season_id,
                unique_cutoffs=unique_cutoffs,
                source_unique_tournament_id=source_unique_tournament_id,
                competition_id=competition_id,
                season_year=season_year,
            )
            if progress_by_cutoff is not None:
                progress_by_cutoff.update(progress)
            return snapshots
        except Exception as exc:
            logger.error("Error computing standings timeline for season %s: %s", season_id, exc)
            return {cutoff: {} for cutoff in unique_cutoffs}

    def _calculate_standings_timeline_internal(
        self,
        season_id: int,
        unique_cutoffs: List[float],
        source_unique_tournament_id: Optional[int],
        competition_id: Optional[int] = None,
        season_year: Optional[int] = None,
    ) -> Tuple[Dict[float, Dict[str, Dict]], Dict[float, SeasonProgress]]:
        profile = get_competition_profile_for_local_id(competition_id, season_year, season_id)
        if profile is None:
            raise ValueError(f"No competition profile configured for competition_id={competition_id}")

        # One league-wide fetch bounded by the latest cutoff covers every
        # earlier snapshot: records are re-filtered in memory per cutoff.
        match_records = self._fetch_match_records_before_cutoff(
            season_id=season_id,
            cutoff_timestamp=unique_cutoffs[-1],
            source_unique_tournament_id=source_unique_tournament_id,
            competition_id=competition_id,
            season_year=season_year,
            profile=profile,
        )
        # A match joins the table when its result becomes available, which need not follow kickoff
        # order: a later kickoff can finish before an earlier, longer one. Stats only add up, so they
        # take records in availability order while the records handed to the ranker keep kickoff order.
        available = [record["available_at"].timestamp() for record in match_records]
        availability_order = sorted(range(len(match_records)), key=available.__getitem__)

        edition_year = _edition_year(season_year, match_records)
        snapshots: Dict[float, Dict[str, Dict]] = {}
        progress_by_cutoff: Dict[float, SeasonProgress] = {}
        team_stats: Dict[str, Dict[str, object]] = {}
        applied = [False] * len(match_records)
        applied_count = 0

        carryovers = _fair_play_carryover_snapshots(profile, season_id, season_year, unique_cutoffs)
        previous_ranks = self._previous_season_ranks(
            profile, season_id, season_year, unique_cutoffs[0], competition_id, source_unique_tournament_id,
        )
        for cutoff, carryover in zip(unique_cutoffs, carryovers):
            while applied_count < len(availability_order) and available[availability_order[applied_count]] < cutoff:
                index = availability_order[applied_count]
                _register_match_record(match_records[index], team_stats, profile, season_id)
                applied[index] = True
                applied_count += 1

            cutoff_dt = from_unix_timestamp(cutoff)
            snapshot_matches = [
                record if record.get("matchday_available_at", record["available_at"]) < cutoff_dt
                else {key: value for key, value in record.items() if key != "matchday"}
                for record, is_applied in zip(match_records, applied) if is_applied
            ]
            # The successful result fetch and strict cutoff also establish zero available results.
            progress = progress_by_cutoff[cutoff] = _cut_progress(profile, edition_year, cutoff_dt, team_stats)
            snapshots[cutoff] = _finalize_standings_snapshot(
                team_stats, profile, snapshot_matches, progress, carryover, previous_ranks,
            )

        return snapshots, progress_by_cutoff

    def _calculate_standings_bundle_internal(
        self,
        season_id: Optional[int],
        cutoff_timestamp: float,
        sport: str,
        source_unique_tournament_id: Optional[int] = None,
        source_tournament_id: Optional[int] = None,
        competition_id: Optional[int] = None,
        season_year: Optional[int] = None,
    ) -> Dict[str, Any]:
        profile = get_competition_profile_for_local_id(competition_id, season_year, season_id)
        if profile is None:
            raise ValueError(f"No competition profile configured for competition_id={competition_id}")

        match_records = self._fetch_match_records_before_cutoff(
            season_id=season_id,
            cutoff_timestamp=cutoff_timestamp,
            source_unique_tournament_id=source_unique_tournament_id,
            competition_id=competition_id,
            season_year=season_year,
            profile=profile,
        )
        team_stats: Dict[str, Dict[str, object]] = {}
        for row in match_records:
            _register_match_record(row, team_stats, profile, season_id)

        carryover = next(_fair_play_carryover_snapshots(profile, season_id, season_year, (cutoff_timestamp,)))
        previous_ranks = self._previous_season_ranks(
            profile, season_id, season_year, cutoff_timestamp, competition_id, source_unique_tournament_id,
        )
        progress = _cut_progress(
            profile, _edition_year(season_year, match_records), from_unix_timestamp(cutoff_timestamp), team_stats,
        )
        standings = _finalize_standings_snapshot(
            team_stats, profile, match_records, progress, carryover, previous_ranks,
        )
        league_totals_context = _build_league_totals_context(
            season_id=season_id,
            cutoff_timestamp=cutoff_timestamp,
            sport=sport,
            source_unique_tournament_id=source_unique_tournament_id,
            source_tournament_id=source_tournament_id,
            match_records=match_records,
            team_stats=team_stats,
            standings=standings,
        )

        return {
            "standings": standings,
            "season_ids": tuple(sorted({record["season_id"] for record in match_records
                                        if record.get("season_id") is not None})),
            "match_records": match_records,
            "league_totals_context": league_totals_context,
            "status": "ACTIVE",
            "error": None,
        }


    def clear_cache(self):
        """Clear the internal cache."""
        self._cache.clear()


standings_calculator = HistoricalStandingsCalculator()


__all__ = [
    "HistoricalStandingsCalculator",
    "read_season_progress",
    "standings_calculator",
]
