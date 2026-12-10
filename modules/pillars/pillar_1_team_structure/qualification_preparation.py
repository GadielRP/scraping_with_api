"""Load evidence, allocate qualification berths and re-cut objectives before P1 captures its inputs."""


import logging
from dataclasses import replace

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.repositories.tournament_final_repository import (
    read_tournament_eliminations,
    read_tournament_finals,
)
from infrastructure.persistence.repositories.season_aggregate_totals_repository import read_season_members
from modules.standings.season_aggregate import (
    calculate_multiseason_averages,
    calculate_season_aggregate_standings,
)
from modules.standings.calculator import build_standings_snapshot
from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_berths, allocate_phase_berths
from modules.competition.berth_allocation_engine.models import BerthAllocation
from modules.competition.berth_allocation_engine.relegation_engine import resolve_relegation
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.competition_group_memberships import get_team_group
from modules.competition.competition_profiles import apply_european_performance_spot
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import (
    AggregationScope,
    BerthType,
    GroupingMethod,
    ObjectiveType,
    RankingScope,
    RuleStatus,
    SelectionMethod,
    TournamentFinalStatus,
)
from modules.competition.standings_rows import annual_table_rows, standing_identity, table_rows
from shared.temporal import as_utc, utc_now

logger = logging.getLogger(__name__)


def _usable_finals(finals, event_starts_at, cutoff):
    """Keep pre-match finalist evidence within the evaluation window."""
    bound = min(cutoff, as_utc(event_starts_at))
    return tuple(
        replace(item, finalists_known_at=None)
        if item.finalists_known_at is not None and as_utc(item.finalists_known_at) > bound else item
        for item in finals
        if item.status != TournamentFinalStatus.DECIDED or (
            item.starts_at is not None
            and as_utc(item.starts_at) < bound
        )
    )


def _aggregate_inputs(session, profile, annual):
    """Relegated clubs and next season's roster for a table shared by several tournaments."""
    config = profile.qualification_sources
    relegation_rules = tuple(
        rule.rank_selection for rule in profile.objectives or ()
        if rule.objective_type == ObjectiveType.DIVISION_RETENTION
        and rule.status == RuleStatus.CONFIGURED
        and rule.rank_selection.aggregation_scope in (
            AggregationScope.SEASON_AGGREGATE, AggregationScope.MULTISEASON_RECORD)
    )
    average_seasons = next(
        (rule.seasons for rule in relegation_rules
         if rule.selection_method == SelectionMethod.LOWEST_POINTS_AVERAGE and rule.seasons is not None),
        None,
    )
    records = None
    if average_seasons is not None:
        records = calculate_multiseason_averages(
            session, config.shared_table, annual, seasons=average_seasons,
        )
    averages = None if records is None else {record.participant: record.average for record in records}
    relegation = resolve_relegation(relegation_rules, annual.standings, multiseason_averages=averages)
    if not relegation_rules:
        return relegation, None, False, records
    members = frozenset(ParticipantIdentity(*row) for row in read_season_members(
        session, config.shared_table.sources,
        season_year=annual.season_year + config.destination_season_offset,
        known_at=annual.kickoff_cutoff,
    ))
    roster = members if len(members) == config.shared_table.number_of_teams else None
    return relegation, roster, roster is None, records


def _season_completion_ratio(streak):
    """Progress of the whole competition, as stamped on its current standings rows."""
    standings = getattr(streak, "current_standings", None)
    rows = standings.values() if isinstance(standings, dict) else standings or ()
    return next((row.get("season_completion_ratio") for row in rows if isinstance(row, dict)), None)


def prepare_qualification(event, competition, streak, *, as_of=None):
    profile = competition.competitive_rules
    rules = build_qualification_rules(profile) if profile is not None else None
    season_year = event.season_year
    if rules is None or season_year is None:
        return replace(competition, berth_allocation=None)

    profile_identity = CompetitionIdentity(
        source_unique_tournament_id=competition.source_unique_tournament_id,
        source_tournament_id=competition.source_tournament_id,
        source=competition.source,
        competition_name=competition.display_name or competition.canonical_name,
    )
    with_eps = apply_european_performance_spot(
        profile_identity, profile, season_year, _season_completion_ratio(streak),
    )
    if with_eps is not profile:
        profile, rules = with_eps, build_qualification_rules(with_eps)
        competition = replace(competition, competitive_rules=profile)

    # Freeze the evaluation instant. A retrospective evaluation may use evidence
    # already available now, even when it was persisted after the event kickoff.
    now = utc_now()
    cutoff = as_utc(as_of or now)
    config = profile.qualification_sources
    shared_table = config.shared_table if config is not None else None
    current_standings = getattr(streak, "current_standings", None)
    phases = ()
    if rules.phase_berths and current_standings:
        metadata = next(iter(current_standings.values()))
        match_records = (getattr(streak, "league_totals_context", None) or {}).get("matches")
        policy = metadata.get("standings_policy", "in_season")
        completion = metadata.get("season_completion_ratio")
        phase_tables = {}
        for scope in {rule.rank_selection.ranking_scope for rule in rules.phase_berths}:
            snapshot = current_standings
            if scope != RankingScope.GLOBAL or profile.grouping_method != GroupingMethod.LEAGUE_WIDE:
                snapshot = build_standings_snapshot(
                    current_standings, profile, match_records, ranking_scope=scope,
                    standings_policy=policy, season_completion_ratio=completion,
                )
            phase_tables[scope] = table_rows(snapshot) or ()
        rank_pool = None
        if profile.phase_division_grouping is not None:
            division_input = {
                name: dict(stats, division=get_team_group(name, profile.phase_division_grouping))
                for name, stats in current_standings.items()
            }
            division_snapshot = build_standings_snapshot(
                division_input, profile, match_records, ranking_scope=RankingScope.DIVISION,
                standings_policy=policy, season_completion_ratio=completion,
            )
            phase_tables[RankingScope.DIVISION] = table_rows(division_snapshot) or ()
            names = {standing_identity(stats, name): name for name, stats in current_standings.items()}

            def rank_pool(rows):
                candidates = {names[row.participant]: current_standings[names[row.participant]] for row in rows}
                return table_rows(build_standings_snapshot(
                    candidates, profile, match_records, ranking_scope=RankingScope.GLOBAL,
                    standings_policy=policy, season_completion_ratio=completion,
                )) or ()

        phases = allocate_phase_berths(
            rules.phase_berths, phase_tables, profile_identity, rank_pool=rank_pool,
            season_complete=completion == 1.0,
        )
    phase_allocation = BerthAllocation(season_year, phases) if phases else None
    if not (rules.table_berths or rules.tournament_berths):
        return replace(competition, berth_allocation=phase_allocation)
    table = None
    scoped_standings = {}
    relegated, roster, eligibility_unconfirmed, records = frozenset(), None, False, None
    with db_manager.get_session() as session:
        if shared_table is not None:
            annual = calculate_season_aggregate_standings(
                session, shared_table, season_year=season_year,
                kickoff_cutoff=min(cutoff, as_utc(event.starts_at)),
            )
            # The berth engine reads the annual table under the league-table contract; the original
            # aggregate still feeds relegation and the report.
            table = annual.standings
            standings = annual_table_rows(table)
            relegation, roster, eligibility_unconfirmed, records = _aggregate_inputs(session, profile, annual)
            relegated = frozenset(relegation.participants)
        else:
            standings = table_rows(current_standings)
            ranking_scopes = {
                rule.rank_selection.ranking_scope for rule in rules.table_berths
                if rule.rank_selection is not None and rule.rank_selection.ranking_scope != RankingScope.GLOBAL
            }
            if standings and ranking_scopes:
                snapshot_metadata = next(iter(current_standings.values()))
                match_records = (getattr(streak, "league_totals_context", None) or {}).get("matches")
                for ranking_scope in ranking_scopes | {RankingScope.GLOBAL}:
                    scoped_standings[ranking_scope] = table_rows(build_standings_snapshot(
                        current_standings, profile, match_records,
                        ranking_scope=ranking_scope,
                        standings_policy=snapshot_metadata.get("standings_policy", "in_season"),
                        season_completion_ratio=snapshot_metadata.get("season_completion_ratio"),
                    ))
                standings = scoped_standings.pop(RankingScope.GLOBAL)
                if any(rows is None for rows in scoped_standings.values()):
                    standings = None
        if standings is None and (shared_table is None or table):
            logger.warning(
                "Qualification skipped: standings lack participant identity, ordering or group membership "
                "event_id=%s competition=%s", event.event_id, competition.canonical_name or competition.display_name,
            )
        if not standings:
            return replace(competition, berth_allocation=phase_allocation)
        competitions = tuple(dict.fromkeys(rule.competition for rule in rules.tournament_berths))
        finals = _usable_finals(
            read_tournament_finals(session, competitions, season_year, cutoff, read_at=now),
            event.starts_at, cutoff,
        )
        eliminations = {
            rule.competition: read_tournament_eliminations(
                session, rule.competition, season_year, rule.replacement_rounds, cutoff, read_at=now,
            )
            for rule in rules.tournament_berths if rule.replacement_rounds
        }

    outcome = allocate_berths(
        rules, standings,
        season_year=season_year,
        profile_identity=profile_identity,
        tournament_evidence=finals,
        scoped_standings=scoped_standings,
        bracket_eliminations=eliminations,
        excluded_participants=relegated,
        next_season_roster=roster,
        eligibility_unconfirmed=eligibility_unconfirmed,
        table_membership_complete=(
            shared_table is None and len(standings) == profile.number_of_teams
            and _season_completion_ratio(streak) == 1.0
        ),
    )
    allocation = replace(outcome, table=table, multiseason_records=records, berths=(*outcome.berths, *phases))
    logger.info(
        "Qualification allocated event_id=%s competition=%s season_year=%s as_of=%s destination_season_year=%s berths=%s",
        event.event_id,
        competition.canonical_name or competition.display_name,
        season_year,
        cutoff.isoformat(),
        allocation.destination_season_year,
        [(b.source, b.participant, b.table_rank, b.resolution.value, b.issue)
         for b in allocation.berths if b.berth_type is BerthType.TOURNAMENT or b.issue],
    )
    return replace(competition, berth_allocation=allocation)
