"""Load evidence, allocate qualification berths and re-cut objectives before P1 captures its inputs."""


import logging
from dataclasses import replace
from functools import partial

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.repositories.tournament_final_repository import (
    read_semifinal_finalists,
    read_tournament_eliminations,
    read_tournament_finals,
)
from infrastructure.persistence.repositories.season_aggregate_totals_repository import read_season_members
from modules.standings.season_aggregate import (
    calculate_multiseason_averages,
    calculate_season_aggregate_standings,
)
from modules.standings.calculator import build_standings_snapshot
from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_berths
from modules.competition.berth_allocation_engine.models import BerthAllocation
from modules.competition.berth_allocation_engine.phase_standings import allocate_phase_berths_from_standings
from modules.competition.berth_allocation_engine.relegation_engine import resolve_relegation
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.competition_profiles import european_access_at
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import (
    AggregationScope,
    BerthType,
    ObjectiveType,
    RankingScope,
    RuleStatus,
    SelectionMethod,
    TournamentFinalStatus,
)
from modules.competition.standings_rows import annual_table_rows, table_rows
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


def _seeding_ranks(session, seeding_table, season_year, cutoff):
    """Positions of the finished table that decides level ties; empty while results are missing."""
    table = calculate_season_aggregate_standings(
        session, seeding_table, season_year=season_year, kickoff_cutoff=cutoff,
    )
    if table.season_completion_ratio != 1.0:
        return {}
    return {row.participant: row.rank for row in table.standings}


def _with_semifinal_finalists(session, rules, finals, season_year, event_starts_at, cutoff, read_at, knockout_formats):
    """Early-resolution tournaments without usable finalists take them from semifinals ended by the event."""
    bound = min(cutoff, as_utc(event_starts_at))
    for competition in rules.early_resolution_tournaments:
        current = next((item for item in finals if item.competition == competition), None)
        if current is not None and not (
            current.status == TournamentFinalStatus.FINAL_ABSENT
            or current.status in (TournamentFinalStatus.FINAL_FUTURE, TournamentFinalStatus.FINAL_UNFINISHED)
            and current.finalists_known_at is None
        ):
            continue
        knockout_format = knockout_formats.get(competition)
        seeding_table = knockout_format.seeding_table if knockout_format is not None else None
        semifinal = read_semifinal_finalists(
            session, competition, season_year, cutoff, read_at=read_at, knockout_format=knockout_format,
            seeding_ranks=partial(_seeding_ranks, session, seeding_table, season_year, bound)
            if seeding_table is not None else None,
        )
        if semifinal is not None and semifinal.finalists_known_at <= bound:
            finals = (*(item for item in finals if item.competition != competition), semifinal)
    return finals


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

    profile_identity = competition.provider_identity
    # Freeze the evaluation instant. A retrospective evaluation may use evidence
    # already available now, even when it was persisted after the event kickoff.
    now = utc_now()
    cutoff = as_utc(as_of or now)
    adjusted = european_access_at(profile_identity, profile, season_year, _season_completion_ratio(streak), cutoff)
    if adjusted is not profile:
        profile, rules = adjusted, build_qualification_rules(adjusted)
        competition = replace(competition, competitive_rules=profile)

    config = profile.qualification_sources
    shared_table = config.shared_table if config is not None else None
    current_standings = getattr(streak, "current_standings", None)
    phases = allocate_phase_berths_from_standings(
        rules.phase_berths, profile, profile_identity, current_standings,
        (getattr(streak, "league_totals_context", None) or {}).get("matches"),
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
            membership_complete = (
                len(table) == shared_table.number_of_teams and annual.season_completion_ratio == 1.0
            )
            relegation, roster, eligibility_unconfirmed, records = _aggregate_inputs(session, profile, annual)
            relegated = frozenset(relegation.participants)
        else:
            standings = table_rows(current_standings)
            membership_complete = (
                competition.current_season_format is not None
                and len(standings or ()) == competition.current_season_format.number_of_teams
                and _season_completion_ratio(streak) == 1.0
            )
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
                "event_id=%s competition=%s", event.event_id, competition.name,
            )
        if not standings:
            return replace(competition, berth_allocation=phase_allocation)
        competitions = tuple(dict.fromkeys(rule.competition for rule in rules.tournament_berths))
        knockout_formats = config.knockout_formats_in(season_year) if config is not None else {}
        finals = _usable_finals(
            read_tournament_finals(
                session, competitions, season_year, cutoff, read_at=now, knockout_formats=knockout_formats,
            ),
            event.starts_at, cutoff,
        )
        finals = _with_semifinal_finalists(
            session, rules, finals, season_year, event.starts_at, cutoff, now, knockout_formats,
        )
        eliminations = {
            rule.competition: read_tournament_eliminations(
                session, rule.competition, season_year, rule.replacement_rounds, cutoff, read_at=now,
                knockout_format=knockout_formats.get(rule.competition),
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
        table_membership_complete=membership_complete,
    )
    allocation = replace(outcome, table=table, multiseason_records=records, berths=(*outcome.berths, *phases))
    logger.info(
        "Qualification allocated event_id=%s competition=%s season_year=%s as_of=%s destination_season_year=%s berths=%s",
        event.event_id,
        competition.name,
        season_year,
        cutoff.isoformat(),
        allocation.destination_season_year,
        [(b.source, b.participant, b.table_rank, b.resolution.value, b.issue)
         for b in allocation.berths if b.berth_type is BerthType.TOURNAMENT or b.issue],
    )
    return replace(competition, berth_allocation=allocation)
