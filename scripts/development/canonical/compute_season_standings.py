"""Simulate standings through a local calendar day or across all stored results.

Examples:
    python -m scripts.development.canonical.compute_season_standings --season-year 2026 --competition NBA
    python -m scripts.development.canonical.compute_season_standings --season-year 2026 --competition NBA --cutoff-date 2026-12-14 --standings-json
    python -m scripts.development.canonical.compute_season_standings --season-year 2026 --competition 310 --annual
    python -m scripts.development.canonical.compute_season_standings --season-year 2026 --competition LIGA_MX_APERTURA

The cutoff is exclusive at the next local midnight. Without a date, a far-future
bound includes every stored result for the selected season.
The tie-break sequence is chosen from the stored results: the closing sequence applies
only when every game of the season is stored (100 %); otherwise the in-season one does.
The report title shows the policy used and the season completion ratio.
A second message lists which clubs reach which competition. It comes from the same
competition context the pre-start pipeline builds: the profile bound by
resolve_p1_competition_context and the berths allocated by prepare_qualification.
"""

import argparse
import json
import os
from dataclasses import asdict
from datetime import date, datetime, timezone
from types import SimpleNamespace

from sqlalchemy import func, or_, select

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.models import Competition, Season
from infrastructure.persistence.repositories.competition_repository import (
    CompetitionRepository, get_competition_profile_for_local_id,
)
from modules.competition import competition_ids
from modules.competition.competition_identity import CompetitionIdentity
from modules.standings.telegram_report import (
    format_completion_ratio,
    format_annual_standings_table_for_telegram,
    format_berth_allocation_for_telegram,
    format_season_standings_title,
    format_standings_table_for_telegram,
    format_fair_play_table_for_telegram,
    debug_standings_enabled,
)
from infrastructure.network.telegram import send_telegram_message
from infrastructure.settings import Config
from shared.temporal import local_day_bounds_utc
from modules.standings.season_aggregate import calculate_season_aggregate_standings
from modules.standings.calculator import standings_calculator
from modules.competition.berth_allocation_engine.relegation_engine import division_retention_table_zones
from modules.competition.rule_terms import GroupingMethod, RankingIssue, RankingMetric
from modules.pillars.context import EventIdentity, build_competition_context
from modules.pillars.pillar_1_team_structure.competition_context_resolver import resolve_p1_competition_context
from modules.pillars.pillar_1_team_structure.qualification_preparation import prepare_qualification


def _policy_label(policy, ratio):
    return f"policy={policy} completion={format_completion_ratio(ratio)}"


def _matching_competitions(session, value):
    """Resolve a local ID, a catalogue name or symbol, or a database name."""
    value = value.strip()
    if value.isdecimal():
        competition = session.get(Competition, int(value))
        return [competition] if competition is not None else []

    identity = getattr(competition_ids, value.upper(), None)
    identities = (identity,) if isinstance(identity, CompetitionIdentity) else tuple(
        item for item, name in competition_ids.COMPETITION_NAMES.items() if name.casefold() == value.casefold()
    )
    if identities:
        local_ids = CompetitionRepository.get_local_ids_for_identities(session, identities)
        return session.scalars(select(Competition).where(Competition.competition_id.in_(local_ids))).all()

    name = value.lower()
    competitions = session.scalars(select(Competition).where(or_(
        func.lower(Competition.display_name) == name,
        func.lower(Competition.canonical_name) == name,
    ))).all()
    return [item for item in competitions if item.display_name.lower() == name] or competitions


def _no_results_message(session, competition, season_year, cutoff_date=None):
    """Explain an empty table, and catch a season id passed where the year belongs."""
    through = f" through {cutoff_date} ({Config.TIMEZONE})" if cutoff_date else ""
    message = f"No stored results for {competition.display_name} in season year {season_year}{through}."
    season = session.get(Season, season_year)
    if season is not None and season.year != season_year:
        message += f" {season_year} is the id of season {season.name}; use --season-year {season.year}."
    return message


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season-year", required=True, type=int, help="Starting year of the season (e.g. 2026 for 2026/27).")
    parser.add_argument("--competition", "--competition-id", required=True,
                        help="Local competition ID, competition_ids.py name or symbol, or exact database name (case insensitive).")
    parser.add_argument("--annual", action="store_true", help="Use the profile's shared season aggregate table.")
    parser.add_argument("--cutoff-date", type=date.fromisoformat, metavar="YYYY-MM-DD",
                        help=f"Include results available through this day in {Config.TIMEZONE}.")
    parser.add_argument("--standings-json", action="store_true",
                        help="Print only the standings as JSON, skipping Telegram and berth allocation.")
    arguments = parser.parse_args()
    if not arguments.standings_json and not debug_standings_enabled():
        parser.error("Configure TELEGRAM_BOT_TOKEN and PERSONAL_CHAT_ID to send standings.")
    with db_manager.get_session() as session:
        competitions = _matching_competitions(session, arguments.competition)
        if len(competitions) != 1:
            matches = ", ".join(f"{item.competition_id}: {item.display_name}" for item in competitions)
            parser.error(f"Specify exactly one competition. Matches: {matches or 'none'}")
        competition = competitions[0]
        season_year = arguments.season_year
        profile = get_competition_profile_for_local_id(competition.competition_id, season_year)
        if profile is None:
            parser.error(f"No sporting profile for competition_id={competition.competition_id}")
        # Year 3000 is also representable by Windows' Unix timestamp conversion.
        cutoff = (local_day_bounds_utc(arguments.cutoff_date, Config.TIMEZONE)[1]
                  if arguments.cutoff_date else datetime(3000, 1, 1, tzinfo=timezone.utc))
        if arguments.annual:
            sources = profile.qualification_sources
            if sources is None or sources.shared_table is None:
                parser.error("Annual mode requires a shared table in the profile.")
            result = calculate_season_aggregate_standings(
                session, sources.shared_table, season_year=season_year, kickoff_cutoff=cutoff,
            )
            if not result.standings:
                parser.error(_no_results_message(session, competition, season_year, arguments.cutoff_date))
            policy_name = result.standings_policy
            completion_ratio = result.season_completion_ratio
            season_ids = result.season_ids
            standings = {row.name: asdict(row) for row in result.standings}
            standings_rules = sources.shared_table.standings
        else:
            result = standings_calculator.calculate_standings_bundle_at(
                season_id=None, season_year=season_year, cutoff_timestamp=cutoff.timestamp(),
                competition_id=competition.competition_id,
                source_unique_tournament_id=competition.source_unique_tournament_id,
                source_tournament_id=competition.source_tournament_id,
            )
            if result.get("status") == "ERROR":
                parser.error(result["error"])
            if not result["standings"]:
                parser.error(_no_results_message(session, competition, season_year, arguments.cutoff_date))
            standings = result["standings"]
            if profile.grouping_method != GroupingMethod.LEAGUE_WIDE and any(
                row.get("ranking_reason") == RankingIssue.MISSING_GROUP_MEMBERSHIP for row in standings.values()
            ):
                missing = [name for name, row in standings.items() if row.get("group") == "UNKNOWN"]
                parser.error(
                    f"Incomplete season groups for competition={competition.competition_id} "
                    f"season_ids={result['season_ids']}: {', '.join(missing)}. "
                    "To backfill missing draws, run python -m scripts.maintenance.sofascore.sync_season_groups "
                    "--all-pending --apply"
                )
            first_row = next(iter(standings.values()), {})
            policy_name = first_row.get("standings_policy", "in_season")
            completion_ratio = first_row.get("season_completion_ratio")
            season_ids = result["season_ids"]
            standings_rules = profile.standings
        if arguments.standings_json:
            print(json.dumps({
                "competition_id": competition.competition_id, "season_year": season_year,
                "season_ids": season_ids, "annual": arguments.annual,
                "cutoff_exclusive_utc": cutoff.isoformat(), "timezone": Config.TIMEZONE,
                "policy": policy_name, "completion": completion_ratio, "standings": standings,
            }, default=str))
            return
        # Annual qualification computes its own shared table and needs no regular-season streak.
        competition_context = build_competition_context(competition)
        streak = SimpleNamespace(
            current_standings=None if arguments.annual else standings,
            league_totals_context=None if arguments.annual else result.get("league_totals_context"),
        )
        title = format_season_standings_title(competition.display_name, season_year, season_ids)
        if arguments.cutoff_date:
            title += f" | through {arguments.cutoff_date} ({Config.TIMEZONE})"
        title += f" | {_policy_label(policy_name, completion_ratio)}"
        report = (format_annual_standings_table_for_telegram(result.standings, title) if arguments.annual
                  else format_standings_table_for_telegram(standings, title))
        event_identity = EventIdentity(
            event_id=0, participants_label=title, starts_at=cutoff, minutes_until_start=None,
            sport="unknown", competition_id=competition.competition_id,
            competition_name=competition.display_name, season_year=season_year,
        )
    send_telegram_message(report, os.environ["PERSONAL_CHAT_ID"])
    criteria = getattr(standings_rules, f"{policy_name}_criteria")
    metrics = {metric for criterion in criteria for metric in criterion.metrics}
    if standings_rules.fair_play_weights and metrics.intersection({
        RankingMetric.NEGATIVE_FAIR_PLAY_POINTS,
        RankingMetric.NEGATIVE_FAIR_PLAY_POINTS_PER_GAME,
        RankingMetric.NEGATIVE_FAIR_PLAY_RED_CARDS,
    }):
        fair_play_report = format_fair_play_table_for_telegram(
            standings, title,
            break_ties_on_red_cards=RankingMetric.NEGATIVE_FAIR_PLAY_RED_CARDS in metrics,
        )
        if fair_play_report:
            send_telegram_message(fair_play_report, os.environ["PERSONAL_CHAT_ID"])

    competition_context = resolve_p1_competition_context(event_identity, competition_context)
    competition_context = prepare_qualification(
        event_identity, competition_context, streak, as_of=cutoff,
    )
    if competition_context.berth_allocation is None:
        print("No berth allocation for this competition and season.")
        return
    send_telegram_message(
        format_berth_allocation_for_telegram(
            competition_context.berth_allocation, title, season_year=season_year,
            retention_zones=division_retention_table_zones(profile, streak.current_standings),
            relegation_projected=completion_ratio != 1.0,
        ),
        os.environ["PERSONAL_CHAT_ID"],
    )


if __name__ == "__main__":
    main()
