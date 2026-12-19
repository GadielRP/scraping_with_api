import json
import sys
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from modules.competition import competition_ids
from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_berths
from modules.competition.competition_profiles import get_competition_profile
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.season_aggregate import SeasonStanding
from modules.competition.standings_rows import table_rows
from modules.jobs.pre_start_check_job.pillar_pipeline import _write_debug_json
from modules.pillars.context import CompetitionContext
from scripts.development.canonical import compute_season_standings as cli
from scripts.development.canonical.compute_season_standings import _no_results_message


def test_an_empty_table_points_a_season_id_to_its_year():
    seasons = {104612: SimpleNamespace(year=2026, name="CBA 26/27"), 2026: SimpleNamespace(year=2026, name="x")}
    session = SimpleNamespace(get=lambda _model, key: seasons.get(key))
    competition = SimpleNamespace(display_name="China CBA")

    assert _no_results_message(session, competition, 104612).endswith(
        "104612 is the id of season CBA 26/27; use --season-year 2026.")
    assert _no_results_message(session, competition, 1999) == "No stored results for China CBA in season year 1999."


@pytest.fixture
def command(monkeypatch):
    competition = SimpleNamespace(competition_id=310, display_name="Clausura",
                                  source_unique_tournament_id=155, source_tournament_id=156467)
    monkeypatch.setattr(cli.Config, "TIMEZONE", "America/Mexico_City")
    monkeypatch.setattr(cli.db_manager, "get_session", lambda: nullcontext(None))
    monkeypatch.setattr(cli, "_matching_competitions", lambda *_: [competition])
    monkeypatch.setattr(cli, "get_competition_profile_for_local_id",
                        lambda _, year: get_competition_profile(competition_ids.ARGENTINA_CLAUSURA, year))
    monkeypatch.setattr(cli, "send_telegram_message", Mock())
    return ["compute", "--season-year", "2026", "--competition", "310", "--cutoff-date", "2026-12-14"]


def test_local_day_includes_evening_results_without_sending_telegram(command, monkeypatch, capsys):
    calculate = Mock(return_value={"standings": {"Club": {"rank": 1}}, "season_ids": (87913,)})
    monkeypatch.setattr(cli.standings_calculator, "calculate_standings_bundle_at", calculate)
    monkeypatch.setattr(cli, "debug_standings_enabled", lambda: False)
    monkeypatch.setattr(sys, "argv", [*command, "--standings-json"])
    cli.main()
    cutoff = datetime(2026, 12, 15, 6, tzinfo=timezone.utc)
    assert calculate.call_args.kwargs["cutoff_timestamp"] == cutoff.timestamp()
    report = json.loads(capsys.readouterr().out)
    assert report["cutoff_exclusive_utc"] == cutoff.isoformat()
    assert report["standings"]["Club"]["rank"] == 1
    cli.send_telegram_message.assert_not_called()


def test_annual_table_and_qualification_share_the_cutoff(command, monkeypatch):
    row = SeasonStanding(ParticipantIdentity("sofascore", 1), "Club", rank=1, points=3, games_played=1,
                         wins=1, draws=0, losses=0, goals_for=1, goals_against=0, goal_diff=1, ranking_reason=None)
    annual = Mock(return_value=SimpleNamespace(standings=[row], season_ids=(87913,),
                                               standings_policy="in_season", season_completion_ratio=0.5))
    prepare = Mock(return_value=SimpleNamespace(berth_allocation=None))
    monkeypatch.setattr(cli, "calculate_season_aggregate_standings", annual)
    monkeypatch.setattr(cli, "build_competition_context", lambda _: CompetitionContext(*[None] * 8))
    monkeypatch.setattr(cli, "resolve_p1_competition_context", lambda _, context: context)
    monkeypatch.setattr(cli, "prepare_qualification", prepare)
    monkeypatch.setattr(cli, "debug_standings_enabled", lambda: True)
    monkeypatch.setenv("PERSONAL_CHAT_ID", "test")
    monkeypatch.setattr(sys, "argv", [*command, "--annual"])
    cli.main()
    cutoff = datetime(2026, 12, 15, 6, tzinfo=timezone.utc)
    assert annual.call_args.kwargs["kickoff_cutoff"] == prepare.call_args.kwargs["as_of"] == cutoff
    assert prepare.call_args.args[0].starts_at == cutoff
    assert "2026-12-14 (America/Mexico_City)" in cli.send_telegram_message.call_args_list[0].args[0]


@pytest.fixture
def saved_context(tmp_path, monkeypatch):
    """A LaLiga context written by the pre-start pipeline's own JSON writer, and the command that reads it."""
    profile = get_competition_profile(competition_ids.LALIGA, 2026)
    standings = {
        f"Club {rank}": {
            "rank": rank, "ranking_order": rank, "points": 80 - rank, "gp": 30, "games_played": 30,
            "standings_policy": "in_season", "season_completion_ratio": 0.75,
            "participant_identity": ParticipantIdentity("sofascore", rank),
        }
        for rank in range(1, 21)
    }
    rules = build_qualification_rules(profile)
    context = CompetitionContext(
        132, "sofascore", 36, 8, "LaLiga", "LaLiga", "laliga", "laliga", competitive_rules=profile,
        current_season_format=profile.resolve_standings_format(2026, "regular_season"),
        current_standings=standings, current_standings_cutoff=datetime(2027, 4, 3, 19, tzinfo=timezone.utc),
        berth_allocation=allocate_berths(
            rules, table_rows(standings), season_year=2026, profile_identity=competition_ids.LALIGA,
            tournament_evidence=(),
        ),
    )
    monkeypatch.setattr(cli.Config, "TIMEZONE", "America/Mexico_City")
    monkeypatch.setattr(cli.db_manager, "get_session", lambda: pytest.fail("a saved context needs no database"))
    monkeypatch.setattr(cli, "debug_standings_enabled", lambda: True)
    monkeypatch.setattr(cli, "send_telegram_message", Mock())
    monkeypatch.setenv("PERSONAL_CHAT_ID", "test")
    path = tmp_path / "competition_context.json"

    def run(*flags, **changes):
        _write_debug_json(path, replace(context, **changes))
        monkeypatch.setattr(sys, "argv", ["compute", "--competition-context", str(path), *flags])
        cli.main()

    return context, run


def test_a_saved_context_sends_the_same_reports_without_the_database(saved_context):
    context, run = saved_context
    run()
    table, berths = (call.args[0] for call in cli.send_telegram_message.call_args_list)
    title = ("LaLiga | year=2026 | at 2027-04-03 13:00 (America/Mexico_City) | "
             "policy=in_season completion=75.0%")
    assert table == cli.format_standings_table_for_telegram(context.current_standings, title)
    assert berths == cli.format_berth_allocation_for_telegram(
        context.berth_allocation, title, season_year=2026, relegation_projected=True,
        retention_zones=cli.division_retention_table_zones(context.competitive_rules, context.current_standings),
    )


def test_a_saved_context_can_print_its_standings_as_json(saved_context, capsys):
    _, run = saved_context
    run("--standings-json")
    report = json.loads(capsys.readouterr().out)
    assert (report["season_year"], report["cutoff_exclusive_utc"]) == (2026, "2027-04-03T19:00:00+00:00")
    assert report["standings"]["Club 1"]["rank"] == 1
    cli.send_telegram_message.assert_not_called()


def test_a_context_saved_without_standings_is_rejected(saved_context, capsys):
    _, run = saved_context
    with pytest.raises(SystemExit):
        run(current_standings=None)
    assert "has no current_standings" in capsys.readouterr().err
