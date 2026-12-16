import json
import sys
from contextlib import nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from modules.competition import competition_ids
from modules.competition.competition_profiles import get_competition_profile
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.season_aggregate import SeasonStanding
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
    monkeypatch.setattr(cli, "build_competition_context", lambda _: None)
    monkeypatch.setattr(cli, "resolve_p1_competition_context", lambda *_: None)
    monkeypatch.setattr(cli, "prepare_qualification", prepare)
    monkeypatch.setattr(cli, "debug_standings_enabled", lambda: True)
    monkeypatch.setenv("PERSONAL_CHAT_ID", "test")
    monkeypatch.setattr(sys, "argv", [*command, "--annual"])
    cli.main()
    cutoff = datetime(2026, 12, 15, 6, tzinfo=timezone.utc)
    assert annual.call_args.kwargs["kickoff_cutoff"] == prepare.call_args.kwargs["as_of"] == cutoff
    assert prepare.call_args.args[0].starts_at == cutoff
    assert "2026-12-14 (America/Mexico_City)" in cli.send_telegram_message.call_args_list[0].args[0]
