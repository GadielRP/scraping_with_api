"""A standings cutoff sees only the results that were final at it, not every match that had kicked off.

Reported case: Chelsea v Tottenham kicks off at 19:15 and Manchester City v Bournemouth, which began at
18:30, was still being played. Its stored final score must not enter the table at 19:15.
"""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from modules.standings import calculator as se
from modules.competition import competition_ids
from modules.competition.competitive_rules import EditionStandingsFormat
from modules.standings.telegram_report import format_completion_ratio, format_season_standings_title, format_standings_table_for_telegram
from tests.test_standings_timeline import SEASON_ID, _FakeDb

CUTOFF = datetime(2026, 5, 19, 19, 15, tzinfo=timezone.utc)
COMPETITION_ID = 174


def _row(event_id, home, away, starts_at, finished_at=None, scores=(1, 0), sport="Basketball"):
    home_score, away_score = scores
    return SimpleNamespace(
        event_id=event_id, starts_at=starts_at, home_team=home, away_team=away,
        home_score=home_score, away_score=away_score, sport=sport, finished_at=finished_at,
        winner="1" if home_score > away_score else "2" if home_score < away_score else "X",
        result_subtype="REG",
    )


def _calculator(monkeypatch, rows):
    fake_db = _FakeDb(rows)
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    return se.HistoricalStandingsCalculator()


def _games(standings):
    return {team: row["games_played"] for team, row in standings.items()}


def _standings_at(monkeypatch, rows, cutoff):
    return _calculator(monkeypatch, rows).calculate_standings_bundle_at(
        SEASON_ID, cutoff.timestamp(), "Basketball", competition_id=COMPETITION_ID,
    )["standings"]


@pytest.fixture
def finished_long_ago():
    return _row(1, "Hawks", "Bulls", CUTOFF - timedelta(days=7))


def test_match_in_play_at_the_cutoff_is_not_counted_without_a_recorded_end(monkeypatch, finished_long_ago):
    in_play = _row(2, "Celtics", "Knicks", CUTOFF - timedelta(minutes=45), scores=(2, 4))

    standings = _standings_at(monkeypatch, [finished_long_ago, in_play], CUTOFF)

    assert _games(standings) == {"Hawks": 1, "Bulls": 1}


def test_match_in_play_at_the_cutoff_is_not_counted_when_it_ended_afterwards(monkeypatch, finished_long_ago):
    in_play = _row(2, "Celtics", "Knicks", CUTOFF - timedelta(minutes=45),
                   finished_at=CUTOFF + timedelta(minutes=80), scores=(2, 4))

    assert _games(_standings_at(monkeypatch, [finished_long_ago, in_play], CUTOFF)) == {"Hawks": 1, "Bulls": 1}
    assert _games(_standings_at(monkeypatch, [finished_long_ago, in_play], CUTOFF + timedelta(hours=2))) == {
        "Hawks": 1, "Bulls": 1, "Celtics": 1, "Knicks": 1,
    }


def test_match_that_ended_before_the_cutoff_is_counted_even_if_it_started_minutes_before(monkeypatch, finished_long_ago):
    ended = _row(2, "Celtics", "Knicks", CUTOFF - timedelta(minutes=45),
                 finished_at=CUTOFF - timedelta(minutes=5), scores=(2, 4))

    assert _games(_standings_at(monkeypatch, [finished_long_ago, ended], CUTOFF))["Celtics"] == 1


def test_without_a_recorded_end_the_match_counts_once_its_sport_window_has_passed(monkeypatch, finished_long_ago):
    unknown_end = _row(2, "Celtics", "Knicks", CUTOFF - timedelta(minutes=45), scores=(2, 4))

    # Basketball allows 3.5 hours after kickoff.
    assert "Celtics" not in _standings_at(monkeypatch, [finished_long_ago, unknown_end], CUTOFF + timedelta(hours=2))
    assert "Celtics" in _standings_at(monkeypatch, [finished_long_ago, unknown_end], CUTOFF + timedelta(hours=3))


def test_results_join_in_availability_order_not_kickoff_order(monkeypatch):
    # The earlier kickoff is the one that ends later.
    long_game = _row(1, "Celtics", "Knicks", CUTOFF - timedelta(minutes=60),
                     finished_at=CUTOFF + timedelta(minutes=60), scores=(2, 4))
    short_game = _row(2, "Hawks", "Bulls", CUTOFF - timedelta(minutes=20),
                      finished_at=CUTOFF - timedelta(minutes=5))
    rows = [long_game, short_game]
    cutoffs = [CUTOFF, CUTOFF + timedelta(hours=2)]

    timeline = _calculator(monkeypatch, rows).calculate_standings_timeline(
        SEASON_ID, [cutoff.timestamp() for cutoff in cutoffs], competition_id=COMPETITION_ID,
    )

    assert _games(timeline[cutoffs[0].timestamp()]) == {"Hawks": 1, "Bulls": 1}
    assert _games(timeline[cutoffs[1].timestamp()]) == {"Hawks": 1, "Bulls": 1, "Celtics": 1, "Knicks": 1}
    for cutoff in cutoffs:
        assert timeline[cutoff.timestamp()] == _standings_at(monkeypatch, rows, cutoff)


def test_records_exposed_to_consumers_do_not_leak_the_availability_instant(monkeypatch, finished_long_ago):
    bundle = _calculator(monkeypatch, [finished_long_ago]).calculate_standings_bundle_at(
        SEASON_ID, CUTOFF.timestamp(), "Basketball", competition_id=COMPETITION_ID,
    )

    assert bundle["league_totals_context"]["cutoff_rule"] == "available_at < cutoff_dt"
    assert all("available_at" not in record for record in bundle["match_records"])


def test_nba_standings_report_tracks_season_ids_of_counted_results(monkeypatch):
    regular_game = _row(1, "Boston Celtics", "New York Knicks", CUTOFF - timedelta(days=7))
    regular_game.season_id = 100772
    cup_game = _row(2, "New York Knicks", "Boston Celtics", CUTOFF - timedelta(days=2))
    cup_game.season_id = 106877
    in_play = _row(3, "New York Knicks", "Boston Celtics", CUTOFF - timedelta(minutes=10))
    in_play.season_id = 123456
    db = _FakeDb([regular_game, cup_game, in_play])
    monkeypatch.setattr(se.db_manager, "get_session", db.get_session)

    bundle = se.HistoricalStandingsCalculator().calculate_standings_bundle_at(
        None, CUTOFF.timestamp(), competition_id=176, season_year=2026,
    )

    [(query, params)] = db.execute_calls
    assert "v.round = 'regular_season'" in query
    assert "v.competition_id = :competition_id" in query
    assert "v.season_year = :season_year" in query
    assert params == {"cutoff_dt": CUTOFF, "competition_id": 176, "season_year": 2026}
    assert [record["event_id"] for record in bundle["match_records"]] == [1, 2]
    assert bundle["season_ids"] == (100772, 106877)
    title = format_season_standings_title("NBA", 2026, bundle["season_ids"])
    assert "NBA | year=2026 | season_ids=100772, 106877" in format_standings_table_for_telegram(
        bundle["standings"], title,
    )


def test_mlb_counts_an_official_cancellation_only_when_known_and_in_its_season():
    profile = replace(se.get_competition_profile(competition_ids.MLB), number_of_teams=2, total_regular_season_games=2)
    home, away = "New York Yankees", "Baltimore Orioles"
    stats = {team: se._create_team_stats("AL") for team in (home, away)}
    se._apply_game_result(stats, home, away, 3, 0, "1")
    game = {"home_team": home, "away_team": away, "home_score": 3, "away_score": 0, "season_year": 2026}
    effective = datetime(2026, 9, 27, 22, 11, tzinfo=timezone.utc)

    def snapshot(season_year, as_of):
        progress = se._cut_progress(profile, season_year, as_of, stats)
        return se._finalize_standings_snapshot(stats, profile, [dict(game, season_year=season_year)], progress)

    before = snapshot(2026, effective - timedelta(seconds=1))
    after = snapshot(2026, effective)
    other = snapshot(2025, effective)

    assert before[home]["standings_policy"] == other[home]["standings_policy"] == "in_season"
    assert after[home]["season_completion_ratio"] == 1.0
    assert after[home]["standings_policy"] == "closing_projection"
    assert format_completion_ratio(2429 / 2430) == "99.96%"


def test_completion_uses_the_length_of_the_season_edition():
    profile = replace(se.get_competition_profile(competition_ids.NHL), number_of_teams=2, total_regular_season_games=2,
                      edition_standings_formats=(EditionStandingsFormat(2025, "regular_season", 2, 1,
                                                                        "2025-07-17T00:00:00+00:00", "calendar"),))
    home, away = "Boston Bruins", "Buffalo Sabres"
    stats = {team: se._create_team_stats("Eastern") for team in (home, away)}
    se._apply_game_result(stats, home, away, 3, 2, "1", "OT")
    game = {"home_team": home, "away_team": away, "home_score": 3, "away_score": 2}
    as_of = datetime(2027, 1, 1, tzinfo=timezone.utc)

    previous, current = (
        se._finalize_standings_snapshot(stats, profile, [dict(game, season_year=year)],
                                        se._cut_progress(profile, year, as_of, stats))
        for year in (2025, 2026)
    )

    assert (previous[home]["season_completion_ratio"], previous[home]["standings_policy"]) == (1.0, "closing_projection")
    assert current[home]["season_completion_ratio"] == 0.5
    assert previous[away]["points"] == 1  # Overtime loss.
    assert format_completion_ratio(1.0) == "100.0%"
