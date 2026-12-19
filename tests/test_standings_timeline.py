"""Tests for the single-pass standings timeline and the DB form service.

Covers the fix for the pre-start bottleneck where every historical form game
triggered a full league standings recompute (one league-wide SQL per game).
The timeline must return exactly the same standings that per-cutoff
calculate_standings_bundle_at() calls would, while issuing a single league fetch.
"""

import importlib
import logging

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from modules.standings import calculator as se
from modules.standings.season_progress import SeasonProgress
from modules.competition.competitive_rules import EditionStandingsFormat, StandingsFormatResolution
from modules.alerts.matchup_streak_analysis.historical_form_service import (
    HistoricalFormService,
)
from modules.pillars.pillar_1_team_structure.module_7 import opponent_expectation_engine as m7
from tests.competition_fixtures import profile as fixture_profile

SEASON_ID = 90210
SEASON_START = datetime(2026, 4, 1, 19, 0, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def local_profiles(monkeypatch):
    """Resolve the fake calendar's local IDs without consulting the developer's database."""
    monkeypatch.setattr(se, "get_competition_profile_for_local_id", fixture_profile)
    service = importlib.import_module("modules.alerts.matchup_streak_analysis.historical_form_service")
    monkeypatch.setattr(service, "get_competition_profile", fixture_profile)


class _FakeDb:
    """In-memory stand-in for db_manager that mimics the SQL filters used."""

    def __init__(self, league_rows):
        self.league_rows = sorted(league_rows, key=lambda row: row.starts_at)
        self.execute_calls = []

    @contextmanager
    def get_session(self):
        yield _FakeSession(self)

    def rows_for(self, query_text, params):
        if "team_name" in params:
            team_name = params["team_name"]
            rows = [
                row
                for row in self.league_rows
                if team_name in (row.home_team, row.away_team)
            ]
            return sorted(rows, key=lambda row: row.starts_at, reverse=True)

        cutoff_dt = params["cutoff_dt"]
        return [row for row in self.league_rows if row.starts_at < cutoff_dt]


class _FakeSession:
    def __init__(self, db):
        self._db = db

    def execute(self, query, params):
        self._db.execute_calls.append((str(query), dict(params)))
        return _FakeResult(self._db.rows_for(str(query), params))

    def scalars(self, query, params):
        self._db.execute_calls.append((str(query), dict(params)))
        # The fixture lookup is exercised separately against a real SQLite calendar.
        return ()


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows

    def __iter__(self):
        return iter(self._rows)


def _make_row(event_id, days_offset, home, away, home_score, away_score, winner):
    return SimpleNamespace(
        event_id=event_id,
        starts_at=SEASON_START + timedelta(days=days_offset),
        home_team=home,
        away_team=away,
        home_score=home_score,
        away_score=away_score,
        winner=winner,
        result_subtype="REG",
        season_year=2026,
    )


def _make_league_rows():
    return [
        _make_row(1, 0, "Hawks", "Bulls", 3, 1, "1"),
        _make_row(2, 1, "Celtics", "Knicks", 2, 4, "2"),
        _make_row(3, 2, "Hawks", "Celtics", 1, 2, "2"),
        _make_row(4, 3, "Knicks", "Bulls", 5, 5, "X"),
        _make_row(5, 4, "Bulls", "Celtics", 2, 1, "1"),
        _make_row(6, 5, "Knicks", "Hawks", 0, 3, "2"),
        _make_row(7, 6, "Celtics", "Hawks", 4, 2, "1"),
        _make_row(8, 7, "Bulls", "Knicks", 1, 2, "2"),
    ]


def test_timeline_matches_per_cutoff_standings_with_single_fetch(monkeypatch):
    league_rows = _make_league_rows()
    fake_db = _FakeDb(league_rows)
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    cutoffs = [row.starts_at.timestamp() for row in league_rows]
    cutoffs.append((SEASON_START + timedelta(days=30)).timestamp())

    # Independent cutoff requests each issue one league fetch.
    per_cutoff_calculator = se.HistoricalStandingsCalculator()
    expected = {
        cutoff: per_cutoff_calculator.calculate_standings_bundle_at(SEASON_ID, cutoff, "Basketball", competition_id=174)["standings"]
        for cutoff in cutoffs
    }
    assert len(fake_db.execute_calls) == len(cutoffs)

    # Single-pass timeline: same standings, exactly one league fetch.
    fake_db.execute_calls.clear()
    timeline_calculator = se.HistoricalStandingsCalculator()
    progress = {}
    timeline = timeline_calculator.calculate_standings_timeline(
        SEASON_ID,
        cutoffs,
        "Basketball", competition_id=174, season_year=2026,
        progress_by_cutoff=progress,
    )

    assert len(fake_db.execute_calls) == 1
    assert set(timeline.keys()) == set(cutoffs)
    assert timeline[cutoffs[0]] == {}
    assert progress[cutoffs[0]][:2] == (0.0, None)
    for cutoff in cutoffs:
        assert timeline[cutoff] == expected[cutoff], (
            f"Timeline standings diverged at cutoff {cutoff}"
        )

    # Only the requested clubs are kept at a listed cutoff; the others keep the whole table.
    first, last = cutoffs[-2], cutoffs[-1]
    trimmed = timeline_calculator.calculate_standings_timeline(
        SEASON_ID, [first, last], competition_id=174, season_year=2026, teams_by_cutoff={first: {"Hawks"}},
    )
    assert trimmed == {first: {"Hawks": expected[first]["Hawks"]}, last: expected[last]}


@pytest.mark.parametrize("season_year,teams,expected", [
    (2025, 4, (0.25, None)),
    (2026, 3, (None, "INCOMPATIBLE_SEASON_FORMAT")),
])
def test_timeline_reports_incompatible_progress_for_a_different_edition(monkeypatch, season_year, teams, expected):
    fake_db = _FakeDb(_make_league_rows()[:2])
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    base = se.get_competition_profile_for_local_id(174)
    profile = replace(base, edition_standings_formats=(EditionStandingsFormat(season_year, "regular_season", teams, 4),))
    monkeypatch.setattr(se, "get_competition_profile_for_local_id", lambda *_: profile)
    cutoff = (SEASON_START + timedelta(days=3)).timestamp()
    progress = {}
    snapshot = se.HistoricalStandingsCalculator().calculate_standings_timeline(
        SEASON_ID, [cutoff], competition_id=174, season_year=season_year, progress_by_cutoff=progress,
    )[cutoff]
    assert len(snapshot) == 4
    assert progress[cutoff][:2] == expected
    assert len(fake_db.execute_calls) == 1


def _edition_profile(monkeypatch, *editions):
    """A 10-club reference edition (2026) and the declared formats of other editions and phases."""
    base = se.get_competition_profile_for_local_id(174)
    profile = replace(base, edition_standings_formats=(EditionStandingsFormat(2026, "regular_season", 10, 4), *editions))
    monkeypatch.setattr(se, "get_competition_profile_for_local_id", lambda *_: profile)
    return profile


@pytest.mark.parametrize("season_year,expected", [
    (2026, (0.10, None, "CONFIRMED", 10)),
    (2025, (0.25, None, "CONFIRMED", 4)),
    (2024, (None, "EDITION_PHASE_FORMAT_UNCONFIGURED", "UNKNOWN", None)),
])
def test_snapshot_and_timeline_progress_share_the_edition_format(monkeypatch, season_year, expected):
    # Two of four clubs' first games: 4 club-games of 16 in a 4-club edition, of 40 against the 2026 size.
    monkeypatch.setattr(se.db_manager, "get_session", _FakeDb(_make_league_rows()[:2]).get_session)
    _edition_profile(
        monkeypatch,
        EditionStandingsFormat(2025, "regular_season", 4, 4),
        # Another phase of the same edition never sizes the regular-season table.
        EditionStandingsFormat(2025, "championship_group", 2),
    )
    cutoff = (SEASON_START + timedelta(days=3)).timestamp()
    progress = {}
    calculator = se.HistoricalStandingsCalculator()
    snapshot = calculator.calculate_standings_timeline(
        SEASON_ID, [cutoff], competition_id=174, season_year=season_year, progress_by_cutoff=progress,
    )[cutoff]

    ratio, reason, status, teams = expected
    cut = progress[cutoff]
    assert (cut.ratio, cut.reason, cut.standings_format.status, cut.standings_format.number_of_teams) == expected
    assert {(row["season_completion_ratio"], row["standings_policy"]) for row in snapshot.values()} == {
        (ratio, "in_season"),
    }
    bundle = calculator.calculate_standings_bundle_at(
        SEASON_ID, cutoff, competition_id=174, season_year=season_year,
    )["standings"]
    assert bundle == snapshot


def test_timeline_failure_does_not_report_zero_progress(monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("standings unavailable")

    calculator = se.HistoricalStandingsCalculator()
    monkeypatch.setattr(calculator, "_fetch_match_records_before_cutoff", fail)
    cutoff = SEASON_START.timestamp()
    progress = {}
    assert calculator.calculate_standings_timeline(
        SEASON_ID, [cutoff], competition_id=174, progress_by_cutoff=progress,
    ) == {cutoff: {}}
    assert progress == {}


_ROUND_ROBIN_PAIRS = (
    ("Hawks", "Bulls"), ("Celtics", "Knicks"), ("Hawks", "Celtics"),
    ("Knicks", "Bulls"), ("Bulls", "Celtics"), ("Knicks", "Hawks"),
)


def _closing_threshold_rows():
    """20 matches among 4 clubs; matches 18 and 19 share one start, 17 played before it.

    With 4 clubs and 10 games per club (40 expected club-games), 16 matches are 80 %,
    17 matches are 85 %, 19 are 95 % and only all 20 complete the season.
    """
    start_days = (*range(18), 17, 18)
    rows = [
        _make_row(index + 1, start_days[index], *_ROUND_ROBIN_PAIRS[index % 6], 2, 1, "1")
        for index in range(20)
    ]
    return rows


def _patch_profile_size(monkeypatch, games_per_team):
    base = se.get_competition_profile_for_local_id(174)
    sized = replace(base, edition_standings_formats=(EditionStandingsFormat(2026, "regular_season", 4, games_per_team),))
    monkeypatch.setattr(se, "get_competition_profile_for_local_id", lambda *_: sized)


def test_timeline_selects_policy_per_cutoff_and_matches_individual_bundles(monkeypatch):
    rows = _closing_threshold_rows()
    fake_db = _FakeDb(rows)
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    _patch_profile_size(monkeypatch, 10)

    def day(offset):
        return (SEASON_START + timedelta(days=offset)).timestamp()

    # Cutoff semantics are ``starts_at < cutoff``: day 16 sees 16 matches (80 %), day 17 sees 17
    # (85 %), day 18 also sees the two matches that share day 17 (19, 95 %) and day 19 sees all 20.
    # Only the complete season uses the closing sequence.
    cutoffs = {day(16): ("in_season", 32 / 40), day(17): ("in_season", 34 / 40),
               day(18): ("in_season", 38 / 40), day(19): ("closing_projection", 40 / 40)}

    progress = {}
    timeline = se.HistoricalStandingsCalculator().calculate_standings_timeline(
        SEASON_ID, cutoffs, "Basketball", competition_id=174, progress_by_cutoff=progress,
    )
    assert len(fake_db.execute_calls) == 1
    for cutoff, (policy, ratio) in cutoffs.items():
        assert {row["standings_policy"] for row in timeline[cutoff].values()} == {policy}
        assert {row["season_completion_ratio"] for row in timeline[cutoff].values()} == {ratio}
        assert (progress[cutoff].ratio, progress[cutoff].standings_policy) == (ratio, policy)

    fake_db.execute_calls.clear()
    individual = se.HistoricalStandingsCalculator()
    for cutoff in cutoffs:
        assert individual.calculate_standings_bundle_at(SEASON_ID, cutoff, "Basketball", competition_id=174)["standings"] == timeline[cutoff]


def test_unknown_calendar_keeps_in_season_policy_without_ratio(monkeypatch):
    fake_db = _FakeDb(_closing_threshold_rows())
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    _patch_profile_size(monkeypatch, None)

    cutoff = (SEASON_START + timedelta(days=18)).timestamp()
    progress = {}
    standings = se.HistoricalStandingsCalculator().calculate_standings_timeline(
        SEASON_ID, [cutoff], "Basketball", competition_id=174, season_year=2026,
        progress_by_cutoff=progress,
    )[cutoff]

    assert {row["standings_policy"] for row in standings.values()} == {"in_season"}
    assert {row["season_completion_ratio"] for row in standings.values()} == {None}
    assert progress[cutoff][:2] == (None, "SEASON_FORMAT_UNCONFIGURED")


def test_timeline_empty_cutoffs_skips_db(monkeypatch):
    fake_db = _FakeDb(_make_league_rows())
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    calculator = se.HistoricalStandingsCalculator()
    assert calculator.calculate_standings_timeline(SEASON_ID, [], "Basketball", competition_id=174) == {}
    assert fake_db.execute_calls == []


def test_timeline_returns_empty_standings_per_cutoff_on_error(monkeypatch):
    @contextmanager
    def _broken_session():
        raise RuntimeError("db down")
        yield

    monkeypatch.setattr(se.db_manager, "get_session", _broken_session)

    calculator = se.HistoricalStandingsCalculator()
    cutoffs = [SEASON_START.timestamp(), (SEASON_START + timedelta(days=1)).timestamp()]
    timeline = calculator.calculate_standings_timeline(SEASON_ID, cutoffs, "Basketball", competition_id=174)

    assert timeline == {cutoff: {} for cutoff in cutoffs}


def test_get_team_form_from_db_uses_constant_league_fetches(monkeypatch):
    league_rows = _make_league_rows()
    fake_db = _FakeDb(league_rows)
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    service = HistoricalFormService(
        standings_calculator_instance=se.HistoricalStandingsCalculator()
    )
    results, win_streak = service.get_team_form_from_db(
        team_name="Hawks",
        season_id=SEASON_ID,
        sport="Basketball",
        competition_id=174,
        season_year=2026,
        send_debug_standings=False,
    )

    # One team-games query, one league-wide timeline fetch and one batched debut lookup.
    assert len(fake_db.execute_calls) == 3
    assert fake_db.execute_calls[-1][1]["event_ids"] == [1]

    hawks_games = [
        row for row in league_rows if "Hawks" in (row.home_team, row.away_team)
    ]
    assert len(results) == len(hawks_games)

    # Most recent first; the Hawks lost their last game (event 7) after
    # winning event 6, so the current streak is 0.
    assert [r["event_id"] for r in results] == [7, 6, 3, 1]
    assert win_streak == 0
    assert results[-1]["season_completion_ratio"] == 0.0

    # Rankings must match a per-cutoff standings computation.
    reference = se.HistoricalStandingsCalculator()
    fake_db.execute_calls.clear()
    for result in results:
        cutoff = float(result["startTimestamp"])
        standings = reference.calculate_standings_bundle_at(SEASON_ID, cutoff, "Basketball", competition_id=174)["standings"]
        expected_own = (standings.get("Hawks") or {}).get("rank")
        expected_opp = (standings.get(result["opponent_name"]) or {}).get("rank")
        assert result["own_ranking"] == expected_own
        assert result["opponent_ranking"] == expected_opp
        assert result["team_standing"]["standings_method"] == "CBA"
        assert result["standings_as_of_timestamp"] == cutoff


def test_current_standings_debug_preserves_season_year_scope(monkeypatch):
    form_service = importlib.import_module(
        "modules.alerts.matchup_streak_analysis.historical_form_service"
    )
    fake_db = _FakeDb(_make_league_rows())
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    monkeypatch.setenv("PERSONAL_CHAT_ID", "test-chat")
    messages = []
    monkeypatch.setattr(
        form_service, "send_telegram_message",
        lambda message, chat_id: messages.append((message, chat_id)),
    )
    service = HistoricalFormService(
        standings_calculator_instance=se.HistoricalStandingsCalculator()
    )
    service.get_team_form_from_db(
        team_name="Hawks",
        season_id=SEASON_ID,
        season_year=2026,
        sport="Basketball",
        competition_id=174,
        current_event_timestamp=(SEASON_START + timedelta(days=9)).timestamp(),
        send_debug_standings=True,
    )

    assert len(messages) == 1
    assert messages[0][1] == "test-chat"
    # Telegram reuses the timeline. The form, timeline and debut lookup use the same edition.
    assert len(fake_db.execute_calls) == 3
    for query, params in fake_db.execute_calls[:2]:
        assert params["season_year"] == 2026
        assert "season_year = :season_year" in query
        assert "season_id" not in params
    query, params = fake_db.execute_calls[-1]
    assert "WHERE year = :season_year" in query
    assert params["season_year"] == 2026


def test_unresolved_historical_rank_stays_missing_and_aborts_m7(caplog):
    row = _make_row(21139, 9, "Villarreal", "Valencia", 2, 0, "1")
    cutoff = row.starts_at.timestamp()
    result = HistoricalFormService._build_form_result(
        row,
        "Villarreal",
        {cutoff: {"Valencia": {
            "rank": None,
            "ranking_status": "UNRESOLVED",
            "ranking_reason": "MISSING_DISCIPLINARY_RECORD",
        }}},
        "LALIGA",
    )
    assert result["opponent_ranking"] is None
    assert result["opponent_standing"]["ranking_reason"] == "MISSING_DISCIPLINARY_RECORD"

    result["opponent_current_rank"] = 12
    result["opponent_final_real_ranking"] = 12
    analysis = SimpleNamespace(
        home_team_results=[result], away_team_results=[],
    )
    event = SimpleNamespace(
        event_id=21080, participants_label="Villarreal vs Sevilla",
        home_team_name="Villarreal", away_team_name="Sevilla",
    )
    competition = SimpleNamespace(competitive_rules=None, current_season_format=None)
    with caplog.at_level(logging.ERROR), pytest.raises(ValueError, match="M7 aborted: missing historical opponent rank"):
        m7.calculate_m7_opponent_expectation_engine(analysis, event, competition)
    assert "event_id=21139" in caplog.text
    assert "MISSING_DISCIPLINARY_RECORD" in caplog.text


def test_m7_requires_a_rank_from_the_same_game_cutoff():
    game = {
        "startTimestamp": 200.0,
        "standings_as_of_timestamp": 200.0,
        "opponent_standing": {"league_position": 14, "ranking_status": "RESOLVED"},
        "opponent_ranking": 12,
        "opponent_current_rank": 12,
    }
    assert m7._extract_opponent_rank(game) == (14, "game.opponent_standing.league_position")
    game["standings_as_of_timestamp"] = 300.0
    assert m7._extract_opponent_rank(game) == (None, None)


def test_m7_uses_global_rank_when_conference_has_unresolved_tie():
    game = {
        "startTimestamp": 200,
        "standings_as_of_timestamp": 200,
        "opponent_standing": {"ranking_status": "UNRESOLVED", "league_position": 14,
                              "league_ranking_status": "RESOLVED", "league_ranking_reason": None},
    }
    assert m7._extract_opponent_rank(game) == (14, "game.opponent_standing.league_position")


def test_m7_uses_each_historical_edition_and_phase_instead_of_candidate_size():
    base = se.get_competition_profile_for_local_id(174)
    rules = replace(base, edition_standings_formats=(
        EditionStandingsFormat(2025, "regular_season", 11, 20),
        EditionStandingsFormat(2025, "championship_group", 6),
        EditionStandingsFormat(2026, "regular_season", 10, 46),
    ))
    cutoff = SEASON_START.timestamp()
    template = {"startTimestamp": cutoff, "standings_as_of_timestamp": cutoff,
                "team_score": 110, "opponent_score": 100, "season_completion_ratio": 0.30}
    histories = []
    for event_id, year, phase, rank in ((1, 2025, "regular_season", 11), (2, 2025, "championship_group", 2),
                                       (3, 2026, "regular_season", 2)):
        fmt = rules.resolve_standings_format(year, phase, observed_teams=4)
        histories.append(dict(template, event_id=event_id, opponent_standing={"league_position": rank},
                              historical_standings_format=asdict(fmt)))
    identity = SimpleNamespace(event_id=4, participants_label="A vs B", home_team_name="A", away_team_name="B",
                               season_year=2026, round="regular_season", starts_at=SEASON_START)
    analysis = SimpleNamespace(home_team_results=histories, away_team_results=histories)
    candidate = rules.resolve_standings_format(2026, "regular_season")
    result = m7.calculate_m7_opponent_expectation_engine(
        analysis, identity, SimpleNamespace(competitive_rules=rules, current_season_format=candidate),
    )
    # The candidate's size is only reported: it never sizes the historical tables.
    assert result.raw["candidate_standings_format"] == asdict(candidate)
    assert candidate.number_of_teams == 10
    assert [row["max_rank"] for row in result.raw["home"]["series"]] == [11, 6, 10]
    assert [row["opp_strength"] for row in result.raw["home"]["series"]] == pytest.approx([0, 4/5, 8/9])

    assert rules.resolve_standings_format(2026, "championship_group").status == "UNKNOWN"


def test_m7_reports_unusable_edition_size_without_falling_back_to_candidate():
    template = {"startTimestamp": 200, "standings_as_of_timestamp": 200, "team_score": 100, "opponent_score": 90,
                "opponent_standing": {"league_position": 2, "season_completion_ratio": 0.02},
                "season_completion_ratio": None}
    games = [dict(template, event_id=event_id, historical_standings_format={"status": status, "number_of_teams": 10})
             for event_id, status in ((1, "UNKNOWN"), (2, "INCOMPATIBLE"))]
    valid, skipped = m7._build_team_context_series(games, "Home")
    assert valid == []
    assert [(g["event_id"], g["reason"]) for g in skipped] == [
        (1, "HISTORICAL_STANDINGS_SIZE_UNKNOWN"), (2, "HISTORICAL_STANDINGS_SIZE_INCOMPATIBLE"),
    ]


def test_m7_filters_historical_games_at_the_configured_league_progress(monkeypatch):
    monkeypatch.setattr(m7, "_MIN_HISTORICAL_SEASON_COMPLETION_RATIO", 0.10)
    row = _make_row(312464, 2, "Cleveland", "Kansas City", 5, 2, "1")
    cutoff = row.starts_at.timestamp()
    mlb = StandingsFormatResolution(2026, "regular_season", "CONFIRMED", 30, 162)
    game = HistoricalFormService._build_form_result(
        row, "Cleveland", {cutoff: {"Cleveland": {}, "Kansas City": {"league_position": 14}}}, "MLB",
        SeasonProgress(0.099, None, mlb),
    )
    assert game["historical_standings_format"]["number_of_teams"] == 30
    valid, (skipped,) = m7._build_team_context_series([game], "Cleveland")
    assert valid == []
    assert skipped["reason"] == "BELOW_MINIMUM_HISTORICAL_SEASON_COMPLETION"
    assert skipped["event_id"] == row.event_id
    assert skipped["season_completion_ratio"] == 0.099
    assert skipped["minimum_season_completion_ratio"] == 0.10

    # Both participants can be absent even though a league snapshot is available.
    without_participants = HistoricalFormService._build_form_result(
        row, "Cleveland", {cutoff: {"Detroit": {}}}, "MLB", SeasonProgress(0.004, None, mlb),
    )
    assert without_participants["opponent_ranking"] is None
    valid, (skipped,) = m7._build_team_context_series([without_participants], "Cleveland")
    assert valid == []
    assert skipped["reason"] == "BELOW_MINIMUM_HISTORICAL_SEASON_COMPLETION"
    assert skipped["season_completion_ratio"] == 0.004

    # A low ratio from the wrong cutoff cannot justify skipping the game.
    with pytest.raises(ValueError, match="M7 aborted"):
        m7._build_team_context_series([dict(game, standings_as_of_timestamp=cutoff + 60)], "Cleveland")

    at_threshold = dict(game, season_completion_ratio=0.10, team_standing={},
                        opponent_standing={"league_position": 14})
    unknown_progress = dict(at_threshold, season_completion_ratio=None, opponent_standing={"league_position": 14},
                            season_completion_reason="INCOMPATIBLE_SEASON_FORMAT")
    valid, skipped = m7._build_team_context_series([at_threshold, unknown_progress], "Cleveland")
    assert len(valid) == 2
    assert skipped == []
    assert [(g["event_id"], g["season_completion_ratio"], g["season_completion_status"],
             g["season_completion_reason"]) for g in valid] == [
        (row.event_id, 0.10, "KNOWN", None),
        (row.event_id, None, "UNKNOWN", "INCOMPATIBLE_SEASON_FORMAT"),
    ]
    aggregate = m7._aggregate_team_context(valid)
    assert aggregate["games_valid_known_progress"] == aggregate["games_valid_unknown_progress"] == 1

    analysis = SimpleNamespace(home_team_results=[at_threshold], away_team_results=[at_threshold])
    identity = SimpleNamespace(event_id=314805, participants_label="Cleveland vs. Kansas City",
                               home_team_name="Cleveland", away_team_name="Kansas City")
    competition = SimpleNamespace(competitive_rules=None, current_season_format=None)
    result = m7.calculate_m7_opponent_expectation_engine(analysis, identity, competition)
    assert result.raw["home"]["aggregate"]["games_valid"] == 1
    assert result.raw["away"]["aggregate"]["games_valid"] == 1
    assert result.raw["m7_status"] == "INSUFFICIENT_DATA"

    monkeypatch.setattr(m7, "_MIN_HISTORICAL_SEASON_COMPLETION_RATIO", 0.0)
    valid, skipped = m7._build_team_context_series([game], "Cleveland")
    assert len(valid) == 1
    assert skipped == []


def test_form_confirms_opponent_opener_and_m7_preserves_other_missing_rank_errors(monkeypatch):
    opener = _make_row(35676, 2, "Warriors", "Nuggets", 137, 131, "1")
    missing = _make_row(35677, 4, "Pacers", "Warriors", 120, 126, "2")
    unknown_cut = _make_row(35678, 6, "Warriors", "Bulls", 102, 101, "1")
    warriors_standing = {"Warriors": {"league_position": 2}}
    timeline = {
        opener.starts_at.timestamp(): {},
        missing.starts_at.timestamp(): warriors_standing,
        unknown_cut.starts_at.timestamp(): {},
    }
    calculator = SimpleNamespace(calculate_standings_timeline=lambda *_args, **_kwargs: timeline)
    service = HistoricalFormService(standings_calculator_instance=calculator)
    monkeypatch.setattr(service, "_fetch_team_game_rows", lambda *_args, **_kwargs: [unknown_cut, missing, opener])

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE seasons (id INT, year INT)")
        conn.exec_driver_sql("INSERT INTO seasons VALUES (1, 2025), (2, 2026), (3, 2026)")
        conn.exec_driver_sql("CREATE TABLE participants (participant_id INT, name TEXT)")
        conn.exec_driver_sql("INSERT INTO participants VALUES (1, 'Warriors'), (2, 'Nuggets'), (3, 'Pacers'), (4, 'Bulls')")
        conn.exec_driver_sql("""CREATE TABLE events (id INT, season_id INT, competition_id INT, round TEXT,
                             starts_at INT, home_participant_id INT, away_participant_id INT)""")
        # The Pacers and Bulls had earlier regular-season fixtures without results.
        # A previous year's game and a game in another phase leave Denver's opener intact.
        conn.exec_driver_sql("""INSERT INTO events VALUES
            (35676, 2, 174, 'regular_season', 2, 1, 2), (35677, 2, 174, 'regular_season', 4, 3, 1),
            (35678, 2, 174, 'regular_season', 6, 1, 4), (90, 1, 174, 'regular_season', 0, 2, 4),
            (91, 2, 174, 'playoffs', 1, 2, 4), (92, 3, 174, 'regular_season', 1, 3, 4)""")

    monkeypatch.setattr(se.db_manager, "get_session", lambda: Session(engine))
    form_service = importlib.import_module("modules.alerts.matchup_streak_analysis.historical_form_service")
    monkeypatch.setattr(form_service, "get_competition_profile", lambda *_: SimpleNamespace(
        standings=SimpleNamespace(name="NBA"), grouping_method=None,
    ))
    results, _ = service.get_team_form_from_db("Warriors", 2, "Basketball", competition_id=174,
                                               season_year=2026, send_debug_standings=False)
    games = {result["event_id"]: result for result in results}
    first = games[35676]
    assert first["opponent_ranking"] is None
    assert first["opponent_standing"]["league_ranking_reason"] == "OPPONENT_SEASON_OPENER"
    valid, skipped = m7._build_team_context_series([first], "Warriors")
    assert valid == []
    assert [(game["event_id"], game["reason"]) for game in skipped] == [(35676, "OPPONENT_SEASON_OPENER")]
    valid, (skipped,) = m7._build_team_context_series([dict(first, season_completion_ratio=0.0)], "Warriors")
    assert valid == []
    assert skipped["reason"] == "BELOW_MINIMUM_HISTORICAL_SEASON_COMPLETION"
    assert skipped["season_completion_ratio"] == 0.0
    assert skipped["opponent_season_opener"] is True

    for unexplained in (games[35677], games[35678]):
        assert "league_ranking_reason" not in unexplained["opponent_standing"]
        with pytest.raises(ValueError, match="NO_VALID_HISTORICAL_RANK"):
            m7._build_team_context_series([unexplained], "Warriors")
    with pytest.raises(ValueError, match="M7 aborted"):
        m7._build_team_context_series([dict(first, standings_as_of_timestamp=0)], "Warriors")


def test_m7_skips_confirmed_global_tie_and_returns_insufficient_data_with_short_sample():
    row = _make_row(312464, 2, "Cleveland", "Kansas City", 5, 2, "1")
    cutoff = row.starts_at.timestamp()
    reason = "UNIMPLEMENTED_MLB_FIVE_PLUS_TEAM_PROCEDURE"
    game = HistoricalFormService._build_form_result(
        row, "Cleveland", {cutoff: {"Kansas City": {
            "rank": 4, "ranking_status": "SHARED_POSITION", "league_position": None,
            "league_ranking_status": "UNRESOLVED", "league_ranking_reason": reason,
        }}}, "MLB",
    )
    analysis = SimpleNamespace(home_team_results=[game], away_team_results=[])
    identity = SimpleNamespace(event_id=314805, participants_label="Cleveland vs. Detroit",
                               home_team_name="Cleveland", away_team_name="Detroit")
    competition = SimpleNamespace(competitive_rules=None, current_season_format=None)

    result = m7.calculate_m7_opponent_expectation_engine(analysis, identity, competition)
    assert result.raw["m7_status"] == "INSUFFICIENT_DATA"
    assert result.value == 0
    skipped, = result.raw["home"]["skipped_games"]
    assert skipped["reason"] == reason
    assert skipped["event_id"] == 312464
    assert skipped["opponent_name"] == "Kansas City"
    assert skipped["game_timestamp"] == cutoff

    game["standings_as_of_timestamp"] = cutoff + 60
    with pytest.raises(ValueError, match="M7 aborted: missing historical opponent rank"):
        m7.calculate_m7_opponent_expectation_engine(analysis, identity, competition)


def test_pre_start_progress_reads_the_candidate_edition_format(monkeypatch):
    cutoff = SEASON_START + timedelta(days=1, hours=1)
    first, second = _make_league_rows()[:2]
    for row in (first, second):
        row.sport = "Basketball"
        row.finished_at = None
    profile = replace(_edition_profile(monkeypatch, EditionStandingsFormat(2025, "regular_season", 4, 6)),
                      regular_season_cancellations=((2025, SEASON_START.isoformat(), 2),))
    fake_db = _FakeDb([first, second])
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    progress = se.read_season_progress(profile=profile, season_year=2025, competition_id=174, cutoff=cutoff)
    # The edition's four clubs and six games, never the ten-club reference edition.
    assert progress.ratio == pytest.approx(2 / (4 * 6 - 4))
    assert progress.standings_format.number_of_teams == 4
    unknown = se.read_season_progress(profile=profile, season_year=2024, competition_id=174, cutoff=cutoff)
    assert (unknown.ratio, unknown.reason) == (None, "EDITION_PHASE_FORMAT_UNCONFIGURED")
    assert len(fake_db.execute_calls) == 2
    query, params = fake_db.execute_calls[0]
    assert "v.round = 'regular_season'" in query
    assert params == {"season_year": 2025, "competition_id": 174, "cutoff_dt": cutoff}


def test_get_team_form_from_db_filters_exclude_and_future_events(monkeypatch):
    league_rows = _make_league_rows()
    fake_db = _FakeDb(league_rows)
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    service = HistoricalFormService(
        standings_calculator_instance=se.HistoricalStandingsCalculator()
    )
    cutoff_ts = (SEASON_START + timedelta(days=6)).timestamp()  # excludes event 7
    results, _ = service.get_team_form_from_db(
        team_name="Hawks",
        season_id=SEASON_ID,
        sport="Basketball",
        competition_id=174,
        exclude_event_id=3,
        current_event_timestamp=cutoff_ts,
        send_debug_standings=False,
    )

    assert [r["event_id"] for r in results] == [6, 1]


@pytest.mark.parametrize("debug_mode", [False, True])
def test_matchup_orchestrator_passes_competition_and_debug_to_standings(monkeypatch, caplog, debug_mode):
    runner = importlib.import_module("modules.alerts.matchup_streak_analysis.run_matchup_streak_analysis")
    fake_db = _FakeDb(_make_league_rows())
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)
    monkeypatch.setattr(runner, "standings_calculator", se.HistoricalStandingsCalculator())
    with caplog.at_level(logging.INFO, logger=se.__name__):
        for _ in range(2):  # Both a fresh calculation and a cache hit respect debug_mode.
            competition = SimpleNamespace(competition_id=174)
            result = runner.build_matchup_streak_context(
                event_id=99, event_custom_id="test", event_start_time=SEASON_START + timedelta(days=9),
                sport="Basketball", discovery_source="test", source_unique_tournament_id=1562,
                source_tournament_id=None, competition_name="CBA", competition_slug="cba",
                season_id=SEASON_ID, season_name="2026", season_year=2026,
                participants="Hawks vs Bulls", home_team_name="Hawks", away_team_name="Bulls",
                matchup_events=[], minutes_until_start=5,
                competition_context=competition, debug_mode=debug_mode,
            )
            assert result is not None
            # The table and its cutoff live in the competition context, not in the streak.
            assert competition.current_standings["Hawks"]["games_played"] == 4
            assert competition.current_standings_cutoff == SEASON_START + timedelta(days=9)
            assert not hasattr(result, "current_standings")
    standings_logs = [r for r in caplog.records if r.name == se.__name__ and "STANDINGS:" in r.message]
    assert len(standings_logs) == (2 if debug_mode else 0)
    assert len(fake_db.execute_calls) == 1
    assert fake_db.execute_calls[0][1]["competition_id"] == 174
    assert fake_db.execute_calls[0][1]["season_year"] == 2026
