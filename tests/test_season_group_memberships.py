"""Shared and separate provider season IDs must yield independent competition draws."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from sqlalchemy import select

from infrastructure.persistence.database import DatabaseManager
from infrastructure.persistence.models import Competition, Event, Participant, Season, SeasonGroupMembership
from modules.competition import competition_ids as ids
from modules.competition.berth_allocation_engine.phase_standings import allocate_phase_berths_from_standings
from modules.competition.competition_profiles import get_competition_profile
from modules.competition.competition_group_memberships import SeasonGroups, validate_season_groups
from modules.competition.qualification_rules import build_qualification_rules
from modules.standings import calculator, group_sync
from shared.execution_context import WorkDeferred


def _table(tournament, name, participants, family=155):
    return {
        "name": name, "type": "total",
        "tournament": {"id": tournament, "uniqueTournament": {"id": family}, "isGroup": False},
        "rows": [{"team": {"id": team, "name": "ignored alias"}} for team in participants],
    }


@pytest.fixture
def database(monkeypatch):
    db = DatabaseManager("sqlite://")
    for model in (Competition, Season, Participant, Event, SeasonGroupMembership):
        model.__table__.create(db.engine)
    monkeypatch.setattr(group_sync, "db_manager", db)
    with db.get_session() as session:
        session.add_all([Season(id=70268, year=2025), Season(id=87913, year=2026)])
        for team in range(1, 31):
            session.add(Participant(participant_id=100 + team, source="sofascore",
                                    source_participant_id=team, name=f"Club {team}"))
        for local_id, tournament in ((9, 143625), (15, 156467)):
            session.add(Competition(competition_id=local_id, source="sofascore", source_tournament_id=tournament,
                                    source_unique_tournament_id=155, canonical_name="LPF", display_name="LPF"))
        for number, (competition, season) in enumerate(((9, 70268), (9, 87913), (15, 87913)), 1):
            session.add(Event(id=number, competition_id=competition, season_id=season, round="regular_season",
                              starts_at=datetime(2026, 1, 1, tzinfo=timezone.utc), slug="game", sport="Football",
                              competition="LPF", home_team="Club 1", away_team="Club 16",
                              home_participant_id=101, away_participant_id=116))
    yield db
    db.engine.dispose()


def _draws(db):
    with db.get_session() as session:
        return {(row.competition_id, row.season_id, row.participant_id): row.group_name
                for row in session.scalars(select(SeasonGroupMembership))}


def test_draws_are_keyed_by_competition_season_and_participant(database):
    first, second = range(1, 16), range(16, 31)
    client = Mock()
    client.get_standings_response.return_value = [
        _table(143625, "Primera LPF 2025, Apertura, Grupo A", first),
        _table(143625, "Primera LPF 2025, Apertura, Grupo B", second),
    ]
    group_sync.sync_pending_groups(client, 155, 70268)
    client.get_standings_response.assert_called_once_with(70268, 155)
    client.get_standings_response.reset_mock()
    # Deliberately different draws even though the real 2026 phases share their clubs.
    client.get_standings_response.return_value = [
        _table(156467, "Primera LPF 2026, Clausura, Group A", first),
        _table(143625, "Apertura, Group B", first),
        _table(143625, "Anual 2026", range(1, 31)),
        _table(156467, "Group B", second),
        _table(143625, "Apertura, Group A", second),
        _table(143625, "Promedios 2026", range(1, 31)),
    ]
    # Backfill skips the published 2025 draw and fetches both 2026 phases together.
    assert group_sync.sync_all_pending_groups(client.get_standings_response, apply=False)
    assert len(_draws(database)) == 30
    client.get_standings_response.reset_mock()
    assert group_sync.sync_all_pending_groups(client.get_standings_response, apply=True)
    assert group_sync.sync_all_pending_groups(client.get_standings_response, apply=True)
    group_sync.sync_pending_groups(client, 155, 87913)
    client.get_standings_response.assert_called_once_with(87913, 155)
    saved = _draws(database)
    assert len(saved) == 90
    assert saved[9, 70268, 101] == saved[15, 87913, 101] == "Group A"
    assert saved[9, 87913, 101] == "Group B"
    assert not group_sync.sync_season_groups(client.get_standings_response, 155, 70268, apply=True, replace=True)
    assert _draws(database) == saved


@pytest.mark.parametrize("identity", [ids.ARGENTINA_APERTURA, ids.ARGENTINA_CLAUSURA])
def test_2027_single_table_awards_sixteen_places_and_preserves_prior_formats(identity):
    profile = get_competition_profile(identity, 2027)
    assert profile is get_competition_profile(identity)
    assert profile.grouping_method == "league_wide"
    assert profile.resolve_standings_format(2027, "regular_season").games_per_team == 15
    # A complete 225-game schedule with a distinct goal difference for every club.
    records = [
        dict(home_team=f"Club {i}", away_team=f"Club {j}", home_score=j - i, away_score=0, winner="1",
             home_participant_identity={"source": "sofascore", "source_participant_id": i},
             away_participant_identity={"source": "sofascore", "source_participant_id": j})
        for i in range(1, 16) for j in range(16, 31)
    ]
    stats = {}
    for record in records:
        calculator._register_match_record(record, stats, profile, None)
    progress = calculator._cut_progress(profile, 2027, datetime(2027, 12, 31, tzinfo=timezone.utc), stats)
    rows = calculator._finalize_standings_snapshot(stats, profile, records, progress)
    assert all(row["group"] is None and row["games_played"] == 15 for row in rows.values())
    assert [rows[f"Club {i}"]["rank"] for i in range(1, 31)] == list(range(1, 31))
    berths = allocate_phase_berths_from_standings(
        build_qualification_rules(profile).phase_berths, profile, identity, rows,
    )
    assert [b.participant.source_participant_id for b in berths] == list(range(1, 17))
    assert all(b.ranking_group is None and b.resolution == "CONFIRMED" for b in berths)
    for year in (2025, 2026):
        earlier = get_competition_profile(identity, year)
        assert earlier.grouping_method == "season_groups"
        assert earlier.resolve_standings_format(year, "regular_season").games_per_team == 16
    if identity == ids.ARGENTINA_CLAUSURA:
        annual = profile.qualification_sources.shared_table
        assert sum(source.games_per_team for source in annual.sources) == 30
        assert {old.season_year: sum(s.games_per_team for s in old.sources)
                for old in annual.earlier_formats} == {2024: 27, 2025: 32, 2026: 32}


def test_2027_never_fetches_a_draw(database):
    with database.get_session() as session:
        session.get(Season, 87913).year = 2027
    client = Mock()
    group_sync.sync_pending_groups(client, 155, 87913)
    client.get_standings_response.assert_not_called()


def test_pending_draw_is_fetched_only_when_its_season_is_near(database, monkeypatch):
    first_event = datetime(2026, 1, 1, tzinfo=timezone.utc)
    fetch = Mock(return_value=[])
    monkeypatch.setattr(group_sync, "utc_now", lambda: first_event - timedelta(days=15))
    assert group_sync.sync_all_pending_groups(fetch, apply=True)
    fetch.assert_not_called()
    monkeypatch.setattr(group_sync, "utc_now", lambda: first_event - timedelta(days=14))
    assert not group_sync.sync_all_pending_groups(fetch, apply=True)
    assert {call.args for call in fetch.call_args_list} == {(70268, 155), (87913, 155)}


def test_failed_season_does_not_block_other_draws_and_only_missing_draw_is_retried(database):
    tables = [_table(tournament, name, teams) for tournament in (143625, 156467)
              for name, teams in (("Group A", range(1, 16)), ("Group B", range(16, 31)))]
    fetch = Mock(side_effect=[TimeoutError(), tables])
    assert not group_sync.sync_all_pending_groups(fetch, apply=True)
    assert {key[1] for key in _draws(database)} == {87913}
    with pytest.raises(WorkDeferred):
        group_sync.sync_all_pending_groups(Mock(side_effect=WorkDeferred()), apply=True)
    retry = Mock(return_value=tables)
    assert group_sync.sync_all_pending_groups(retry, apply=True)
    retry.assert_called_once_with(70268, 155)
    assert len(_draws(database)) == 90


def test_future_nhl_structure_is_independent_of_playoff_rules():
    profile = replace(get_competition_profile(ids.NHL, 2028), objectives=None)
    draw = SeasonGroups(
        groups={"Eastern": list(range(16)), "Western": list(range(16, 32))},
        divisions={name: list(range(i, i + 8)) for name, i in
                   (("Atlantic", 0), ("Metropolitan", 8), ("Central", 16), ("Pacific", 24))},
    )
    assert len(validate_season_groups(draw, profile, 2028)) == 32
    draw.groups["Eastern"].append(draw.groups["Western"].pop())
    with pytest.raises(ValueError, match="Expected group sizes"):
        validate_season_groups(draw, profile, 2028)


def test_incomplete_sibling_and_invalid_replacements_cannot_erase_a_draw(database):
    tables = [_table(143625, "Group A", range(1, 16)), _table(143625, "Group B", range(16, 31)),
              _table(156467, "Group B", range(16, 31))]
    fetch = Mock(return_value=tables)
    assert not group_sync.sync_season_groups(fetch, 155, 87913, apply=True)
    saved = _draws(database)
    assert len(saved) == 30 and {key[0] for key in saved} == {9}
    for invalid in (1, 999):  # duplicate across groups, then unknown external ID
        tables[1]["rows"][0]["team"]["id"] = invalid
        assert not group_sync.sync_season_groups(fetch, 155, 87913, tournament_id=143625, apply=True, replace=True)
        assert _draws(database) == saved


def test_missing_zone_keeps_global_results_and_retry_releases_phase_berths(monkeypatch):
    identity = ids.ARGENTINA_APERTURA
    profile = get_competition_profile(identity, 2025)
    monkeypatch.setattr(calculator, "get_competition_profile_for_local_id", lambda *_: profile)
    records = [
        dict(event_id=i, competition_id=9, season_id=70268, season_year=2025, startTimestamp=i,
             home_team=f"Club {i}", away_team=f"Club {i + 15}", home_group="Group A", away_group="Group B",
             home_participant_identity={"source": "sofascore", "source_participant_id": i},
             away_participant_identity={"source": "sofascore", "source_participant_id": i + 15},
             home_score=i, away_score=0, game_total=i, winner="1")
        for i in range(1, 16)
    ]
    instance = calculator.HistoricalStandingsCalculator()
    monkeypatch.setattr(instance, "_fetch_match_records_before_cutoff", lambda **_: records)

    def standings_and_berths():
        rows = instance.calculate_standings_bundle_at(None, 1000, competition_id=9, season_year=2025)["standings"]
        berths = allocate_phase_berths_from_standings(
            build_qualification_rules(profile).phase_berths, profile, identity, rows, records,
        )
        return rows, berths

    records[0]["away_group"] = None
    rows, berths = standings_and_berths()
    assert not berths and len(rows) == 30
    assert all(row["rank"] is None and row["ranking_order"] is None for row in rows.values())
    assert rows["Club 15"]["league_position"] == 1
    records[0]["away_group"] = "Group B"
    rows, berths = standings_and_berths()
    assert rows["Club 15"]["rank"] == rows["Club 16"]["rank"] == 1
    assert {b.participant.source_participant_id for b in berths} == set(range(8, 24))


def test_nba_cup_uses_the_regular_draw_and_rejects_partial_divisions(database):
    with database.get_session() as session:
        competition = session.get(Competition, 9)
        competition.source_unique_tournament_id, competition.source_tournament_id = 132, 177
        session.get(Season, 70268).year = 2026
    regular = [
        _table(177, "Eastern Conference", range(1, 16), 132),
        _table(177, "Western Conference", range(16, 31), 132),
        _table(177, "NBA 26/27", range(1, 31), 132),
        *[_table(177, f"D{i} Division", range(i, i + 5), 132) for i in range(1, 31, 5)],
    ]
    cup = [_table(177, "NBA Cup 2026, East Group A", range(1, 6), 132)]
    fetch = Mock(side_effect=lambda sid, family: cup if sid == 70268 else regular)
    assert group_sync.sync_season_groups(fetch, 132, 70268, apply=True)
    with database.get_session() as session:
        saved = {(row.season_id, row.participant_id): (row.group_name, row.division_name)
                 for row in session.scalars(select(SeasonGroupMembership))}
    assert len(saved) == 60
    assert saved[70268, 116] == saved[87913, 116] == ("Western", "D16")
    regular.pop()
    assert not group_sync.sync_season_groups(fetch, 132, 87913, apply=True, replace=True)
    assert len(_draws(database)) == 60


@pytest.mark.parametrize("year,atlantic,north", [(2025, 6, 5), (2026, 5, 6)])
def test_ahl_quotas_follow_the_edition(year, atlantic, north):
    rules = build_qualification_rules(get_competition_profile(ids.AHL, year))
    assert {rule.rank_selection.ranking_group: rule.places for rule in rules.phase_berths} == {
        "Atlantic": atlantic, "North": north, "Central": 5, "Pacific": 7,
    }
