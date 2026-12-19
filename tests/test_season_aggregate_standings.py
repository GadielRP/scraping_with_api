from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from fractions import Fraction

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from infrastructure.persistence.models import (
    Competition, DisciplinaryIncidentTotal, Event, EventOutcomeObservation, EventSourceMapping, Participant, Result, Season,
)
from modules.standings import calculator
from infrastructure.persistence.repositories.season_aggregate_totals_repository import read_season_card_records
from modules.standings.season_aggregate import (
    calculate_multiseason_averages, calculate_season_aggregate_standings,
)
from modules.competition import competition_ids as ids
from modules.competition.competition_profiles import COMPETITION_PROFILES, get_competition_profile
from modules.competition.competitive_rules import EditionStandingsFormat
from modules.competition.final_outcome import ParticipantIdentity, TournamentFinalEvidence
from modules.competition.rule_terms import BerthResolution, TournamentFinalStatus
from modules.pillars.mining.serialization import to_json_value
from modules.pillars.pillar_1_team_structure import qualification_preparation
from tests.pillars.pillar_1_team_structure.test_competition_rules import _configured_event


@pytest.fixture(params=[2026, 2027])
def season_data(request):
    season_year = request.param
    # The season label and calendar year of kickoff can differ.
    cutoff = datetime(season_year + 1, 1, 8, tzinfo=timezone.utc)
    engine = create_engine("sqlite://")
    for model in (Competition, Participant, Season, Event, Result, EventOutcomeObservation,
                  EventSourceMapping, DisciplinaryIncidentTotal):
        model.__table__.create(engine)
    with Session(engine) as session:
        profile = COMPETITION_PROFILES[ids.ARGENTINA_CLAUSURA].qualification_sources.shared_table
        profile = replace(profile, number_of_teams=2, earlier_formats=(), sources=tuple(
            replace(source, games_per_team=1) for source in profile.sources
        ))
        session.add_all([
            Participant(participant_id=1, source="sofascore", source_participant_id=10, name="Club"),
            Participant(participant_id=2, source="sofascore", source_participant_id=20, name="Club"),
            Season(id=1, year=season_year),
            Season(id=2, year=season_year - 1),
            Season(id=3, year=season_year),
            Season(id=4, year=season_year),
        ])
        for local_id, identity in enumerate(
            (ids.ARGENTINA_APERTURA, ids.ARGENTINA_CLAUSURA, ids.ARGENTINA_APERTURA_PLAYOFFS), start=1,
        ):
            session.add(Competition(
                competition_id=local_id,
                source=identity.source,
                source_unique_tournament_id=identity.source_unique_tournament_id,
                source_tournament_id=identity.source_tournament_id,
                canonical_name="Liga Profesional",
                display_name="Liga Profesional",
            ))

        for event_id, competition, year_id, before, round_name, score in (
            (1, 1, 1, 180, "regular_season", (0, 0)),
            (2, 2, 3, 1, "regular_season", (2, 1)),
            (3, 3, 4, 100, "regular_season", (5, 0)),
            (4, 1, 4, 101, "final", (5, 0)),
            (5, 1, 2, 200, "regular_season", (5, 0)),
            (6, 2, 1, 0, "regular_season", (5, 0)),
        ):
            session.add(Event(
                id=event_id, slug=f"match-{event_id}", sport="Football", competition="Liga Profesional",
                competition_id=competition, season_id=year_id, round=round_name,
                starts_at=cutoff - timedelta(days=before),
                home_team="Club", away_team="Club", home_participant_id=1, away_participant_id=2,
            ))
            session.add(Result(event_id=event_id, home_score=score[0], away_score=score[1]))
        session.flush()
        yield session, profile, season_year, cutoff
    engine.dispose()


def test_annual_table_uses_exact_editions_regular_round_and_cutoff(season_data):
    session, profile, season_year, cutoff = season_data
    interim = calculate_season_aggregate_standings(
        session, profile, season_year=season_year, kickoff_cutoff=cutoff - timedelta(days=2),
    )
    final = calculate_season_aggregate_standings(
        session, profile, season_year=season_year, kickoff_cutoff=cutoff,
    )

    assert len(interim.standings) == 2
    assert {row.points for row in interim.standings} == {1}
    # One of four expected club-games is below 100 %: the in-season order (GD, GF) shares the place
    # and never reaches the annual Fair Play.
    assert {row.ranking_reason for row in interim.standings} == {None}
    assert {row.rank for row in interim.standings} == {1}
    assert final.season_year == season_year
    assert interim.season_ids == (1,)
    assert final.season_ids == (1, 3)
    assert [
        (row.participant.source_participant_id, row.rank, row.points, row.games_played)
        for row in final.standings
    ] == [(10, 1, 4, 2), (20, 2, 1, 2)]


def test_annual_table_ignores_a_match_still_in_play_at_the_cutoff(season_data):
    session, profile, season_year, cutoff = season_data
    session.add(Event(
        id=7, slug="match-7", sport="Football", competition="Liga Profesional", competition_id=2,
        season_id=1, round="regular_season", starts_at=cutoff - timedelta(minutes=30),
        home_team="Club", away_team="Club", home_participant_id=1, away_participant_id=2,
    ))
    session.add(Result(event_id=7, home_score=3, away_score=0))
    session.flush()
    competitions = tuple(source.competition for source in profile.sources)

    def table():
        annual = calculate_season_aggregate_standings(
            session, profile, season_year=season_year, kickoff_cutoff=cutoff,
        )
        return {row.participant.source_participant_id: (row.games_played, row.points) for row in annual.standings}

    # Football allows 2.5 hours after kickoff when no final instant was recorded.
    assert table() == {10: (2, 4), 20: (2, 1)}
    assert len(read_season_card_records(
        session, competitions, season_year=season_year, kickoff_cutoff=cutoff)) == 4

    session.get(Result, 7).finished_at = cutoff + timedelta(minutes=40)
    session.flush()
    assert table() == {10: (2, 4), 20: (2, 1)}

    session.get(Result, 7).finished_at = cutoff - timedelta(minutes=5)
    session.flush()
    assert table() == {10: (3, 7), 20: (3, 1)}
    records = read_season_card_records(session, competitions, season_year=season_year, kickoff_cutoff=cutoff)
    assert len(records) == 6
    assert [record[0] for record in records] == sorted(record[0] for record in records)
    assert records[-1][0] == cutoff - timedelta(minutes=5)


def _add_cards(session, event_id, home, away):
    session.add(EventSourceMapping(
        mapping_id=event_id, event_id=event_id, source="sofascore", source_event_id=str(event_id),
    ))
    for side, cards in (("home", home), ("away", away)):
        for kind, count in zip(("yellow_card", "red_card", "red_card_second_yellow"), cards):
            session.add(DisciplinaryIncidentTotal(
                event_source_mapping_id=event_id, type=kind, side=side, count=count, endpoint="comments",
            ))


def test_argentina_annual_fair_play_uses_both_editions_and_fewer_reds(season_data):
    session, profile, season_year, cutoff = season_data
    session.get(Result, 2).home_score = 1
    _add_cards(session, 1, (2, 1, 1), (2, 0, 0))
    _add_cards(session, 2, (0, 0, 0), (2, 0, 0))
    _add_cards(session, 3, (0, 0, 0), (0, 1, 0))  # Playoff is outside the annual table.

    result = calculate_season_aggregate_standings(
        session, profile, season_year=season_year, kickoff_cutoff=cutoff,
    )
    assert [(row.participant.source_participant_id, row.rank, row.fair_play_points,
             row.fair_play_games_counted) for row in result.standings] == [
        (20, 1, 4, 2),
        (10, 2, 4, 2),
    ]


def test_carried_fair_play_length_is_that_of_the_prior_edition(monkeypatch):
    monkeypatch.setattr(calculator, "read_season_card_records", lambda *_a, **_k: [])
    monkeypatch.setattr(calculator.db_manager, "get_session", lambda: nullcontext(None))
    clausura = get_competition_profile(ids.ARGENTINA_CLAUSURA)
    cutoff = datetime(2026, 12, 1, tzinfo=timezone.utc).timestamp()
    assert next(calculator._fair_play_carryover_snapshots(clausura, 1, 2027, (cutoff,)))[1] == 15
    assert next(calculator._fair_play_carryover_snapshots(clausura, 1, 2026, (cutoff,)))[1] == 16
    assert next(calculator._fair_play_carryover_snapshots(clausura, 1, 2025, (cutoff,)))[1] == 16
    # An Apertura edition with no published format is not measured with the reference length.
    assert next(calculator._fair_play_carryover_snapshots(clausura, 1, 2024, (cutoff,)))[1] is None
    assert clausura.standings.fair_play_points({
        "fair_play_games_counted": 3, "fair_play_games_expected": None, "yellow_cards": 1,
        "red_cards": 0, "second_yellow_dismissals": 0,
    }) is None


def test_clausura_timeline_carries_apertura_cards_without_its_results(season_data, monkeypatch):
    session, _, season_year, cutoff = season_data
    _add_cards(session, 1, (2, 1, 1), (0, 0, 0))
    profile = replace(get_competition_profile(ids.ARGENTINA_CLAUSURA, season_year), edition_standings_formats=(
        EditionStandingsFormat(season_year, "regular_season", 2, 1),
    ))
    apertura = replace(get_competition_profile(ids.ARGENTINA_APERTURA, season_year), edition_standings_formats=(
        EditionStandingsFormat(season_year, "regular_season", 30, 1),
    ))
    monkeypatch.setattr(calculator, "get_competition_profile_for_local_id", lambda *_: profile)

    def prior_profile(identity, year):
        assert (identity, year) == (ids.ARGENTINA_APERTURA, season_year)
        return apertura

    monkeypatch.setattr(calculator, "get_competition_profile", prior_profile)
    monkeypatch.setattr(calculator.db_manager, "get_session", lambda: nullcontext(session))
    match_time = cutoff - timedelta(days=181)
    record = {
        "event_id": 2, "season_year": season_year, "startTimestamp": int(match_time.timestamp()),
        "starts_at": match_time, "available_at": match_time,
        "home_team": "Boca Juniors", "away_team": "Vélez Sarsfield",
        "home_group": "Group A", "away_group": "Group A",
        "home_score": 1, "away_score": 1, "winner": "X", "game_total": 2,
        "home_participant_identity": {"source": "sofascore", "source_participant_id": 10},
        "away_participant_identity": {"source": "sofascore", "source_participant_id": 20},
        "home_yellow_cards": 0, "home_red_cards": 0, "home_second_yellow_dismissals": 0,
        "away_yellow_cards": 1, "away_red_cards": 0, "away_second_yellow_dismissals": 0,
    }
    instance = calculator.HistoricalStandingsCalculator()
    monkeypatch.setattr(instance, "_fetch_match_records_before_cutoff", lambda **_: [record])
    early = (match_time + timedelta(hours=1)).timestamp()
    late = cutoff.timestamp()
    snapshots = instance.calculate_standings_timeline(1, (early, late), competition_id=2, season_year=season_year)
    assert snapshots[early]["Boca Juniors"]["ranking_reason"] == "MISSING_FAIR_PLAY_POINTS"
    boca = snapshots[late]["Boca Juniors"]
    velez = snapshots[late]["Vélez Sarsfield"]
    assert (boca["points"], boca["games_played"], boca["fair_play_games_counted"]) == (1, 1, 2)
    assert (boca["fair_play_points"], boca["rank"], velez["fair_play_points"], velez["rank"]) == (4, 2, 1, 1)
    assert instance.calculate_standings_bundle_at(1, late, competition_id=2)["standings"] == snapshots[late]

    monkeypatch.setattr(calculator, "get_competition_profile_for_local_id", lambda *_: apertura)
    local = instance.calculate_standings_bundle_at(1, late, competition_id=1, season_year=season_year)["standings"]
    assert (local["Boca Juniors"]["fair_play_points"], local["Boca Juniors"]["rank"]) == (0, 1)


def test_pre_start_prepares_annual_standings_for_capture(monkeypatch, season_data):
    session, profile, season_year, cutoff = season_data
    monkeypatch.setattr(qualification_preparation.db_manager, "get_session", lambda: nullcontext(session))
    event = _configured_event("liga_profesional_de_argentina_clausura")
    rules = event.competition.competitive_rules
    event.competition = replace(event.competition, competitive_rules=replace(
        rules, qualification_sources=replace(rules.qualification_sources, shared_table=profile),
    ))
    identity = replace(event.to_identity(), season_year=season_year, starts_at=cutoff)

    prepared = qualification_preparation.prepare_qualification(
        identity, event.competition, event.streak_analysis, as_of=cutoff + timedelta(hours=1),
    )

    allocation = to_json_value(prepared)["berth_allocation"]
    assert set(allocation) == {"destination_season_year", "berths", "table", "multiseason_records"}
    assert allocation["table"][0]["participant"]["source_participant_id"] == 10
    assert allocation["destination_season_year"] == season_year + 1
    assert all(
        b["source"]["source_tournament_id"] == ids.ARGENTINA_CLAUSURA.source_tournament_id
        for b in allocation["berths"] if b["berth_type"] == "TABLE"
    )
    berths = {berth["source"]["source_unique_tournament_id"]: berth for berth in allocation["berths"] if berth["berth_type"] == "TOURNAMENT"}
    assert berths[ids.ARGENTINA_APERTURA_PLAYOFFS.source_unique_tournament_id]["issue"] == "final_absent"


def test_outside_continental_champion_leaves_no_berth_before_the_annual_table_closes(season_data, monkeypatch):
    session, profile, year, cutoff = season_data
    monkeypatch.setattr(qualification_preparation.db_manager, "get_session", lambda: nullcontext(session))
    event = _configured_event("liga_profesional_de_argentina_clausura")
    rules = event.competition.competitive_rules
    competition = replace(event.competition, competitive_rules=replace(
        rules, qualification_sources=replace(rules.qualification_sources, shared_table=profile),
    ))
    final = TournamentFinalEvidence(
        ids.CONMEBOL_LIBERTADORES, year, TournamentFinalStatus.DECIDED,
        starts_at=cutoff - timedelta(days=3), winner=ParticipantIdentity("sofascore", 999),
    )
    monkeypatch.setattr(qualification_preparation, "read_tournament_finals", lambda *a, **kw: (final,))
    identity = replace(event.to_identity(), season_year=year, starts_at=cutoff)

    def resolution(at):
        prepared = qualification_preparation.prepare_qualification(identity, competition, None, as_of=at)
        return prepared.berth_allocation.berths_by_source[ids.CONMEBOL_LIBERTADORES].resolution

    assert resolution(cutoff - timedelta(days=2)) == BerthResolution.UNAWARDED
    assert resolution(cutoff) == BerthResolution.UNAWARDED


def test_pre_start_does_not_guess_missing_season_year(monkeypatch):
    def unexpected_session():
        pytest.fail("An annual table requires the event season year")

    monkeypatch.setattr(qualification_preparation.db_manager, "get_session", unexpected_session)
    event = _configured_event("liga_profesional_de_argentina_clausura")
    identity = replace(event.to_identity(), season_year=None)

    prepared = qualification_preparation.prepare_qualification(identity, event.competition, None)

    assert prepared.berth_allocation is None


def test_averages_require_complete_historical_campaigns(season_data):
    session, profile, season_year, cutoff = season_data
    annual = calculate_season_aggregate_standings(
        session, profile, season_year=season_year, kickoff_cutoff=cutoff,
    )
    assert calculate_multiseason_averages(session, profile, annual, seasons=2) is None

    session.add(Event(
        id=100, slug="historic-clausura", sport="Football", competition="Liga Profesional",
        competition_id=2, season_id=2, round="regular_season", starts_at=cutoff - timedelta(days=300),
        home_team="Club", away_team="Club", home_participant_id=1, away_participant_id=2,
    ))
    session.add(Result(event_id=100, home_score=0, away_score=1))
    session.flush()
    records = calculate_multiseason_averages(session, profile, annual, seasons=2)
    assert {record.participant: record.average for record in records} == {
        ParticipantIdentity("sofascore", 10): Fraction(7, 4),
        ParticipantIdentity("sofascore", 20): Fraction(4, 4),
    }
