"""Qualification berths: allocation from a profile, evidence gating and the M5 view."""

from copy import deepcopy
from contextlib import nullcontext
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from infrastructure.persistence.models import (
    Competition, Event, EventOutcomeObservation, Participant, Result, Season,
)
from infrastructure.persistence.repositories.tournament_final_repository import (
    read_semifinal_finalists, read_tournament_finals,
)
from modules.competition import competition_ids as ids
from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_berths
from modules.competition.berth_allocation_engine.models import BerthAllocation, BerthResolution
from modules.competition.berth_allocation_engine.relegation_engine import division_retention_table_zones
from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.competition_profiles import COMPETITION_PROFILES, european_access_at, get_competition_profile
from modules.competition.competitive_rules import KnockoutFormat, QualificationSources
from modules.competition.final_outcome import TournamentFinalEvidence, ParticipantIdentity, decisive_winner
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.standings_rows import table_rows
from modules.pillars.context import build_competition_context
from modules.pillars.mining.serialization import to_json_value
from modules.pillars.pillar_1_team_structure import qualification_preparation
from modules.standings import telegram_report
from modules.standings.telegram_report import format_berth_allocation_for_telegram
from tests.pillars.pillar_1_team_structure.test_competition_rules import _configured_event

NOW = datetime(2027, 5, 1, tzinfo=timezone.utc)
FINAL = NOW - timedelta(days=7)
BASE = COMPETITION_PROFILES[ids.LALIGA]


def identity(rank):
    return ParticipantIdentity("sofascore", rank)


def table(*, games=33):
    return {f"Club {rank}": {"rank": rank, "points": 83 - rank * 3, "games_played": games,
                              "participant_identity": asdict(identity(rank))}
            for rank in range(1, 21)}


def cup(winner_rank=7, competition=ids.COPA_DEL_REY):
    return TournamentFinalEvidence(competition, 2026, "DECIDED", event_id=100,
                            season_id=777, starts_at=FINAL,
                            home=identity(winner_rank), away=identity(101), winner=identity(winner_rank),
                            result={"home_score": 1, "away_score": 0, "winner": "1"}, decision="regulation")


def allocate(profile, *cups, standings=None, profile_identity=ids.LALIGA):
    standings = standings or table()
    rules = build_qualification_rules(profile)
    rows = table_rows(standings)
    outcome = allocate_berths(rules, rows, season_year=2026, profile_identity=profile_identity, tournament_evidence=cups)
    return rules, rows, outcome


def destinations(outcome):
    """Table rank -> destination competition. Clubs outside the table use their own id."""
    return {berth.participant.source_participant_id: berth.destination.destination_competition_identity
            for berth in outcome.berths if berth.participant is not None}


def ranks_for(outcome, destination):
    return sorted(rank for rank, target in destinations(outcome).items() if target == destination)


@pytest.mark.parametrize("winner,el,conference", [
    (1, [5, 6], 7), (4, [5, 6], 7), (5, [5, 6], 7), (6, [5, 6], 7),
    (7, [5, 7], 6), (12, [5, 12], 6), (18, [5, 18], 6), (99, [5, 99], 6),
])
def test_laliga_cup_berth_goes_to_the_winner_or_to_the_next_ranked_club(winner, el, conference):
    standings, catalogue = table(), dict(COMPETITION_PROFILES)
    before = deepcopy(standings)
    _, _, outcome = allocate(BASE, cup(winner), standings=standings)
    assert outcome.destination_season_year == 2027
    assert ranks_for(outcome, ids.UEFA_EUROPA_LEAGUE) == el
    assert destinations(outcome)[conference] == ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION
    assert destinations(outcome)[winner] == (ids.UEFA_CHAMPIONS_LEAGUE if winner <= 4 else ids.UEFA_EUROPA_LEAGUE)
    assert standings == before and dict(COMPETITION_PROFILES) == catalogue


def test_table_berths_are_projected_and_a_decided_cup_is_confirmed():
    outcome = allocate(BASE, cup())[2]
    assert {b.resolution for b in outcome.berths if b.berth_type == "TABLE"} == {BerthResolution.PROJECTED}
    assert outcome.berths_by_source[ids.COPA_DEL_REY].resolution is BerthResolution.CONFIRMED


@pytest.mark.parametrize("winner,cup_holder,europa_qualifying,conference_ranks", [
    (2, 3, 4, [5, 6, 7, 8]),
    (3, 3, 4, [5, 6, 7, 8]),
    (6, 6, 3, [4, 5, 7, 8]),
])
def test_eredivisie_cup_berth_shifts_the_table_places_after_it(winner, cup_holder, europa_qualifying, conference_ranks):
    _, _, outcome = allocate(COMPETITION_PROFILES[ids.EREDIVISIE], cup(winner, ids.KNVB_BEKER))
    assert outcome.berths_by_source[ids.KNVB_BEKER].participant == identity(cup_holder)
    assert ranks_for(outcome, ids.UEFA_EUROPA_LEAGUE_QUALIFICATION) == [europa_qualifying]
    assert ranks_for(outcome, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == conference_ranks


@pytest.mark.parametrize("winner,recipient,europa_qualifying,conference", [
    (2, 4, 5, 6), (4, 4, 5, 6), (5, 5, 4, 6), (7, 7, 4, 5),
])
def test_portugal_cup_updates_the_qualifying_round_berths(winner, recipient, europa_qualifying, conference):
    _, _, outcome = allocate(COMPETITION_PROFILES[ids.LIGA_PORTUGAL], cup(winner, ids.TACA_DE_PORTUGAL))
    assert outcome.berths_by_source[ids.TACA_DE_PORTUGAL].participant == identity(recipient)
    assert ranks_for(outcome, ids.UEFA_EUROPA_LEAGUE_QUALIFICATION) == [europa_qualifying]
    assert ranks_for(outcome, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == [conference]


@pytest.mark.parametrize("winner,recipient", [(4, 6), (8, 8)])
def test_saudi_king_cup_cedes_its_berth_only_when_the_winner_has_an_elite_berth(winner, recipient):
    final = replace(cup(winner, ids.SAUDI_KINGS_CUP), away=identity(2))
    _, _, outcome = allocate(
        COMPETITION_PROFILES[ids.SAUDI_PRO_LEAGUE], final,
        profile_identity=ids.SAUDI_PRO_LEAGUE,
    )
    assert [b.participant for b in outcome.berths
            if b.destination.destination_competition_identity == ids.AFC_CHAMPIONS_LEAGUE_TWO] == [identity(recipient)]



def test_liga_mx_uses_annual_table_and_reassigns_duplicate_finalists():
    apertura = replace(cup(4, ids.LIGA_MX_APERTURA_PLAYOFFS), away=identity(2))
    clausura = replace(cup(1, ids.LIGA_MX_CLAUSURA_PLAYOFFS), away=identity(4))
    profile = COMPETITION_PROFILES[ids.LIGA_MX_CLAUSURA]
    _, _, outcome = allocate(profile, apertura, clausura, profile_identity=ids.LIGA_MX_CLAUSURA)

    assert outcome.destination_season_year == 2028
    assert len(outcome.berths) == 6
    assert {b.participant for b in outcome.berths} == {identity(rank) for rank in range(1, 7)}
    assert [b.participant for b in outcome.berths if b.destination.destination_round == "round_of_16"] == [identity(1)]
    assert all(b.resolution is BerthResolution.PROJECTED for b in outcome.berths)


@pytest.mark.parametrize("cup_winner,open_cup_finalists,expected_clubs", [
    (None, None, [None, 1, 6, 3, 2, None]),
    (1, None, [1, 6, 3, 2, 4, None]),
    (9, None, [9, 1, 6, 3, 2, None]),
    (9, (8, 7), [9, 1, 6, 3, 2, 8]),
    (9, (1, 8), [9, 1, 6, 3, 2, 8]),
    (9, (1, 6), [9, 1, 6, 3, 2, 4]),
    (9, (99, 8), [9, 1, 6, 3, 2, 99]),
])
def test_mls_qualification_keeps_conference_leaders_and_reallocates_overlaps(
    session, monkeypatch, cup_winner, open_cup_finalists, expected_clubs,
):
    from modules.standings.calculator import build_standings_snapshot

    profile = COMPETITION_PROFILES[ids.MLS]
    stats = {
        f"Club {club}": dict(
            participant_identity=asdict(identity(club)),
            group="Eastern" if club <= 5 else "Western",
            points=65 if club in (2, 3) else 75 - club * 5,
            wins=20 if club == 3 else 19,
            games_played=30,
        )
        for club in range(1, 11)
    }
    standings = build_standings_snapshot(stats, profile)
    before = deepcopy(standings)
    finals = () if cup_winner is None else (cup(cup_winner, ids.MLS_PLAYOFFS),)
    if open_cup_finalists is not None:
        champion, runner_up = open_cup_finalists
        finals += (replace(cup(champion, ids.US_OPEN_CUP), away=identity(runner_up)),)
    monkeypatch.setattr(qualification_preparation, "db_manager",
                        SimpleNamespace(get_session=lambda: nullcontext(session)))
    def read_finals(_session, competitions, season_year, *_args, **_kwargs):
        assert competitions == (ids.MLS_PLAYOFFS, ids.US_OPEN_CUP)
        assert season_year == 2026
        return finals
    monkeypatch.setattr(qualification_preparation, "read_tournament_finals", read_finals)
    competition = replace(
        _configured_event("laliga").competition,
        source_unique_tournament_id=ids.MLS.source_unique_tournament_id,
        source_tournament_id=ids.MLS.source_tournament_id,
        canonical_name="MLS", display_name="MLS", competitive_rules=profile,
    )
    event = SimpleNamespace(event_id=1000, season_year=2026, starts_at=NOW)
    outcome = qualification_preparation.prepare_qualification(
        event, competition, SimpleNamespace(current_standings=standings), as_of=NOW,
    ).berth_allocation

    assert outcome.destination_season_year == 2027
    assert [berth.participant.source_participant_id if berth.participant else None
            for berth in outcome.berths] == expected_clubs
    assert [berth.destination.destination_round for berth in outcome.berths] == [
        "round_of_16", "round_of_32", "round_of_32", "round_of_32", "round_of_32", "round_of_32",
    ]
    assert all(berth.destination.destination_competition_identity == ids.CONCACAF_CHAMPIONS_CUP
               for berth in outcome.berths)
    western_berth = next(berth for berth in outcome.berths if berth.participant == identity(6))
    assert (western_berth.table_rank, western_berth.ranking_group) == (1, "western")
    assert outcome.berths[0].resolution == (
        BerthResolution.UNRESOLVED if cup_winner is None else BerthResolution.CONFIRMED
    )
    assert all(berth.resolution is BerthResolution.PROJECTED for berth in outcome.berths[1:5])
    open_cup_berth = outcome.berths_by_source[ids.US_OPEN_CUP]
    assert open_cup_berth.source.competition_name == "US Open Cup"
    if open_cup_finalists is None:
        assert open_cup_berth.resolution is BerthResolution.UNRESOLVED
        assert open_cup_berth.issue == "final_absent"
    elif open_cup_finalists == (1, 6):
        assert open_cup_berth.resolution is BerthResolution.PROJECTED
        assert open_cup_berth.issue == "tournament_winner_already_qualified"
    elif open_cup_finalists[0] == 99:
        assert open_cup_berth.table_rank is None
    assert standings == before
    assert profile.objectives[0].rank_selection.rank_end == 7
    assert (profile.objectives[1].rank_selection.rank_start, profile.objectives[1].rank_selection.rank_end) == (8, 9)
    assert all(rule.status == "CONFIGURED" for rule in profile.objectives)


def test_premier_league_cups_share_berths_in_priority_order():
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]
    fa, efl = cup(1, ids.FA_CUP), cup(2, ids.EFL_CUP)

    efl_only = allocate(profile, efl)[2]
    fa_only = allocate(profile, fa)[2]
    both = allocate(profile, efl, fa)[2]

    assert efl_only.berths_by_source[ids.FA_CUP].issue == "final_absent"
    assert ranks_for(efl_only, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == [6]
    assert fa_only.berths_by_source[ids.EFL_CUP].issue == "final_absent"
    assert ranks_for(fa_only, ids.UEFA_EUROPA_LEAGUE) == [5, 6]
    assert ranks_for(both, ids.UEFA_EUROPA_LEAGUE) == [5, 6]
    assert ranks_for(both, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == [7]
    assert {b.resolution for b in both.berths} == {BerthResolution.PROJECTED}  # reassigned berths follow the table


@pytest.mark.parametrize("winner, reallocate, expected_ranks, lower_ranks", [
    (4, True, [6, 7, 8], [9, 10]),
    (4, False, [6, 7], [8, 9]),
    (7, True, [6, 7, 8], [9, 10]),
])
def test_allocation_uses_the_profile_for_destinations_and_slot_counts(winner, reallocate, expected_ranks, lower_ranks):
    higher, destination, lower, cup_id = (CompetitionIdentity(i, source="test") for i in range(1, 5))
    template = BASE.objectives[0]
    objectives = tuple(
        replace(
            template,
            qualification_destination=replace(
                template.qualification_destination,
                destination_competition_identity=replace(target, competition_name=f"Test destination {target.source_tournament_id}"),
            ),
            rank_selection=replace(template.rank_selection, rank_start=start, rank_end=end, reference_rank=end),
        )
        for target, start, end in ((higher, 1, 5), (destination, 6, 7), (lower, 8, 9))
    )
    berth, = BASE.qualification_sources.tournament_berths
    profile = replace(BASE, objectives=objectives, qualification_sources=QualificationSources(tournament_berths=(replace(
        berth, competition=cup_id, before_table_slot=6, reallocate_to_table=reallocate,
        destination=replace(berth.destination, destination_competition_identity=destination),
    ),)))
    standings = {name: row for name, row in table().items() if row["rank"] <= 12}

    _, _, outcome = allocate(profile, replace(cup(winner), competition=cup_id), standings=standings)

    assert destinations(outcome)[winner] == (higher if winner == 4 else destination)
    assert ranks_for(outcome, destination) == expected_ranks
    assert ranks_for(outcome, lower) == lower_ranks


@pytest.mark.parametrize("score,side,decision", [
    ({"home_score": 2, "away_score": 1, "winner": "1"}, "1", "regulation"),
    ({"home_score": 1, "away_score": 1, "winner": "1", "home_sets": "0-1-(1)", "away_sets": "1-0-(0)"}, "1", "extra_time"),
    ({"home_score": 2, "away_score": 1, "winner": "1", "home_sets": "0-1-(1)", "away_sets": "1-0-(0)"}, "1", "extra_time"),
    ({"home_score": 2, "away_score": 2, "winner": "X", "home_sets": "1-1-(0)+3", "away_sets": "2-0-(0)+4"}, "2", "penalties"),
])
def test_decisive_results_preserve_original_result(score, side, decision):
    before = deepcopy(score)
    assert decisive_winner(score) == (side, decision)
    assert score == before


@pytest.mark.parametrize("score", [
    {"home_score": 1, "away_score": 1, "winner": "X"},
    {"home_score": 2, "away_score": 1, "winner": "2"},
    {"home_score": 2, "away_score": 2, "winner": "1", "home_sets": "1-1-(0)+3", "away_sets": "2-0-(0)+4"},
    {"home_score": 2, "away_score": 1, "winner": "1", "home_sets": "1-1+4", "away_sets": "1-0+3"},
])
def test_unfinished_or_contradictory_score_never_names_a_champion(score):
    assert decisive_winner(score)[0] is None


@pytest.mark.parametrize("change,reason", [
    ({"season_year": 2025}, "final_absent"),
    ({"status": "final_absent", "winner": None}, "final_absent"),
    ({"status": "final_ambiguous", "winner": None}, "final_ambiguous"),
])
def test_pending_cup_leaves_the_table_berths_unchanged(change, reason):
    _, _, outcome = allocate(BASE, replace(cup(), **change))
    assert outcome.berths_by_source[ids.COPA_DEL_REY].resolution is BerthResolution.UNRESOLVED
    assert outcome.berths_by_source[ids.COPA_DEL_REY].issue == reason
    assert ranks_for(outcome, ids.UEFA_CHAMPIONS_LEAGUE) == [1, 2, 3, 4]
    assert ranks_for(outcome, ids.UEFA_EUROPA_LEAGUE) == [5]
    assert ranks_for(outcome, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == [6]


@pytest.mark.parametrize("change", [
    {"starts_at": NOW + timedelta(days=1)},
    {"starts_at": NOW - timedelta(hours=1)},
])
def test_final_unknown_before_the_event_or_the_cutoff_is_dropped(change):
    event_starts_at = NOW - timedelta(days=1)
    assert qualification_preparation._usable_finals((replace(cup(), **change),), event_starts_at, NOW) == ()
    assert qualification_preparation._usable_finals((cup(),), event_starts_at, NOW) == (cup(),)


def test_missing_identity_does_not_match_by_display_name():
    standings = table()
    standings["Club 7"].pop("participant_identity")
    assert table_rows(standings) is None


def shared_position(standings, *ranks):
    """Mark the clubs at these ranks as sharing one position, like the standings engine does."""
    for row in standings.values():
        if row["rank"] in ranks:
            row.update(ranking_status="SHARED_POSITION", ranking_reason=None)
    return standings


def test_a_tie_below_the_last_berth_does_not_discard_the_table():
    # Early-season tables share positions; the berths above the tie are still assigned.
    standings = shared_position(table(), 6, 7)
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]

    _, rows, outcome = allocate(profile, standings=standings)

    assert [row.rank for row in rows[5:7]] == [None, None]
    assert [b.table_rank for b in outcome.berths if b.participant] == [1, 2, 3, 4, 5]
    assert {b.issue for b in outcome.berths if b.participant} <= {None, "earlier_berth_pending"}


def test_a_tie_on_a_berth_boundary_leaves_only_the_berths_that_depend_on_it_pending():
    standings = shared_position(table(), 5, 6)
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]

    _, _, outcome = allocate(profile, standings=standings)

    assert [b.table_rank for b in outcome.berths[:4]] == [1, 2, 3, 4]
    europa = outcome.berths[5]
    assert (europa.participant, europa.resolution, europa.issue) == (None, BerthResolution.UNRESOLVED, "shared_position")


def test_rows_follow_the_position_even_if_the_table_is_not_ordered():
    standings = dict(reversed(list(table().items())))
    assert [row.rank for row in table_rows(standings)] == list(range(1, 21))


def unresolved_position(standings, *ranks, reason="OFFICIAL_DECIDER_REQUIRED"):
    """Leave the clubs at these ranks pending an official resolution, keeping their table order."""
    for row in standings.values():
        if row["rank"] in ranks:
            row.update(ranking_order=row["rank"], rank=None, ranking_status="UNRESOLVED", ranking_reason=reason)
    return standings


def test_an_unresolved_position_keeps_its_place_in_the_table_with_its_reason():
    rows = table_rows(unresolved_position(table(), 5))
    assert [row.rank for row in rows[3:6]] == [4, None, 6]
    assert rows[4].ranking_reason == "OFFICIAL_DECIDER_REQUIRED"


def test_an_unresolved_position_below_the_last_berth_does_not_discard_the_table():
    standings = unresolved_position(table(), 12)

    _, rows, outcome = allocate(COMPETITION_PROFILES[ids.PREMIER_LEAGUE], standings=standings)

    assert rows[11].rank is None
    assert [b.table_rank for b in outcome.berths if b.participant] == [1, 2, 3, 4, 5]


def test_an_unresolved_position_on_a_berth_boundary_leaves_only_the_berths_that_depend_on_it_pending():
    standings = unresolved_position(table(), 5, reason="OFFICIAL_RESOLUTION_PENDING")

    _, _, outcome = allocate(COMPETITION_PROFILES[ids.PREMIER_LEAGUE], standings=standings)

    assert [b.table_rank for b in outcome.berths[:4]] == [1, 2, 3, 4]
    europa = outcome.berths[5]
    assert (europa.participant, europa.resolution, europa.issue) == (
        None, BerthResolution.UNRESOLVED, "OFFICIAL_RESOLUTION_PENDING")


def test_a_row_without_order_or_with_unknown_group_membership_makes_the_table_unusable():
    unordered = table()
    unordered["Club 5"].update(rank=None, ranking_status="UNRESOLVED", ranking_reason="OFFICIAL_DECIDER_REQUIRED")
    assert table_rows(unordered) is None
    assert table_rows(unresolved_position(table(), 5, reason="MISSING_GROUP_MEMBERSHIP")) is None


def test_the_annual_table_is_read_under_the_same_contract_as_a_league_table():
    from modules.competition.season_aggregate import SeasonStanding
    from modules.competition.standings_rows import annual_table_rows

    def annual(rank, order, status="RESOLVED", reason=None):
        return SeasonStanding(identity(order), f"Club {order}", rank, 10, 2, 1, 0, 1, 1, 0, 0, reason,
                              ranking_status=status, ranking_order=order)

    rows = annual_table_rows((annual(1, 1), annual(2, 2, "SHARED_POSITION"), annual(2, 3, "SHARED_POSITION"),
                              annual(None, 4, "UNRESOLVED", "OFFICIAL_DRAW_PENDING")))
    assert [(row.rank, row.ranking_reason) for row in rows] == [
        (1, None), (None, "shared_position"), (None, "shared_position"), (None, "OFFICIAL_DRAW_PENDING"),
    ]
    assert annual_table_rows(()) is None


def test_each_tournament_berth_carries_the_final_that_decided_it():
    _, _, allocation = allocate(BASE, cup(6))
    captured = to_json_value(allocation)
    assert captured == to_json_value(allocation)
    assert set(captured) == {"destination_season_year", "berths", "table", "multiseason_records"}
    assert [b["tournament_final_evidence"] is not None for b in captured["berths"]] == (
        [False] * 4 + [True, False, False]
    )
    evidence = captured["berths"][4]["tournament_final_evidence"]
    assert not {"observation_id", "observed_at", "evidence_source", "competition_name"} & evidence.keys()
    assert evidence["result"]["home_score"] == 1


def test_an_absent_final_adds_no_evidence_beyond_the_issue():
    _, _, allocation = allocate(BASE)
    berth = allocation.berths_by_source[ids.COPA_DEL_REY]
    assert berth.berth_type == "TOURNAMENT"
    assert (berth.tournament_final_evidence, berth.issue) == (None, "final_absent")


@pytest.mark.parametrize("annual,expected", [(False, "100.0%"), (True, "50.0%")])
def test_debug_berth_report_shows_progress_of_the_allocation_table(monkeypatch, annual, expected):
    messages = []
    monkeypatch.setenv("PERSONAL_CHAT_ID", "test")
    monkeypatch.setattr(telegram_report, "debug_standings_enabled", lambda: True)
    monkeypatch.setattr(telegram_report, "send_telegram_message", lambda message, chat: messages.append(message))
    profile = COMPETITION_PROFILES[ids.ARGENTINA_CLAUSURA if annual else ids.BRASILEIRAO]
    table = tuple(SimpleNamespace(games_played=15) for _ in range(30)) if annual else None
    telegram_report.send_berth_allocation_debug(
        BerthAllocation(2027, (), table=table), "Liga", season_year=2026, profile=profile,
        current_standings={"Club": {"season_completion_ratio": 1.0}},
    )

    assert f"completion={expected}" in messages[0]


def test_brasileirao_resolves_both_cup_berths_before_the_final():
    profile = COMPETITION_PROFILES[ids.BRASILEIRAO]
    libertadores = cup(2, ids.CONMEBOL_LIBERTADORES)
    sudamericana = cup(101, ids.CONMEBOL_SUDAMERICANA)
    final = TournamentFinalEvidence(
        ids.COPA_DO_BRASIL, 2026, "final_future", home=identity(2), away=identity(16),
        starts_at=NOW + timedelta(days=2), finalists_known_at=NOW,
    )
    inputs = {"profile_identity": ids.BRASILEIRAO, "standings": table(games=38)}
    _, _, early = allocate(profile, libertadores, sudamericana, final, **inputs)

    for winner in (final.home, final.away):
        decided = replace(final, status="DECIDED", winner=winner)
        _, _, actual = allocate(profile, libertadores, sudamericana, decided, **inputs)
        assert [(b.participant, b.destination, b.resolution) for b in early.berths] == [
            (b.participant, b.destination, b.resolution) for b in actual.berths
        ]

    cup_berths = [b for b in early.berths if b.source == ids.COPA_DO_BRASIL]
    assert [b.table_rank for b in cup_berths] == [16, 7]
    assert all(b.tournament_final_evidence == final for b in cup_berths)
    assert cup_berths[1].issue is None
    assert early.berths[-1].table_rank == 13

    disabled = replace(profile, qualification_sources=replace(
        profile.qualification_sources, early_resolution_tournaments=(),
    ))
    for pending_profile, evidence in ((disabled, final), (profile, replace(final, finalists_known_at=None))):
        _, _, pending = allocate(pending_profile, libertadores, sudamericana, evidence, **inputs)
        assert all(b.participant is None for b in pending.berths if b.source == ids.COPA_DO_BRASIL)


def test_liga_mx_finalists_hold_their_berths_before_the_final():
    profile = COMPETITION_PROFILES[ids.LIGA_MX_CLAUSURA]
    apertura = replace(cup(2, ids.LIGA_MX_APERTURA_PLAYOFFS), away=identity(8))
    clausura = TournamentFinalEvidence(ids.LIGA_MX_CLAUSURA_PLAYOFFS, 2026, "final_future",
                                       home=identity(1), away=identity(9), finalists_known_at=NOW)
    _, _, outcome = allocate(profile, apertura, clausura, profile_identity=ids.LIGA_MX_CLAUSURA)

    rounds = {b.participant: b.destination.destination_round for b in outcome.berths}
    # Clubs 1 and 2 are qualified, but the final decides which champion gets the bye.
    assert rounds == {identity(1): None, identity(2): None, identity(8): "round_of_32",
                      identity(9): "round_of_32", identity(3): "round_of_32", identity(4): "round_of_32"}


@pytest.mark.parametrize("champion_already_in,expected", [(True, identity(12)), (False, None)])
def test_copa_argentina_runner_up_is_known_early_only_if_the_champion_cannot_take_it(champion_already_in, expected):
    sudamericana = cup(1 if champion_already_in else 101, ids.CONMEBOL_SUDAMERICANA)
    final = TournamentFinalEvidence(ids.COPA_ARGENTINA, 2026, "final_future", home=identity(1),
                                    away=identity(12), finalists_known_at=NOW)
    _, _, outcome = allocate(COMPETITION_PROFILES[ids.ARGENTINA_CLAUSURA], sudamericana, final,
                             profile_identity=ids.ARGENTINA_CLAUSURA)
    assert outcome.berths_by_source[ids.COPA_ARGENTINA].participant == expected


def test_us_open_cup_runner_up_is_known_early_when_the_other_finalist_has_a_berth():
    final = TournamentFinalEvidence(ids.US_OPEN_CUP, 2026, "final_future", home=identity(9),
                                    away=identity(12), finalists_known_at=NOW)
    _, _, outcome = allocate(COMPETITION_PROFILES[ids.MLS], cup(9, ids.MLS_PLAYOFFS), final,
                             profile_identity=ids.MLS)
    assert outcome.berths_by_source[ids.US_OPEN_CUP].participant == identity(12)


def test_early_resolution_requires_a_runner_up_berth():
    sources = BASE.qualification_sources
    with pytest.raises(ValueError, match="runner-up"):
        replace(sources, early_resolution_tournaments=(ids.COPA_DEL_REY,))


def test_knockout_format_follows_the_edition():
    brasil = COMPETITION_PROFILES[ids.BRASILEIRAO].qualification_sources
    assert brasil.knockout_formats_in(2025)[ids.COPA_DO_BRASIL].two_leg_rounds == ("semifinal", "final")
    assert brasil.knockout_formats_in(2026)[ids.COPA_DO_BRASIL].two_leg_rounds == ("semifinal",)


def test_closed_brasileirao_table_settles_outside_champion_and_reports_relegation(monkeypatch):
    profile = COMPETITION_PROFILES[ids.BRASILEIRAO]
    standings = table(games=38)
    finals = (
        cup(2, ids.CONMEBOL_LIBERTADORES),
        replace(cup(101, ids.CONMEBOL_SUDAMERICANA),
                winner=ParticipantIdentity("sofascore", 101, "Boca Juniors")),
        TournamentFinalEvidence(ids.COPA_DO_BRASIL, 2026, "final_future", home=identity(16),
                                away=identity(2), finalists_known_at=NOW),
    )
    monkeypatch.setattr(qualification_preparation, "db_manager",
                        SimpleNamespace(get_session=lambda: nullcontext(None)))
    monkeypatch.setattr(qualification_preparation, "read_tournament_finals", lambda *_a, **_k: finals)
    competition = replace(
        _configured_event("laliga").competition,
        source_unique_tournament_id=ids.BRASILEIRAO.source_unique_tournament_id,
        source_tournament_id=ids.BRASILEIRAO.source_tournament_id,
        competitive_rules=profile,
    )
    event = SimpleNamespace(event_id=1000, season_year=2026, starts_at=NOW)
    streak = SimpleNamespace(current_standings=standings)
    before = qualification_preparation.prepare_qualification(event, competition, streak, as_of=NOW).berth_allocation
    # A continental champion from another league is known as such before the table closes.
    assert before.berths_by_source[ids.CONMEBOL_SUDAMERICANA].resolution == BerthResolution.UNAWARDED
    assert "sin plaza · CONMEBOL Sudamericana (Boca Juniors)" in format_berth_allocation_for_telegram(before, "Brasileirão", season_year=2026)

    for row in standings.values():
        row["season_completion_ratio"] = 1.0
    after = qualification_preparation.prepare_qualification(event, competition, streak, as_of=NOW).berth_allocation
    assert after.berths_by_source[ids.CONMEBOL_SUDAMERICANA].resolution == BerthResolution.UNAWARDED
    assert after.berths_by_source[ids.COPA_DO_BRASIL].resolution == BerthResolution.CONFIRMED
    report = format_berth_allocation_for_telegram(after, "Brasileirão", season_year=2026, relegated=table_rows(standings)[16:])
    assert "sin plaza · CONMEBOL Sudamericana (Boca Juniors)" in report
    assert report.endswith("<b>DESCENSO DIRECTO</b>\n#17 Club 17\n#18 Club 18\n#19 Club 19\n#20 Club 20\n")
    assert "playoff" not in report.lower()


@pytest.mark.parametrize("ended_at,resolved", [(NOW, True), (NOW + timedelta(hours=1), False)])
def test_prepare_takes_early_finalists_from_semifinals_ended_by_the_event(monkeypatch, ended_at, resolved):
    profile = COMPETITION_PROFILES[ids.BRASILEIRAO]
    semifinal = TournamentFinalEvidence(ids.COPA_DO_BRASIL, 2026, "final_future", home=identity(2),
                                        away=identity(16), finalists_known_at=ended_at)
    # The final was played after the evaluated event, so only the semifinals were known then.
    played_later = replace(cup(2, ids.COPA_DO_BRASIL), starts_at=NOW + timedelta(days=7))
    calls = []
    monkeypatch.setattr(qualification_preparation, "db_manager",
                        SimpleNamespace(get_session=lambda: nullcontext(None)))
    monkeypatch.setattr(qualification_preparation, "read_tournament_finals", lambda *_a, **_k: (played_later,))
    monkeypatch.setattr(qualification_preparation, "read_semifinal_finalists",
                        lambda *args, **kwargs: calls.append(args[1:]) or semifinal)
    competition = replace(
        _configured_event("laliga").competition,
        source_unique_tournament_id=ids.BRASILEIRAO.source_unique_tournament_id,
        source_tournament_id=ids.BRASILEIRAO.source_tournament_id,
        competitive_rules=profile,
    )
    event = SimpleNamespace(event_id=1000, season_year=2026, starts_at=NOW)
    outcome = qualification_preparation.prepare_qualification(
        event, competition, SimpleNamespace(current_standings=table(games=38)), as_of=NOW,
    ).berth_allocation

    assert calls == [(ids.COPA_DO_BRASIL, 2026, NOW)]
    cup_berths = [b for b in outcome.berths if b.source == ids.COPA_DO_BRASIL]
    assert all((b.tournament_final_evidence == semifinal) is resolved for b in cup_berths)
    assert all((b.participant is not None) is resolved for b in cup_berths)


def add_semifinals(session, identity, legs):
    """Store (home, away, home score, away score) semifinal legs, one per day from FINAL."""
    competition = session.get(Competition, 77)
    competition.source_unique_tournament_id = identity.source_unique_tournament_id
    competition.source_tournament_id = identity.source_tournament_id
    session.add_all(Participant(participant_id=600 + n, source="sofascore", source_participant_id=n, name=f"Club {n}")
                    for n in (3, 4))
    session.flush()
    for index, (home, away, home_score, away_score) in enumerate(legs):
        event = Event(id=91000 + index, slug="semi", starts_at=FINAL + timedelta(days=index),
                      sport="Football", competition="Cup", home_team="A", away_team="B",
                      season_id=104108, round="semifinal", home_participant_id=home,
                      away_participant_id=away, competition_id=77)
        session.add(event)
        session.flush()
        session.add(Result(event_id=event.id, home_score=home_score, away_score=away_score,
                           home_sets="", away_sets=""))
    session.flush()


def semifinal_finalists(session, league, identity, as_of=NOW, **kwargs):
    formats = COMPETITION_PROFILES[league].qualification_sources.knockout_formats_in(2026)
    evidence = read_semifinal_finalists(session, identity, 2026, as_of, read_at=as_of,
                                        knockout_format=formats.get(identity), **kwargs)
    return evidence and {evidence.home, evidence.away}


def test_semifinal_finalists_come_from_decided_ties(session):
    # Club 1 wins 2-1 on aggregate and club 3 wins 3-1.
    add_semifinals(session, ids.COPA_DO_BRASIL,
                   [(515, 509, 1, 0), (603, 604, 2, 0), (509, 515, 1, 1), (604, 603, 1, 1)])

    assert semifinal_finalists(session, ids.BRASILEIRAO, ids.COPA_DO_BRASIL) == {identity(1), identity(3)}
    assert semifinal_finalists(session, ids.BRASILEIRAO, ids.COPA_DO_BRASIL, FINAL + timedelta(days=3)) is None
    # Second legs are stored after the first ones: a first leg alone never decides a tie.
    session.execute(Event.__table__.delete().where(Event.id >= 91002))
    assert semifinal_finalists(session, ids.BRASILEIRAO, ids.COPA_DO_BRASIL) is None


@pytest.mark.parametrize("ranks,expected", [
    ({identity(3): 6, identity(4): 2}, {identity(1), identity(4)}),
    ({identity(3): None, identity(4): None}, None),
])
def test_level_liga_mx_semifinal_goes_to_the_higher_table_position(session, ranks, expected):
    add_semifinals(session, ids.LIGA_MX_APERTURA_PLAYOFFS,
                   [(515, 509, 1, 0), (603, 604, 0, 0), (509, 515, 1, 1), (604, 603, 1, 1)])
    read = lambda **kwargs: semifinal_finalists(
        session, ids.LIGA_MX_CLAUSURA, ids.LIGA_MX_APERTURA_PLAYOFFS, **kwargs)

    assert read(seeding_ranks=lambda: ranks) == expected
    assert read() is None


@pytest.mark.parametrize("year,completion,cutoff,direct,qualifier,europa,conference", [
    (2025, 1.0, "2026-05-23", [1], [2], 3, 4),
    (2025, 1.0, "2026-05-25", [1, 2], [], 3, 4),
    (2026, 0.408, "2026-12-16", [1, 2], [3], 4, 5),
    (2026, 0.85, "2027-05-01", [1, 2, 3], [4], 5, 6),
])
def test_portugal_access_and_eps_by_edition(year, completion, cutoff, direct, qualifier, europa, conference):
    identity = ids.LIGA_PORTUGAL
    base = get_competition_profile(identity, year)
    assert base.resolve_standings_format(year, "regular_season").games_per_team == 34
    profile = european_access_at(identity, base, year, completion, datetime.fromisoformat(cutoff).replace(tzinfo=timezone.utc))
    final = replace(cup(99, ids.TACA_DE_PORTUGAL), season_year=year)
    result = allocate_berths(build_qualification_rules(profile), table_rows(table()), season_year=year,
                             profile_identity=identity, tournament_evidence=(final,))
    assert ranks_for(result, ids.UEFA_CHAMPIONS_LEAGUE) == direct
    assert ranks_for(result, ids.UEFA_CHAMPIONS_LEAGUE_QUALIFICATION) == qualifier
    assert ranks_for(result, ids.UEFA_EUROPA_LEAGUE) == [99]
    assert ranks_for(result, ids.UEFA_EUROPA_LEAGUE_QUALIFICATION) == [europa]
    assert ranks_for(result, ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION) == [conference]


def test_table_objectives_allocate_with_no_tournament_sources(monkeypatch):
    monkeypatch.setattr(qualification_preparation, "db_manager",
                        SimpleNamespace(get_session=lambda: nullcontext(None)))
    cba = COMPETITION_PROFILES[ids.CBA]
    competition = replace(
        _configured_event("laliga").competition,
        source_unique_tournament_id=ids.CBA.source_unique_tournament_id,
        source_tournament_id=ids.CBA.source_tournament_id,
        competitive_rules=cba,
    )
    event = SimpleNamespace(event_id=100, season_year=2026, starts_at=NOW)
    streak = SimpleNamespace(current_standings=table())
    report = qualification_preparation.prepare_qualification(event, competition, streak, as_of=NOW).berth_allocation
    assert report.destination_season_year == 2026
    assert [(b.table_rank, b.destination.destination_round) for b in report.berths] == [
        (rank, "quarterfinal" if rank <= 4 else "round_of_16") for rank in range(1, 13)
    ]

    # The same club can earn a domestic phase and an external berth.
    competition.competitive_rules = replace(cba, objectives=(*cba.objectives, BASE.objectives[0]))
    mixed = qualification_preparation.prepare_qualification(event, competition, streak, as_of=NOW).berth_allocation
    assert mixed.destination_season_year == 2027
    assert {b.berth_type.value for b in mixed.berths if b.participant == identity(1)} == {"TABLE", "PHASE"}
    assert "FASES DE ESTA TEMPORADA" in format_berth_allocation_for_telegram(mixed, "Liga", season_year=2026)


def read_final(session, competition, season_year, as_of):
    return read_tournament_finals(session, (competition,), season_year, as_of, read_at=NOW)[0]


@pytest.fixture
def session():
    engine = create_engine("sqlite://")
    for model in (Participant, Competition, Season, Event, Result, EventOutcomeObservation):
        model.__table__.create(engine)
    with Session(engine) as session:
        session.add_all([
            Participant(participant_id=515, source="sofascore", source_participant_id=1, name="Atlético Madrid"),
            Participant(participant_id=509, source="sofascore", source_participant_id=2, name="Real Sociedad"),
            Competition(competition_id=77, source="sofascore", source_unique_tournament_id=329,
                        source_tournament_id=150, canonical_name="Copa del Rey", display_name="Copa del Rey"),
            Season(id=82988, name="Copa del Rey 25/26", year=2025),
            Season(id=104108, name="Copa del Rey 26/27", year=2026),
        ])
        session.flush()
        session.add(Event(id=83369, slug="final", starts_at=datetime(2026, 4, 18, 19, tzinfo=timezone.utc),
                          sport="Football", competition="Copa", home_team="Atleti", away_team="Real",
                          season_id=82988, round="final", home_participant_id=515,
                          away_participant_id=509, competition_id=77))
        session.flush()
        session.add(Result(event_id=83369, home_score=2, away_score=2, winner="X",
                           home_sets="1-1-(0)+3", away_sets="2-0-(0)+4"))
        session.commit()
        yield session
    engine.dispose()


def test_83369_penalties_and_wrong_edition_are_read_only(session):
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert evidence.winner == identity(2) and evidence.decision == "penalties"
    assert evidence.event_id == 83369 and evidence.season_id == 82988
    assert read_final(session, ids.COPA_DEL_REY, 2026, NOW).status == "final_absent"
    assert session.get(Result, 83369).winner == "X"
    assert session.scalars(select(EventOutcomeObservation)).all() == []


def test_legacy_result_cannot_be_known_before_its_read(session):
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW - timedelta(days=1))
    assert evidence.status == "legacy_result_not_known_at_cutoff" and evidence.winner is None


def test_repository_accepts_a_tournament_family(session):
    family = replace(ids.COPA_DEL_REY, source_tournament_id=None)

    evidence = read_tournament_finals(session, (family,), 2025, NOW, read_at=NOW)[0]

    assert evidence.event_id == 83369
    assert evidence.winner == identity(2)


def test_repository_only_marks_finalists_known_after_the_fixture_update(session):
    event = session.get(Event, 83369)
    event.starts_at = NOW + timedelta(days=2)
    event.created_at = NOW - timedelta(days=2)
    event.updated_at = NOW - timedelta(days=1)
    session.delete(session.get(Result, event.id))
    session.flush()

    for cutoff, expected in ((NOW - timedelta(days=2), None), (NOW + timedelta(days=3), event.updated_at)):
        evidence = read_final(session, ids.COPA_DEL_REY, 2025, cutoff)
        assert evidence.finalists_known_at == expected
        assert evidence.winner is None

    late = qualification_preparation._usable_finals((evidence,), event.created_at, NOW)
    assert late[0].finalists_known_at is None


@pytest.mark.parametrize("competition,sport,scores,expected_decision", [
    (ids.LIGA_MX_APERTURA_PLAYOFFS, "Football",
     [(1, 0, None, None), (2, 1, "1-1-(0)+9", "1-0-(0)+8")], "penalties"),
    (ids.COPA_DO_BRASIL, "Football", [(0, 0, None, None), (2, 1, None, None)], "regulation"),
])
def test_multi_match_final_requires_the_decisive_leg_or_series_win(session, competition, sport, scores,
                                                                 expected_decision):
    stored_competition = session.get(Competition, 77)
    stored_competition.source_unique_tournament_id = competition.source_unique_tournament_id
    stored_competition.source_tournament_id = competition.source_tournament_id
    session.get(Event, 83369).round = "semifinal"
    session.flush()
    for index, (home_score, away_score, home_sets, away_sets) in enumerate(scores):
        home, away = (509, 515) if sport == "Football" and index == 0 else (515, 509)
        event = Event(id=90000 + index, slug="final", starts_at=FINAL + timedelta(days=index),
                      sport=sport, competition="Playoffs", home_team="A", away_team="B",
                      season_id=82988, round="final", home_participant_id=home,
                      away_participant_id=away, competition_id=77)
        session.add(event)
        session.flush()
        if index < len(scores) - 1:
            session.add(EventOutcomeObservation(
                observation_id=f"pending-final-{index}", event_id=event.id, source="sofascore",
                received_at=FINAL + timedelta(days=index, hours=2),
                payload=dict(home_score=home_score, away_score=away_score,
                             home_sets=home_sets, away_sets=away_sets, winner="1"),
            ))
        session.add(Result(event_id=event.id, home_score=home_score, away_score=away_score, winner="1",
                           home_sets=home_sets, away_sets=away_sets))
    session.flush()

    def read(as_of, knockout_formats={competition: KnockoutFormat(competition, ("final",))}):
        return read_tournament_finals(session, (competition,), 2025, as_of, read_at=NOW,
                                      knockout_formats=knockout_formats)[0]

    assert read(FINAL + timedelta(days=len(scores) - 1)).status == "final_future"
    assert read(NOW, {}).status == "final_ambiguous"
    evidence = read(NOW)
    assert evidence.winner == identity(1)
    assert evidence.decision == expected_decision


def observation(session, name, when, payload):
    session.add(EventOutcomeObservation(observation_id=name, event_id=83369, source="sofascore",
                                        received_at=when, payload=payload))
    session.flush()


def test_use_known_observation_even_if_result_and_later_observations_differ(session):
    original = {"home_score": 2, "away_score": 2, "winner": "X",
                "home_sets": "1-1-(0)+3", "away_sets": "2-0-(0)+4"}
    observation(session, "old", FINAL, original)
    observation(session, "future", NOW + timedelta(seconds=1), {"home_score": 3, "away_score": 0, "winner": "1"})
    session.get(Result, 83369).winner = "1"
    session.flush()
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert evidence.winner == identity(2)
    assert evidence.result == original


def test_future_observation_never_falls_back_to_current_result(session):
    observation(session, "future", NOW + timedelta(seconds=1), {"home_score": 3, "away_score": 0, "winner": "1"})
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert evidence.status == "no_observation_before_cutoff" and evidence.winner is None


def test_provider_observation_uses_terminal_score_and_penalties(session):
    observation(session, "raw", FINAL, {"status": {"type": "finished", "code": 120}, "winnerCode": 2,
                "homeScore": {"current": 5, "display": 2, "penalties": 3},
                "awayScore": {"current": 6, "display": 2, "penalties": 4}})
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert evidence.status == "DECIDED" and evidence.winner == identity(2)


@pytest.mark.parametrize("kind,expected", [("future", "final_future"), ("duplicate", "final_ambiguous"),
                                          ("open", "final_unfinished"), ("contradictory", "contradictory_winner")])
def test_unusable_finals_remain_pending(session, kind, expected):
    event = session.get(Event, 83369)
    if kind == "future":
        event.starts_at = NOW + timedelta(days=1)
    elif kind == "duplicate":
        session.add(Event(id=90000, slug="duplicate", starts_at=FINAL, sport="Football", competition="Copa",
                          home_team="Atleti", away_team="Real", season_id=82988, round="final", competition_id=77))
    elif kind == "open":
        event.starts_at = NOW - timedelta(hours=1)
        session.delete(session.get(Result, 83369))
    else:
        session.get(Result, 83369).winner = "1"
    session.flush()
    evidence = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert evidence.status == expected and evidence.winner is None


def test_missing_final_result_exposes_local_event_id_only_after_settlement(session):
    session.delete(session.get(Result, 83369))
    start = session.get(Event, 83369).starts_at
    during = start + timedelta(hours=1)
    assert read_final(session, ids.COPA_DEL_REY, 2025, during).status == "final_unfinished"
    unlimited = datetime(3000, 1, 1, tzinfo=timezone.utc)
    future = read_tournament_finals(session, (ids.COPA_DEL_REY,), 2025, unlimited, read_at=start)[0]
    assert future.status == "final_future"
    live = read_tournament_finals(session, (ids.COPA_DEL_REY,), 2025, unlimited, read_at=during)[0]
    assert live.status == "final_unfinished"
    missing = read_final(session, ids.COPA_DEL_REY, 2025, NOW)
    assert missing.status == "missing_result" and missing.winner is None
    allocation = allocate_berths(build_qualification_rules(BASE), table_rows(table()), season_year=2025,
                                 profile_identity=ids.LALIGA, tournament_evidence=(missing,))
    report = format_berth_allocation_for_telegram(allocation, "Liga", season_year=2026)
    assert "missing_result · event_id=83369" in report


def test_participant_identity_survives_standings_calculation():
    from modules.standings.calculator import (
        _cut_progress, _register_match_record, _finalize_standings_snapshot, _serialize_match_records,
    )
    from datetime import datetime, timezone
    record = {"event_id": 10, "startTimestamp": 1, "home_team": "Club 1", "away_team": "Club 2",
              "home_score": 1, "away_score": 0, "winner": "1", "game_total": 1,
              "home_participant_identity": asdict(identity(1)), "away_participant_identity": asdict(identity(2))}
    stats = {}
    _register_match_record(record, stats, BASE, 999)
    progress = _cut_progress(BASE, None, datetime(2027, 1, 1, tzinfo=timezone.utc), stats)
    standings = _finalize_standings_snapshot(stats, BASE, [record], progress)
    assert standings["Club 1"]["participant_identity"] == asdict(identity(1))
    assert standings["Club 2"]["participant_identity"] == asdict(identity(2))
    assert _serialize_match_records([record])[0]["home_participant_identity"] == asdict(identity(1))


def test_profiles_without_tournament_berths_do_not_read_cup_evidence(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("Only profiles with qualification berths can read final evidence")
    monkeypatch.setattr(qualification_preparation, "read_tournament_finals", unexpected)
    event = _configured_event("shl")
    before = event.competition.competitive_rules
    resolved = qualification_preparation.prepare_qualification(event.to_identity(), event.competition, None)
    assert resolved.berth_allocation is None and resolved.competitive_rules is before


def test_pipeline_captures_allocation_after_standings_and_before_calculation(session, monkeypatch):
    from contextlib import contextmanager
    from infrastructure.persistence.database import DatabaseManager
    from infrastructure.persistence.repositories import tournament_final_repository, pillar_mining_repository
    from modules.jobs.pre_start_check_job import pillar_pipeline as pipeline
    from infrastructure.persistence.repositories.pillar_mining_repository import PillarMiningRepository
    preparation = qualification_preparation

    session.add(Event(id=100, slug="current-final", starts_at=FINAL, sport="Football", competition="Copa",
                      home_team="Atleti", away_team="Real", season_id=104108, round="final",
                      competition_id=77, home_participant_id=515, away_participant_id=509))
    session.flush()
    session.add(Result(event_id=100, home_score=0, away_score=1, winner="2"))
    session.commit()
    @contextmanager
    def read_session():
        yield session
    monkeypatch.setattr(preparation, "db_manager", SimpleNamespace(get_session=read_session))
    for module in (preparation, tournament_final_repository, pipeline):
        monkeypatch.setattr(module, "utc_now", lambda: NOW)
    manager = DatabaseManager("sqlite://")
    manager.create_tables()
    monkeypatch.setattr(pipeline, "db_manager", manager)
    monkeypatch.setattr(pillar_mining_repository, "db_manager", manager)
    monkeypatch.setattr(pipeline, "_is_pillar_competition_in_scope", lambda *_: True)
    standings = table()
    event = replace(_configured_event("laliga"), season_year=2026, starts_at=NOW + timedelta(minutes=5),
                    round="regular_season", success=True)
    event.streak_analysis = SimpleNamespace(current_standings=standings,
                                           to_dict=lambda: {"current_standings": standings})
    monkeypatch.setattr(pipeline, "resolve_matchup_streak_analysis", lambda context, **_: context.streak_analysis)
    processor = pipeline.EventPillarProcessor(enabled_pillars={f"pillar_{n}": n == 1 for n in range(1, 6)})
    original_calculate = processor._calculate_p1
    def calculate(*args):
        allocation = args[1].berth_allocation
        assert allocation.berths_by_source[ids.COPA_DEL_REY].tournament_final_evidence.event_id == 100
        # No subsequent final reads are allowed once preparation is complete.
        monkeypatch.setattr(
            preparation, "read_tournament_finals", lambda *_a, **_k: pytest.fail("calculation queried finals"),
        )
        return original_calculate(*args)
    monkeypatch.setattr(processor, "_calculate_p1", calculate)
    try:
        output = processor.process_event(event)
        stored = PillarMiningRepository.get_evaluation(output["evaluation_id"])
        allocation = stored["inputs"]["p1"]["competition_context"]["berth_allocation"]
        cup_berth = next(b for b in allocation["berths"] if b["source"] and b["source"]["competition_name"] == "Copa del Rey")
        assert cup_berth["berth_type"] == "TOURNAMENT"
        assert "final" not in cup_berth
        captured_cup = cup_berth["tournament_final_evidence"]
        assert captured_cup["season_id"] == 104108
        assert allocation["table"] is None
        assert (cup_berth["source"]["competition_name"], cup_berth["table_rank"]) == ("Copa del Rey", 5)
        assert cup_berth["destination"]["destination_phase"] == "LEAGUE_PHASE"
        assert cup_berth["destination"]["qualification_path"] == "DIRECT"
        assert stored["inputs"]["p1_preparation_error"] is None
        # The stored material inputs remain stable if the operational result changes.
        before = deepcopy(stored)
        session.get(Result, 100).winner = "1"
        session.commit()
        assert PillarMiningRepository.get_evaluation(output["evaluation_id"]) == before
    finally:
        manager.engine.dispose()


def test_payload_names_competitions_and_describes_each_berth():
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]
    fa, efl = cup(2, ids.FA_CUP), cup(2, ids.EFL_CUP)
    rules, _, outcome = allocate(profile, fa, efl, profile_identity=ids.PREMIER_LEAGUE)

    assert [b.source for b in outcome.berths] == (
        [ids.PREMIER_LEAGUE] * 4 + [ids.FA_CUP, ids.PREMIER_LEAGUE, ids.EFL_CUP]
    )
    assert ids.PREMIER_LEAGUE not in outcome.berths_by_source
    assert [b["berth_type"] for b in to_json_value(outcome)["berths"]] == (
        ["TABLE"] * 4 + ["TOURNAMENT", "TABLE", "TOURNAMENT"]
    )
    assert [b.table_rank for b in outcome.berths] == [1, 2, 3, 4, 5, 6, 7]
    assert [b.issue for b in outcome.berths] == [None] * 4 + ["tournament_winner_already_qualified", None, "tournament_winner_already_qualified"]
    reallocated = outcome.berths_by_source[ids.FA_CUP]
    assert reallocated.participant == identity(5)
    assert reallocated.source.competition_name == "FA Cup"
    assert outcome.berths_by_source[ids.EFL_CUP].destination.destination_competition_identity.competition_name == (
        "UEFA Conference League, Qualification"
    )
    assert (fa.competition.competition_name, rules.tournament_berths[0].competition.competition_name) == ("FA Cup", "FA Cup")
    assert all(b.destination.destination_competition_identity.competition_name for b in outcome.berths)


def test_a_club_outside_the_table_cannot_take_two_cup_berths():
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]
    outsider = 99
    _, _, allocation = allocate(profile, cup(outsider, ids.FA_CUP), cup(outsider, ids.EFL_CUP))

    holders = [b.participant for b in allocation.berths if b.participant]
    assert len(holders) == len(set(holders))
    assert allocation.berths_by_source[ids.FA_CUP].participant == identity(outsider)
    efl = allocation.berths_by_source[ids.EFL_CUP]
    assert (efl.participant, efl.issue) == (identity(6), "tournament_winner_already_qualified")


def test_issue_is_empty_for_plain_assignments_and_names_what_a_berth_waits_on():
    profile = COMPETITION_PROFILES[ids.PREMIER_LEAGUE]

    nothing_played = allocate(profile)[2]
    assert [b.issue for b in nothing_played.berths] == [
        None, None, None, None, "final_absent", "earlier_berth_pending", "final_absent",
    ]

    # The EFL Cup is decided, but the FA Cup berth ahead of it is still pending.
    efl_only = allocate(profile, cup(12, ids.EFL_CUP))[2]
    efl = efl_only.berths_by_source[ids.EFL_CUP]
    assert (efl.resolution, efl.issue, efl.table_rank) == (BerthResolution.PROJECTED, "earlier_berth_pending", 12)


def test_a_profile_cannot_repeat_a_tournament():
    berth, = BASE.qualification_sources.tournament_berths
    with pytest.raises(ValueError, match="only one berth per destination"):
        QualificationSources(tournament_berths=(berth, berth))


def test_nhl_wild_cards_skip_clubs_already_in_their_division_top_three():
    from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_phase_berths
    from modules.competition.standings_rows import TableRow
    from modules.competition.rule_terms import RankingScope

    atlantic, metropolitan = [f"A{i}" for i in range(1, 9)], [f"M{i}" for i in range(1, 9)]
    conference = [*atlantic[:4], *metropolitan[:4], *atlantic[4:], *metropolitan[4:]]
    tables = {
        RankingScope.DIVISION: tuple(TableRow(team, rank, ranking_order=rank, ranking_group=group)
                                     for group, teams in (("atlantic", atlantic), ("metropolitan", metropolitan))
                                     for rank, team in enumerate(teams, start=1)),
        RankingScope.CONFERENCE: tuple(TableRow(team, rank, ranking_order=rank, ranking_group="eastern")
                                       for rank, team in enumerate(conference, start=1)),
    }

    def rank_pool(rows):
        return [replace(row, rank=rank) for rank, row in enumerate(rows, start=1)]

    rules = build_qualification_rules(COMPETITION_PROFILES[ids.NHL]).phase_berths
    berths = allocate_phase_berths(rules, tables, ids.NHL, rank_pool=rank_pool, season_complete=True)
    assert [(b.participant, b.table_rank, b.seed) for b in berths if b.ranking_group == "eastern"] == [
        ("A4", 4, 1), ("M4", 8, 2),
    ]
    assert {b.resolution for b in berths} == {BerthResolution.CONFIRMED}


def test_division_winner_objectives_cannot_omit_the_division_grouping():
    nfl = COMPETITION_PROFILES[ids.NFL]
    with pytest.raises(ValueError, match="require divisions"):
        replace(nfl, group_structure=replace(nfl.group_structure, division_sizes=()))


def test_mlb_seeds_division_winners_before_the_wild_cards_in_each_league():
    leagues = {
        "AL": ("Tampa Bay Rays", "New York Yankees", "Boston Red Sox", "Cleveland Guardians",
               "Chicago White Sox", "Houston Astros", "Texas Rangers"),
        "NL": ("Milwaukee Brewers", "Los Angeles Dodgers", "Atlanta Braves", "San Diego Padres",
               "Chicago Cubs", "Philadelphia Phillies", "Arizona Diamondbacks"),
    }
    divisions = {"AL": ("East", "East", "East", "Central", "Central", "West", "West"),
                 "NL": ("Central", "West", "East", "West", "Central", "East", "West")}
    standings = {
        name: {"division": f"{league} {divisions[league][rank - 1]}",
               "group": league, "wins": 100 - rank, "points": 100 - rank, "games_played": 162,
               "season_completion_ratio": 1.0, "standings_policy": "closing_projection",
               "participant_identity": identity(index * 10 + rank)}
        for index, (league, names) in enumerate(leagues.items(), start=1)
        for rank, name in enumerate(names, start=1)
    }
    competition = Competition(
        competition_id=129, source="sofascore",
        source_unique_tournament_id=11205, source_tournament_id=None,
        display_name="MLB", canonical_name="MLB",
    )
    context = replace(build_competition_context(competition), competitive_rules=COMPETITION_PROFILES[ids.MLB])
    event = SimpleNamespace(season_year=2026)
    streak = SimpleNamespace(current_standings=standings)
    outcome = qualification_preparation.prepare_qualification(event, context, streak, as_of=NOW)
    berths = outcome.berth_allocation.berths
    assert {b.resolution for b in berths} == {BerthResolution.CONFIRMED}
    assert [(b.seed, b.participant.source_participant_name) for b in berths if b.ranking_group == "al"] == [
        (1, "Tampa Bay Rays"), (2, "Cleveland Guardians"), (3, "Houston Astros"),
        (4, "New York Yankees"), (5, "Boston Red Sox"), (6, "Chicago White Sox"),
    ]
    assert [b.participant.source_participant_name for b in berths if b.ranking_group == "nl"] == list(leagues["NL"][:6])
    assert all(b.destination.destination_round == ("quarterfinal" if b.seed <= 2 else "wild_card_round") for b in berths)
    assert next(b.table_rank for b in berths if b.participant.source_participant_name == "Houston Astros") == 6
    report = format_berth_allocation_for_telegram(outcome.berth_allocation, "MLB", season_year=2026)
    wild_card_al = report.split("<b>MLB Postseason (wild_card_round) · AL</b>\n", 1)[1]
    assert wild_card_al.split("\n\n", 1)[0].splitlines() == [
        "#2 New York Yankees · sembrado 4 ✓",
        "#3 Boston Red Sox · sembrado 5 ✓",
        "#5 Chicago White Sox · sembrado 6 ✓",
        "#6 Houston Astros · sembrado 3 ✓",
    ]


@pytest.mark.parametrize("identity_, expected, absent", [
    (ids.SERIE_A, ["DESCENSO DIRECTO (proyección)</b>\n#18 Club 18\n#19 Club 19\n#20 Club 20\n"], "PLAYOFF"),
    (ids.BUNDESLIGA, ["PLAYOFF DE DESCENSO (proyección)</b>\n#16 Club 16\n", "DESCENSO DIRECTO (proyección)</b>\n#17 Club 17\n#18 Club 18\n"], None),
])
def test_relegation_zones_only_listed_when_profile_defines_them(identity_, expected, absent):
    profile = get_competition_profile(identity_, 2026)
    standings = table()
    zones = division_retention_table_zones(profile, standings)
    allocation = BerthAllocation(destination_season_year=2027, berths=(), table=table_rows(standings))
    report = format_berth_allocation_for_telegram(
        allocation, "Liga", season_year=2026, retention_zones=zones, relegation_projected=True,
    )
    for text in expected:
        assert text in report
    if absent:
        assert absent not in report
