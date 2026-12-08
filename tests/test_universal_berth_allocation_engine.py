"""Unit tests for the Universal Berth Allocation Engine and Relegation Engine."""

from datetime import datetime, timezone

from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_berths
from modules.competition.berth_allocation_engine.models import (
    BerthResolution,
    QualificationDestination,
    QualificationRules,
    TableBerthRule,
    TournamentBerthRule,
)
from modules.competition.berth_allocation_engine.relegation_engine import resolve_relegation
from modules.competition.final_outcome import TournamentFinalEvidence, ParticipantIdentity
from modules.competition.rule_terms import DestinationPhase, QualificationPath, RankingScope, SelectionMethod
from modules.competition.standings_rows import TableRow
from modules.competition.competitive_rules import RankSelection
from modules.competition.season_aggregate import SeasonStanding


UCL_DEST = QualificationDestination(
    destination_phase=DestinationPhase.GROUP_STAGE,
    qualification_path=QualificationPath.DIRECT,
)
UEL_DEST = QualificationDestination(
    destination_phase=DestinationPhase.GROUP_STAGE,
    qualification_path=QualificationPath.DIRECT,
)
FA_CUP_ID = CompetitionIdentity(source="sofascore", source_unique_tournament_id=19)


def make_standing(club_id: int, rank: int, points: float) -> SeasonStanding:
    p = ParticipantIdentity(source="sofascore", source_participant_id=club_id, source_participant_name=f"Club {club_id}")
    return SeasonStanding(
        participant=p,
        name=f"Club {club_id}",
        rank=rank,
        points=points,
        games_played=38,
        wins=10,
        draws=5,
        losses=5,
        goals_for=30,
        goals_against=20,
        goal_diff=10,
        ranking_reason=None,
    )


def test_premier_league_standard_berths_without_cup_evidence():
    standings = [make_standing(i, rank=i, points=100 - i * 2) for i in range(1, 10)]
    rules = QualificationRules(
        destination_season_offset=1,
        tournament_berths=(
            TournamentBerthRule(
                destination=UEL_DEST,
                competition=FA_CUP_ID,
                reallocate_to_table=True,
            ),
        ),
        table_berths=(
            TableBerthRule(
                places=4,
                destination=UCL_DEST,
            ),
            TableBerthRule(
                places=1,
                destination=UEL_DEST,
            ),
        ),
    )

    outcome = allocate_berths(rules, standings, season_year=2026, profile_identity=CompetitionIdentity(17, 1))

    # FA cup final is absent -> pending
    assert outcome.berths_by_source[FA_CUP_ID].resolution == BerthResolution.UNRESOLVED
    assert outcome.berths_by_source[FA_CUP_ID].participant is None

    # Table berths are projected from the current table
    assert outcome.berths[1].participant.source_participant_id == 1
    assert outcome.berths[1].resolution == BerthResolution.PROJECTED
    assert outcome.berths[4].participant.source_participant_id == 4
    assert outcome.berths[5].participant.source_participant_id == 5


def test_cup_winner_already_qualified_reallocates_to_table():
    standings = [make_standing(i, rank=i, points=100 - i * 2) for i in range(1, 10)]
    rules = QualificationRules(
        destination_season_offset=1,
        tournament_berths=(
            TournamentBerthRule(
                destination=UEL_DEST,
                competition=FA_CUP_ID,
                reallocate_to_table=True,
            ),
        ),
        table_berths=(
            TableBerthRule(
                places=4,
                destination=UCL_DEST,
            ),
            TableBerthRule(
                places=1,
                destination=UEL_DEST,
            ),
        ),
    )

    # Winner of FA Cup is Club 1.
    # In tournament allocation, Club 1 gets the tournament slot (first berth).
    cup_evidence = TournamentFinalEvidence(
        competition=FA_CUP_ID,
        season_year=2026,
        status="DECIDED",
        winner=ParticipantIdentity("sofascore", 1),
    )

    outcome = allocate_berths(
        rules,
        standings,
        season_year=2026, profile_identity=CompetitionIdentity(17, 1),
        tournament_evidence=[cup_evidence],
    )

    # FA cup berth goes to Club 1
    assert outcome.berths_by_source[FA_CUP_ID].participant.source_participant_id == 1
    assert outcome.berths_by_source[FA_CUP_ID].resolution == BerthResolution.CONFIRMED

    # Because Club 1 already has a berth, the table berths advance down:
    # the first table berth goes to Club 2!
    assert outcome.berths[1].participant.source_participant_id == 2
    assert outcome.berths[4].participant.source_participant_id == 5
    assert outcome.berths[5].participant.source_participant_id == 6


def test_scoped_rank_ranges_keep_their_destination_before_overall_remaining_places():
    standings = [make_standing(club_id, rank=club_id, points=100 - club_id) for club_id in range(1, 7)]
    rules = QualificationRules(table_berths=(
        TableBerthRule(UCL_DEST, 2, RankSelection(
            rank_start=2, rank_end=2, ranking_scope=RankingScope.GROUP, places=2,
        )),
        TableBerthRule(UEL_DEST, 2),
    ))
    group_rows = tuple(
        TableRow(row.participant, rank, ranking_order=rank, ranking_group=group)
        for group, members in (("north", standings[:3]), ("south", standings[3:]))
        for rank, row in enumerate(members, start=1)
    )

    outcome = allocate_berths(
        rules, standings, season_year=2026, profile_identity=CompetitionIdentity(999, source="test"),
        scoped_standings={RankingScope.GROUP: group_rows},
    )

    assert [berth.participant.source_participant_id for berth in outcome.berths] == [2, 5, 1, 3]
    assert [berth.destination for berth in outcome.berths] == [UCL_DEST, UCL_DEST, UEL_DEST, UEL_DEST]
    assert [berth.table_rank for berth in outcome.berths] == [2, 2, 1, 3]
    assert [berth.ranking_group for berth in outcome.berths] == ["north", "south", None, None]


def test_interacting_finals_keep_variable_clubs_pending_and_a_stable_table_club():
    standings = [make_standing(i, rank=i, points=100 - i * 2) for i in range(1, 5)]
    competitions = (FA_CUP_ID, CompetitionIdentity(source="sofascore", source_unique_tournament_id=21))
    rules = QualificationRules(
        tournament_berths=tuple(TournamentBerthRule(UEL_DEST, cup, reallocate_to_table=True)
                                for cup in competitions),
        table_berths=(TableBerthRule(UCL_DEST, 1),),
        early_resolution_tournaments=competitions,
    )
    finals = tuple(TournamentFinalEvidence(
        cup, 2026, "final_future", home=standings[0].participant, away=standings[1].participant,
        finalists_known_at=datetime(2026, 5, 1, tzinfo=timezone.utc),
    ) for cup in competitions)

    outcome = allocate_berths(
        rules, standings, season_year=2026, profile_identity=CompetitionIdentity(17, 1),
        tournament_evidence=finals,
    )

    assert [b.resolution for b in outcome.berths] == [
        BerthResolution.UNRESOLVED, BerthResolution.UNRESOLVED, BerthResolution.PROJECTED,
    ]
    assert [b.participant for b in outcome.berths] == [None, None, standings[2].participant]


def test_stable_assignment_can_move_between_slots_with_the_same_destination():
    standings = [make_standing(i, rank=i, points=100 - i * 2) for i in range(1, 5)]
    rules = QualificationRules(
        tournament_berths=(TournamentBerthRule(UEL_DEST, FA_CUP_ID),),
        table_berths=(TableBerthRule(UCL_DEST, 2),),
        early_resolution_tournaments=(FA_CUP_ID,),
    )
    final = TournamentFinalEvidence(
        FA_CUP_ID, 2026, "final_future", home=standings[0].participant, away=standings[2].participant,
        finalists_known_at=datetime(2026, 5, 1, tzinfo=timezone.utc),
    )

    outcome = allocate_berths(
        rules, standings, season_year=2026, profile_identity=CompetitionIdentity(17, 1),
        tournament_evidence=(final,),
    )

    assert outcome.berths[0].participant is None
    assert [b.participant for b in outcome.berths[1:]].count(standings[1].participant) == 1


def test_relegation_direct_and_average():
    standings = [make_standing(i, rank=i, points=50 - i) for i in range(1, 6)]

    direct_rule = RankSelection(
        rank_start=5,
        rank_end=5,
        places=1,
        selection_method=SelectionMethod.LOWEST_POINTS,
    )
    res = resolve_relegation([direct_rule], standings)
    assert len(res.participants) == 1
    assert res.participants[0].source_participant_id == 5


def test_a_points_tie_across_the_annual_relegation_line_stays_pending_for_the_official_match():
    # Two clubs level on points at the 19th/20th line: goal difference or Fair Play does not decide
    # relegation, so the engine reports it pending and names nobody.
    standings = [make_standing(1, 1, 60), make_standing(2, 2, 40), make_standing(3, 3, 40)]
    rule = RankSelection(rank_start=3, rank_end=3, places=1, selection_method=SelectionMethod.LOWEST_POINTS)
    outcome = resolve_relegation([rule], standings)
    assert (outcome.resolution, outcome.issue, outcome.participants) == (
        "UNRESOLVED", "relegation_decider_required", ())
