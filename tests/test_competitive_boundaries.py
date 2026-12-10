from dataclasses import replace

from modules.competition import competition_ids as ids
from modules.competition.berth_allocation_engine.models import AllocatedBerth, BerthAllocation, QualificationDestination
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.competition.competitive_boundaries import CHASE, DEFEND, team_boundaries
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.rule_terms import (
    AccessPath, BerthResolution, BerthType, DestinationPhase, ObjectiveType, RankingIssue, RelegationIssue,
    SportingOutcome,
)
from modules.competition.season_aggregate import MultiseasonRecord, SeasonStanding

LALIGA = COMPETITION_PROFILES[ids.LALIGA]
UCL = QualificationDestination(ids.UEFA_CHAMPIONS_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)
UEL = QualificationDestination(ids.UEFA_EUROPA_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)
UECL = QualificationDestination(ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION, DestinationPhase.QUALIFICATION_ROUND,
                                None, AccessPath.DIRECT)


def club(number):
    return ParticipantIdentity("sofascore", number)


def standings(played=36):
    return {
        f"Club {rank}": {"rank": rank, "points": 80 - 3 * rank, "games_played": played,
                         "participant_identity": {"source": "sofascore", "source_participant_id": rank}}
        for rank in range(1, 21)
    }


def berth(rank, destination, berth_type=BerthType.TABLE, source=ids.LALIGA, holder=True, issue=None):
    return AllocatedBerth(
        club(rank) if holder else None, destination, source, BerthResolution.PROJECTED,
        issue, table_rank=rank if holder else None, berth_type=berth_type,
    )


def allocation(*berths):
    return BerthAllocation(2026, berths)


def test_a_cup_holder_is_not_a_rival_for_its_own_destination_but_chases_a_better_one():
    berths = allocation(
        berth(1, UCL), berth(2, UCL), berth(3, UEL),
        berth(5, UEL, BerthType.TOURNAMENT, ids.COPA_DEL_REY),
    )
    third = {b.side: b for b in team_boundaries("Club 3", standings(), LALIGA, berths, games_per_team=38).boundaries
             if b.outcome.startswith("UEFA")}
    # Third defends the Europa League against fourth: fifth already has it through the cup.
    assert third[DEFEND].rival == "Club 4"
    assert third[CHASE].rival == "Club 2"
    fifth = [b for b in team_boundaries("Club 5", standings(), LALIGA, berths, games_per_team=38).boundaries
             if b.outcome.startswith("UEFA")]
    # A cup winner cannot lose its place through the table; it can still climb to the Champions League.
    assert [(b.side, b.rival) for b in fifth] == [(CHASE, "Club 2")]


def test_each_boundary_carries_the_two_outcomes_it_separates():
    berths = allocation(*(berth(rank, UCL) for rank in range(1, 5)), berth(5, UEL), berth(6, UECL))

    def defended(rank):
        boundary = next(b for b in team_boundaries(f"Club {rank}", standings(), LALIGA, berths, games_per_team=38)
                        .boundaries if b.side == DEFEND and b.objective_type == ObjectiveType.COMPETITION_QUALIFICATION)
        return boundary.better_outcome, boundary.worse_outcome

    assert defended(4) == (UCL, UEL)
    assert defended(5) == (UEL, UECL)
    assert defended(6) == (UECL, SportingOutcome.NO_BERTH)


def test_nba_defends_playoffs_against_the_play_in_cut_even_if_the_threat_is_outside_both():
    playoffs = QualificationDestination(ids.NBA_PLAYOFFS, DestinationPhase.PLAYOFFS, None, AccessPath.DIRECT)
    play_in = QualificationDestination(ids.NBA_PLAY_IN, DestinationPhase.PLAY_IN, None, AccessPath.DIRECT)
    rows = {
        f"Club {rank:02d}": {
            "rank": rank, "points": 41 if 7 <= rank <= 11 else 48 - rank, "games_played": 80,
            "conference": "Eastern", "participant_identity": club(rank),
        }
        for rank in range(1, 16)
    }
    berths = allocation(*(
        replace(berth(rank, playoffs if rank <= 6 else play_in, BerthType.PHASE, ids.NBA), ranking_group="eastern")
        for rank in range(1, 11)
    ))

    def defend_playoffs():
        result = team_boundaries("Club 06", rows, COMPETITION_PROFILES[ids.NBA], berths, games_per_team=82)
        return next(boundary for boundary in result.boundaries if boundary.side == DEFEND)

    original = defend_playoffs()
    rows["A Club"] = rows.pop("Club 11")
    renamed = defend_playoffs()

    # The name can break a tie between threats. The fall from sixth to seventh still leads to the play-in.
    assert (original.rival, renamed.rival) == ("Club 07", "A Club")
    assert renamed == replace(original, rival="A Club")
    assert (renamed.better_outcome, renamed.worse_outcome, renamed.gap, renamed.horizon) == (playoffs, play_in, 1, 2)


def test_outcomes_are_told_apart_by_identity_not_by_name():
    renamed = replace(UCL, destination_competition_identity=replace(ids.UEFA_CHAMPIONS_LEAGUE, competition_name="X"))
    by_playoff = replace(UEL, qualification_path=AccessPath.PLAYOFF)
    berths = allocation(berth(1, UCL), berth(2, renamed), berth(3, UEL), berth(4, by_playoff))
    boundaries = {b.side: b for b in team_boundaries("Club 3", standings(), LALIGA, berths, games_per_team=38).boundaries
                  if b.objective_type == ObjectiveType.COMPETITION_QUALIFICATION}
    # A renamed Champions League is the same place; the same Europa League through a play-off is another.
    assert boundaries[CHASE].better_outcome == UCL and boundaries[CHASE].rival == "Club 2"
    assert (boundaries[DEFEND].better_outcome, boundaries[DEFEND].worse_outcome) == (UEL, by_playoff)


def test_a_finished_rival_is_no_threat():
    berths = allocation(berth(1, UCL), berth(2, UCL))
    rows = standings()
    rows["Club 3"]["games_played"] = 38
    second = team_boundaries("Club 2", rows, LALIGA, berths, games_per_team=38).boundaries[0]
    # Third has no games left; the threat is fourth, six points behind with six still open.
    assert (second.side, second.rival, second.gap, second.horizon) == (DEFEND, "Club 4", 6, 6)


def test_a_table_place_without_holder_leaves_the_boundaries_undetermined():
    berths = allocation(
        berth(1, UCL), berth(2, UCL, holder=False, issue=RankingIssue.OFFICIAL_TIEBREAK_PENDING),
    )
    result = team_boundaries("Club 4", standings(), LALIGA, berths, games_per_team=38)
    assert result.issue == "OFFICIAL_TIEBREAK_PENDING"
    assert result.boundaries == ()


ARGENTINA = COMPETITION_PROFILES[ids.ARGENTINA_CLAUSURA]
# The annual ladders alone: the group playoffs are measured as in any other table.
ANNUAL_ONLY = replace(ARGENTINA, objectives=tuple(
    rule for rule in ARGENTINA.objectives if rule.objective_type != ObjectiveType.PHASE_QUALIFICATION
))
LIBERTADORES = QualificationDestination(ids.CONMEBOL_LIBERTADORES, DestinationPhase.GROUP_STAGE, None, AccessPath.DIRECT)


def argentina(annual_played=29):
    """Thirty clubs with three Clausura games left; the annual table carries the full Apertura."""
    rows = {f"Club {rank}": {"rank": 1, "points": 20, "games_played": 13,
                             "participant_identity": {"source": "sofascore", "source_participant_id": rank}}
            for rank in range(1, 31)}
    table = tuple(
        SeasonStanding(club(rank), f"Club {rank}", rank, 100 - 3 * rank, annual_played, 0, 0, 0, 0, 0, 0, None)
        for rank in range(1, 31)
    )
    # Club 30 has the lowest average, then Club 29: 1.0 and 1.1 points per game over 60 games.
    records = tuple(MultiseasonRecord(club(rank), {29: 66, 30: 60}.get(rank, 120), 60) for rank in range(1, 31))
    return rows, BerthAllocation(2027, (berth(1, LIBERTADORES, source=ids.ARGENTINA_CLAUSURA),
                                        berth(2, LIBERTADORES, source=ids.ARGENTINA_CLAUSURA)),
                                 table=table, multiseason_records=records)


def test_annual_ladders_use_the_annual_table_and_the_average():
    rows, berths = argentina()
    third = team_boundaries("Club 3", rows, ANNUAL_ONLY, berths, games_per_team=16).boundaries
    chase = next(b for b in third if b.objective_type == ObjectiveType.COMPETITION_QUALIFICATION)
    # The tournament table has every club level; the annual table decides the Libertadores.
    assert (chase.side, chase.rival, chase.gap, chase.horizon, chase.table) == (CHASE, "Club 2", 3, 9, "annual")

    last = [b for b in team_boundaries("Club 30", rows, ANNUAL_ONLY, berths, games_per_team=16).boundaries
            if b.objective_type == ObjectiveType.DIVISION_RETENTION]
    # Club 30 goes down on average, so the annual relegation passes to Club 29 and leaves Club 30 out.
    assert [b.table for b in last] == ["multiseason_average"]
    average = last[0]
    # Points Club 30 needs, over its 63 games, to reach Club 29's average if Club 29 adds nothing: 66/63 * 63 - 60.
    assert (average.rival, average.gap, average.horizon, average.table) == ("Club 29", 6, 9, "multiseason_average")
    annual = next(b for b in team_boundaries("Club 29", rows, ANNUAL_ONLY, berths, games_per_team=16).boundaries
                  if b.table == "annual" and b.objective_type == ObjectiveType.DIVISION_RETENTION)
    assert (annual.side, annual.better_outcome, annual.worse_outcome, annual.rival) == (
        CHASE, SportingOutcome.DIVISION_RETAINED, SportingOutcome.DIRECT_RELEGATION, "Club 28")


def test_a_tie_at_a_relegation_cut_leaves_the_boundary_undetermined():
    rows, berths = argentina()
    # Clubs 29 and 30 share the lowest average: the regulations call for a decider, not the alphabet.
    records = tuple(replace(record, points=60) if record.participant == club(29) else record
                    for record in berths.multiseason_records)
    result = team_boundaries("Club 3", rows, ANNUAL_ONLY, replace(berths, multiseason_records=records),
                             games_per_team=16)
    assert result.issue == RelegationIssue.AVERAGE_RELEGATION_DECIDER_REQUIRED
    assert result.boundaries == ()


def test_an_incomplete_annual_table_leaves_its_ladders_out():
    rows, berths = argentina(annual_played=20)
    result = team_boundaries("Club 3", rows, ANNUAL_ONLY, berths, games_per_team=16)
    assert result.issue is None and result.boundaries == ()
    assert result.unsupported == (
        "external:season_aggregate:INCOMPLETE_ANNUAL_TABLE",
        "retention:LOWEST_POINTS_AVERAGE:MULTISEASON_RECORD:INCOMPLETE_ANNUAL_TABLE",
        "retention:LOWEST_POINTS:SEASON_AGGREGATE:INCOMPLETE_ANNUAL_TABLE",
    )
