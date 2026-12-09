from modules.competition import competition_ids as ids
from modules.competition.berth_allocation_engine.models import AllocatedBerth, BerthAllocation, QualificationDestination
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.competition.competitive_boundaries import CHASE, DEFEND, team_boundaries
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.rule_terms import AccessPath, BerthResolution, BerthType, DestinationPhase, RankingIssue

LALIGA = COMPETITION_PROFILES[ids.LALIGA]
UCL = QualificationDestination(ids.UEFA_CHAMPIONS_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)
UEL = QualificationDestination(ids.UEFA_EUROPA_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)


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
