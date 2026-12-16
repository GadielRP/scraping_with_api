from dataclasses import replace

import pytest

from modules.competition import competition_ids as ids
from modules.competition import competitive_boundaries
from modules.competition.berth_allocation_engine.models import AllocatedBerth, BerthAllocation, QualificationDestination
from modules.competition.berth_allocation_engine.phase_standings import allocate_phase_berths_from_standings
from modules.competition.competition_profiles import COMPETITION_PROFILES, get_competition_profile
from modules.competition.competitive_boundaries import CHASE, DEFEND, team_boundaries
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import (
    AccessPath, BerthResolution, BerthType, CompetitionRound, DestinationPhase, ObjectiveType, PlayInEntry,
    RankingIssue, RelegationIssue,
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


def phase_allocation(rows, identity, rules):
    phase_rules = build_qualification_rules(rules).phase_berths
    return allocation(*allocate_phase_berths_from_standings(phase_rules, rules, identity, rows))


def test_nba_eighth_and_ninth_dispute_different_play_in_entries():
    rules = COMPETITION_PROFILES[ids.NBA]
    rows = {
        f"{conference} {rank}": {
            "rank": rank, "points": 50 - rank, "wins": 50 - rank, "games_played": 80,
            "conference": conference, "participant_identity": club(offset + rank),
        }
        for offset, conference in ((0, "Eastern"), (15, "Western"))
        for rank in range(1, 16)
    }
    berths = phase_allocation(rows, ids.NBA, rules)

    for team, side, rival in (("Eastern 8", DEFEND, "Eastern 9"), ("Eastern 9", CHASE, "Eastern 8")):
        boundary = next(b for b in team_boundaries(team, rows, rules, berths, games_per_team=82).boundaries
                        if b.side == side)
        better, worse = boundary.better_outcome, boundary.worse_outcome
        assert (boundary.rival, boundary.gap, boundary.horizon) == (rival, 1, 2)
        assert better.destination_competition_identity == worse.destination_competition_identity == ids.NBA_PLAY_IN
        assert (better.play_in_entry, worse.play_in_entry) == (PlayInEntry.TWO_CHANCES, PlayInEntry.TWO_WINS_REQUIRED)


def _nhl_wild_card_rows(wild_card_points=94):
    scores = {
        "Boston Bruins": 120, "Tampa Bay Lightning": 110, "Florida Panthers": 95, "Toronto Maple Leafs": 93,
        "Montréal Canadiens": 60, "Detroit Red Wings": 55, "Ottawa Senators": 50, "Buffalo Sabres": 45,
        "Carolina Hurricanes": 125, "New Jersey Devils": 115, "New York Rangers": 105,
        "Washington Capitals": 98, "New York Islanders": wild_card_points, "Philadelphia Flyers": 70,
        "Pittsburgh Penguins": 65, "Columbus Blue Jackets": 40,
    }
    return {
        name: {"points": points, "games_played": 80, "conference": "Eastern",
               "division": "Atlantic" if index <= 8 else "Metropolitan", "participant_identity": club(index)}
        for index, (name, points) in enumerate(scores.items(), 1)
    }


@pytest.mark.parametrize("wild_card_points, loses_berth", [(94, False), (97, True)])
def test_nhl_defense_uses_the_reallocated_wild_cards(wild_card_points, loses_berth):
    rules = COMPETITION_PROFILES[ids.NHL]
    rows = _nhl_wild_card_rows(wild_card_points)
    berths = phase_allocation(rows, ids.NHL, rules)
    found = team_boundaries("Florida Panthers", rows, rules, berths, games_per_team=82)
    assert found.issue is None and not found.unsupported
    defenses = [b for b in found.boundaries if b.side == DEFEND]
    if loses_berth:
        boundary, = defenses
        assert (boundary.rival, boundary.worse_outcome, boundary.gap, boundary.horizon) == (
            "Toronto Maple Leafs", SportingOutcome.NO_BERTH, 2, 4,
        )
    else:
        assert not defenses


def test_unresolved_wild_card_fallback_preserves_the_open_boundary(monkeypatch):
    rules = COMPETITION_PROFILES[ids.NHL]
    rows = _nhl_wild_card_rows()
    berths = phase_allocation(rows, ids.NHL, rules)
    monkeypatch.setattr(competitive_boundaries, "allocate_phase_berths_from_standings", lambda *_a, **_k: ())

    found = team_boundaries("Florida Panthers", rows, rules, berths, games_per_team=82)

    boundary, = found.boundaries
    assert boundary.side == DEFEND and boundary.worse_outcome is None
    assert (boundary.rival, boundary.gap, boundary.horizon) == ("Toronto Maple Leafs", 2, 4)
    assert found.unsupported == ("phase:UNRESOLVED_WILD_CARD_FALLBACK",)


def test_two_nhl_challengers_can_exhaust_a_wild_card_fallback_together():
    rules = COMPETITION_PROFILES[ids.NHL]
    rows = _nhl_wild_card_rows()
    florida = rows["Florida Panthers"]["participant_identity"]

    def keeps_place(*challengers):
        scenario = {**rows}
        for name in challengers:
            scenario[name] = dict(rows[name], points=rows[name]["points"] + 3, games_played=82)
        return any(berth.participant == florida for berth in phase_allocation(scenario, ids.NHL, rules).berths)

    assert keeps_place("Toronto Maple Leafs")
    assert keeps_place("New York Islanders")
    assert not keeps_place("Toronto Maple Leafs", "New York Islanders")


def test_mlb_wild_card_preserves_detroit_but_losing_the_bye_changes_torontos_round():
    rules = COMPETITION_PROFILES[ids.MLB]
    wins = {
        "Toronto Blue Jays": 90, "New York Yankees": 88, "Boston Red Sox": 86,
        "Seattle Mariners": 89, "Houston Astros": 84, "Detroit Tigers": 85, "Cleveland Guardians": 83,
    }
    divisions = {
        "AL East": ("Toronto Blue Jays", "New York Yankees", "Boston Red Sox", "E4", "E5"),
        "AL West": ("Seattle Mariners", "Houston Astros", "W3", "W4", "W5"),
        "AL Central": ("Detroit Tigers", "Cleveland Guardians", "C3", "C4", "C5"),
    }
    rows = {
        name: {"points": wins.get(name, 55 - index), "wins": wins.get(name, 55 - index), "games_played": 156,
               "league": "AL", "division": division, "participant_identity": club(index)}
        for index, (division, name) in enumerate(((d, n) for d, teams in divisions.items() for n in teams), 1)
    }
    berths = phase_allocation(rows, ids.MLB, rules)
    detroit = team_boundaries("Detroit Tigers", rows, rules, berths, games_per_team=162)
    assert detroit.issue is None and not detroit.unsupported
    assert not [b for b in detroit.boundaries if b.side == DEFEND]

    toronto = team_boundaries("Toronto Blue Jays", rows, rules, berths, games_per_team=162)
    bye, = [b for b in toronto.boundaries if b.side == DEFEND]
    assert (bye.rival, bye.gap, bye.horizon) == ("New York Yankees", 2, 6)
    assert bye.better_outcome.destination_round == CompetitionRound.QUARTERFINAL
    assert bye.worse_outcome.destination_round == CompetitionRound.WILD_CARD_ROUND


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


ARGENTINA = get_competition_profile(ids.ARGENTINA_CLAUSURA, 2026)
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
