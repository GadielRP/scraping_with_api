from dataclasses import replace
from types import SimpleNamespace

from modules.standings.calculator import (
    _build_team_standing_payload, _create_team_stats, _finalize_team_stats,
)
from tests.competition_fixtures import profile as get_competition_profile, reference_year, with_identity
from modules.pillars.pillar_1_team_structure.competition_context_resolver import resolve_p1_competition_context
from tests.pillars.pillar_1_team_structure.test_module_5_late_season import _event, _calculate_m5, participant


def _resolved_event(cid):
    # An event of the profile's reference edition.
    event = replace(_event(), season_year=reference_year(get_competition_profile(cid)))
    event.competition = with_identity(event.competition, cid)
    event.competition = resolve_p1_competition_context(event.to_identity(), event.competition)
    return event


def test_ahl_payload_exposes_division_and_scoring_preserves_overtime_loss_point():
    profile = get_competition_profile(554)
    stats = _create_team_stats("North")
    stats.update(division="North", conference="Eastern", wins=2, ot_so_wins=1, losses=1, ot_losses=1, games_played=3)
    _finalize_team_stats(stats, profile)
    payload = _build_team_standing_payload(stats, {"position": 1}, profile, "North")
    assert payload["division"] == "North"
    assert payload["conference"] == "Eastern"
    assert payload["points"] == 5


def test_ahl_sixth_qualifies_in_north_but_not_atlantic():
    table = {}
    for division, size in (("Atlantic", 7), ("North", 8), ("Central", 7), ("Pacific", 10)):
        for rank in range(1, size + 1):
            name = ("Valencia" if division == "North" and rank == 6 else
                    "Real Sociedad" if division == "Atlantic" and rank == 6 else f"{division}{rank}")
            table[name] = dict(rank=rank, points=100 - rank * 3, games_played=65, division=division,
                               participant_identity=participant(len(table) + 1))
    result = _calculate_m5(SimpleNamespace(current_standings=table), _resolved_event(554))
    assert result.raw["m5_status"] == "ACTIVE"
    # Sixth holds the last North place; sixth in the Atlantic, where five qualify, chases fifth.
    assert (result.raw["home"]["boundary_side"], result.raw["home"]["rival"]) == ("DEFEND", "North7")
    assert result.raw["home"]["points_cutoff"] == 79
    assert (result.raw["away"]["boundary_side"], result.raw["away"]["rival"]) == ("CHASE", "Atlantic5")
    for row in table.values():
        row.pop("division")
    result = _calculate_m5(SimpleNamespace(current_standings=table), _resolved_event(554))
    assert result.raw["m5_status_reason"] == "MISSING_BERTH_ALLOCATION"


def test_mls_direct_and_wild_card_match_use_the_correct_conference():
    table = {}
    # Odd and even points keep the league-wide table, used for CONCACAF places, free of ties.
    for offset, conference in enumerate(("Eastern", "Western")):
        for rank in range(1, 16):
            name = ("Valencia" if conference == "Eastern" and rank == 7 else
                    "Real Sociedad" if conference == "Western" and rank == 8 else f"{conference}{rank}")
            table[name] = dict(rank=rank, points=100 - offset - rank * 2, games_played=30, conference=conference,
                               participant_identity=participant(len(table) + 1))
    result = _calculate_m5(SimpleNamespace(current_standings=table), _resolved_event(76))
    assert result.raw["m5_status"] == "ACTIVE"

    def defended(side):
        return {b["outcome"] for b in result.raw[side]["boundaries"]
                if b["objective_type"] == "PHASE_QUALIFICATION" and b["boundary_side"] == "DEFEND"}
    # Seventh in the East holds a direct playoff place; eighth in the West holds a play-in place.
    assert any("PLAYOFFS" in outcome for outcome in defended("home"))
    assert any("PLAY_IN" in outcome for outcome in defended("away"))


def test_cba_classification_points_make_its_declared_retention_computable():
    # CBA ranks by classification points (2 per win, 1 per ordinary loss), a metric M5 supports.
    names = {19: "Valencia", 20: "Real Sociedad"}
    table = {names.get(rank, f"Club {rank}"): dict(rank=rank, points=100 - 2 * rank, games_played=40,
                                                   participant_identity=participant(rank))
             for rank in range(1, 21)}
    result = _calculate_m5(SimpleNamespace(current_standings=table), _resolved_event(174))
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["home"]["objective_type"] == "DIVISION_RETENTION"
    assert result.raw["home"]["worse_outcome"] == "RELEGATION_PLAYOFF"
