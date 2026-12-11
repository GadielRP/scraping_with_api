"""Independent regression checks of M5/M7/P1 calculations at commit d9fd398.
The strict xfail is a documented modeling scope limitation, not a production fix.
"""
from __future__ import annotations

from dataclasses import replace

import pytest

from modules.competition import competition_ids as ids
from modules.competition import competitive_boundaries as cb
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.competition.rule_terms import DestinationPhase, PlayInEntry, SportingOutcome
from modules.pillars.pillar_1_team_structure.module_5 import contextual_competitive_cost_engine as m5
from modules.pillars.pillar_1_team_structure.module_7 import opponent_expectation_engine as m7
from modules.pillars.pillar_1_team_structure.side.side import _classify_m5_strength
from tests.test_competitive_boundaries import _nhl_wild_card_rows, club, phase_allocation


def test_nba_play_in_lower_uses_explicit_price_and_higher_keeps_original_price():
    profile = COMPETITION_PROFILES[ids.NBA]
    entries = {
        rule.qualification_destination.play_in_entry: rule.qualification_destination
        for rule in profile.objectives
        if rule.qualification_destination.destination_phase == DestinationPhase.PLAY_IN
    }
    assert set(entries) == {PlayInEntry.TWO_CHANCES, PlayInEntry.TWO_WINS_REQUIRED}
    upper, lower = entries[PlayInEntry.TWO_CHANCES], entries[PlayInEntry.TWO_WINS_REQUIRED]
    assert m5._outcome_value(upper, profile)[0] == pytest.approx(0.4675)
    assert m5._outcome_value(lower, profile) == (0.3, "declared")
    assert (m5._outcome_value(upper, profile)[0] - m5._outcome_value(lower, profile)[0]) == pytest.approx(0.1675)


@pytest.mark.parametrize("better,worse,gap,horizon,expected", [
    (0.4675, 0.3000, 1, 2, 0.08375),  # NBA 8/9 Portland - Clippers
    (0.4675, 0.3000, 0, 1, 0.16750),  # NBA 8/9 Portland - Sacramento
    (0.7225, 0.4675, 1, 17, 0.24000), # NBA Miami 6/7
    (0.3000, 0.0, 7, 18, 0.18333333333333332), # NBA Milwaukee 10/11
    (0.7225, 0.0, 2, 8, 0.541875), # NHL Columbus
    (0.85, 0.7225, 2, 6, 0.085), # MLB Detroit / Toronto
])
def test_case_arithmetic_matches_reported_outputs(better, worse, gap, horizon, expected):
    assert (better - worse) * m5._calculate_urgency_factor(gap, horizon) == pytest.approx(expected)


@pytest.mark.parametrize("home,away,expected,magnitude", [
    (0.08375, 0.08375, 0.0, "LOW"),
    (0.24, 0.18333333333333332, 0.05666666666666667, "LOW"),
    (0.0, 0.541875, -0.541875, "SEVERE"),
    (0.7225, 0.085, 0.6375, "OVERRIDE"),
])
def test_fixture_pressure_sign_and_p1_m5_strength(home, away, expected, magnitude):
    edge = m5.clamp((home - away) / m5.EDGE_REFERENCE)
    assert edge == pytest.approx(expected)
    assert _classify_m5_strength(edge) == magnitude


@pytest.mark.parametrize("home,away,expected", [
    (0, 10, "INSUFFICIENT_DATA"),
    (4, 100, "INSUFFICIENT_DATA"),
    (5, 9, "DEGRADED"),
    (9, 10, "DEGRADED"),
    (10, 10, "ACTIVE"),
    (52, 52, "ACTIVE"),
])
def test_m7_valid_sample_status_transitions(home, away, expected):
    assert m7._determine_status(home, away)[0] == expected


def test_unresolved_wildcard_is_not_identical_to_known_zero_cost():
    profile = COMPETITION_PROFILES[ids.NHL]
    # A boundary that could eliminate a team and is still unknown should not
    # be priced as a resolved 0.0 even though the destination is absent.
    boundary = cb.Boundary(
        objective_type=profile.objectives[0].objective_type,
        side=cb.DEFEND,
        better_outcome=profile.objectives[0].qualification_destination,
        worse_outcome=None, rival="Los Angeles Kings", gap=2, horizon=4
    )
    priced = m5._price_boundary(boundary, profile)
    assert priced["value_issue"] == cb.UNRESOLVED_WILD_CARD_FALLBACK
    assert priced["final_cost"] is None
    assert priced["cost_upper_bound"] == pytest.approx(0.36125)


@pytest.mark.xfail(strict=True, reason="M5 explicitly supports one challenger per scenario; simultaneous challengers are not scored")
def test_joint_challenger_elimination_is_exposed_as_risk_not_false_zero():
    profile = COMPETITION_PROFILES[ids.NHL]
    # Existing regression confirms this alternative: Florida retains playoffs
    # if Toronto OR Islanders gains 3, but loses if BOTH gain 3.
    rows = _nhl_wild_card_rows(wild_card_points=94)
    florida_id = rows["Florida Panthers"]["participant_identity"]

    def has_berth(*challengers):
        scenario = {**rows}
        for name in challengers:
            scenario[name] = dict(rows[name], points=rows[name]["points"] + 3, games_played=82)
        return any(berth.participant == florida_id for berth in phase_allocation(scenario, ids.NHL, profile).berths)

    assert has_berth("Toronto Maple Leafs")
    assert has_berth("New York Islanders")
    assert not has_berth("Toronto Maple Leafs", "New York Islanders")

    allocation = phase_allocation(rows, ids.NHL, profile)
    found = cb.team_boundaries("Florida Panthers", rows, profile, allocation, games_per_team=82)
    # Desired non-silent behavior: record nonzero risk or explicit unknown in
    # case the only loss path requires *two* challengers moving.
    assert any(b.side == cb.DEFEND for b in found.boundaries) or found.unsupported
