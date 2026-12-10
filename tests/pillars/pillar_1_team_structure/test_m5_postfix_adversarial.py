"""Independent post-fix M5 checks. No production code modifications."""

import pytest

from modules.competition import competition_ids as ids
from modules.competition import competitive_boundaries as cb
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.pillars.pillar_1_team_structure.module_5 import contextual_competitive_cost_engine as m5
from tests.test_competitive_boundaries import club, phase_allocation


def test_nba_quality_cut_is_distinct_even_when_prices_are_identical():
    profile = COMPETITION_PROFILES[ids.NBA]
    play_ins = [rule.qualification_destination for rule in profile.objectives
                if rule.qualification_destination.destination_phase == "PLAY_IN"]
    assert len(play_ins) == 2
    assert play_ins[0] != play_ins[1]
    assert all(m5._outcome_value(destination, profile)[0] == pytest.approx(0.4675)
               for destination in play_ins)


def test_nhl_wild_card_fallback_still_preserves_a_reachable_berth():
    profile = COMPETITION_PROFILES[ids.NHL]
    scores = {
        "Boston Bruins": 120, "Tampa Bay Lightning": 110, "Florida Panthers": 95,
        "Toronto Maple Leafs": 93, "Montréal Canadiens": 60, "Detroit Red Wings": 55,
        "Ottawa Senators": 50, "Buffalo Sabres": 45, "Carolina Hurricanes": 125,
        "New Jersey Devils": 115, "New York Rangers": 105,
        "Washington Capitals": 98, "New York Islanders": 94,
        "Philadelphia Flyers": 70, "Pittsburgh Penguins": 65,
        "Columbus Blue Jackets": 40,
    }
    rows = {
        name: {"points": points, "games_played": 82, "conference": "Eastern",
               "participant_identity": club(index)}
        for index, (name, points) in enumerate(scores.items(), 1)
    }
    berths = phase_allocation(rows, ids.NHL, profile)
    result = cb.team_boundaries("Florida Panthers", rows, profile, berths, games_per_team=84)
    assert result.issue is None and not result.unsupported
    assert not [b for b in result.boundaries if b.side == cb.DEFEND]


@pytest.mark.xfail(strict=True, reason="Unresolved fallback is only unsupported, but the active candidate's unknown cost may be masked")
def test_unresolved_fallback_cannot_be_mistaken_for_zero_competitive_cost(monkeypatch):
    profile = COMPETITION_PROFILES[ids.NHL]
    scores = {
        "Boston Bruins": 120, "Tampa Bay Lightning": 110, "Florida Panthers": 95,
        "Toronto Maple Leafs": 93, "Montréal Canadiens": 60, "Detroit Red Wings": 55,
        "Ottawa Senators": 50, "Buffalo Sabres": 45, "Carolina Hurricanes": 125,
        "New Jersey Devils": 115, "New York Rangers": 105,
        "Washington Capitals": 98, "New York Islanders": 94,
        "Philadelphia Flyers": 70, "Pittsburgh Penguins": 65,
        "Columbus Blue Jackets": 40,
    }
    rows = {
        name: {"points": points, "games_played": 82, "conference": "Eastern",
               "participant_identity": club(index)}
        for index, (name, points) in enumerate(scores.items(), 1)
    }
    berths = phase_allocation(rows, ids.NHL, profile)
    # Model a reallocation that returns no resolvable phase slots (pending standings).
    monkeypatch.setattr(cb, "allocate_phase_berths_from_standings", lambda *a, **k: ())
    found = cb.team_boundaries("Florida Panthers", rows, profile, berths, games_per_team=84)
    assert "phase:UNRESOLVED_WILD_CARD_FALLBACK" in found.unsupported
    metrics = m5._build_team_metrics(
        team_label="HOME", team_name="Florida Panthers", standing=rows["Florida Panthers"],
        found=found, rules=profile, games_remaining=2, max_points_remaining=4,
    )
    # Unknown active defense must be unresolved, not the same as a known zero pressure.
    assert metrics["rule_reason"] == "UNRESOLVED_WILD_CARD_FALLBACK"
