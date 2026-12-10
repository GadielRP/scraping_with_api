"""Independent contract probes for M5.

These tests are deliberately isolated from production logic.  Strict xfails
document unimplemented competitive distinctions without pretending that the
current production suite proves their correctness.
"""
from __future__ import annotations

from dataclasses import replace

import pytest

from modules.competition import competition_ids as ids
from modules.competition.berth_allocation_engine.models import (
    AllocatedBerth, BerthAllocation, QualificationDestination,
)
from modules.competition.competition_group_memberships import get_team_group
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.competition.competitive_boundaries import DEFEND, team_boundaries
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.rule_terms import (
    AccessPath, BerthResolution, BerthType, DestinationPhase, GroupingMethod,
)
from modules.pillars.pillar_1_team_structure.module_5 import (
    contextual_competitive_cost_engine as m5,
)
from modules.pillars.pillar_1_team_structure.side.side import _classify_m5_strength


@pytest.mark.parametrize(
    ("edge", "expected"),
    [
        (0.0, "LOW"),
        (0.149999, "LOW"),
        (0.15, "MODERATE"),
        (0.299999, "MODERATE"),
        (0.30, "HIGH"),
        (0.449999, "HIGH"),
        (0.45, "SEVERE"),
        (0.599999, "SEVERE"),
        (0.60, "OVERRIDE"),
        (-0.60, "OVERRIDE"),
    ],
)
def test_m5_strength_thresholds_are_exact(edge, expected):
    assert _classify_m5_strength(edge) == expected


def test_one_sided_tiny_cost_cannot_become_override():
    assert m5.EDGE_REFERENCE == 1.0
    assert (0.02 - 0.0) / m5.EDGE_REFERENCE == pytest.approx(0.02)
    assert _classify_m5_strength(0.02) == "LOW"


def test_nba_direct_playoff_to_play_in_maximum_is_moderate():
    top = m5.CATEGORY_VALUES
    from modules.competition.rule_terms import CompetitiveValueCategory as C
    gap = top[C.PLAYOFFS] - top[C.PLAY_IN]
    assert gap == pytest.approx(0.255)
    assert _classify_m5_strength(gap) == "MODERATE"


def test_nhl_editions_2025_and_2026_have_distinct_game_counts():
    profile = COMPETITION_PROFILES[ids.NHL]
    assert profile.regular_season_games(2025) == 82
    assert profile.regular_season_games(2026) == 84


@pytest.mark.xfail(strict=True, reason="NBA profile does not distinguish seed 7-8 Play-In from seed 9-10")
def test_nba_play_in_seed_quality_is_a_distinct_competitive_destination():
    rules = COMPETITION_PROFILES[ids.NBA]

    def destination_for_seed(seed):
        destinations = [
            rule.qualification_destination
            for rule in rules.objectives
            if rule.rank_selection.rank_start <= seed <= rule.rank_selection.rank_end
        ]
        assert len(destinations) == 1
        return destinations[0]

    assert destination_for_seed(7) != destination_for_seed(9)


@pytest.mark.xfail(strict=True, reason="NHL top-3 fallback requires counterfactual Wild Card allocation")
def test_nhl_top3_team_is_not_threatened_with_playoff_loss_by_division_fourth_when_wildcard_fallback_exists():
    scores = {
        "Boston Bruins": 120,
        "Tampa Bay Lightning": 110,
        "Florida Panthers": 95,
        "Toronto Maple Leafs": 93,
        "Montréal Canadiens": 60,
        "Detroit Red Wings": 55,
        "Ottawa Senators": 50,
        "Buffalo Sabres": 45,
        "Carolina Hurricanes": 125,
        "New Jersey Devils": 115,
        "New York Rangers": 105,
        "Washington Capitals": 96,
        "New York Islanders": 94,
        "Philadelphia Flyers": 70,
        "Pittsburgh Penguins": 65,
        "Columbus Blue Jackets": 40,
    }
    # At this snapshot: Florida holds Atlantic #3, Toronto #4.
    # Metropolitan #4 and #5 hold WC1/WC2 (96 and 94 points).
    # If Toronto overtakes Florida for Atlantic #3, Florida on 95
    # would enter the WC pool ahead of the current WC2 on 94:
    # losing top-3 to Toronto alone cannot eliminate Florida.
    rows = {}
    identities = {}
    for index, (name, pts) in enumerate(
        sorted(scores.items(), key=lambda p: p[1], reverse=True), start=1
    ):
        identities[name] = ParticipantIdentity("sofascore", index)
        rows[name] = {
            "rank": index,
            "points": pts,
            "games_played": 82,
            "conference": "Eastern",
            "division": get_team_group(name, GroupingMethod.NHL_DIVISION),
            "participant_identity": {
                "source": "sofascore", "source_participant_id": index,
            },
        }

    winners = {
        "Atlantic": ("Boston Bruins", "Tampa Bay Lightning", "Florida Panthers"),
        "Metropolitan": ("Carolina Hurricanes", "New Jersey Devils", "New York Rangers"),
    }
    wc = ("Washington Capitals", "New York Islanders")
    dest = QualificationDestination(
        ids.NHL_PLAYOFFS, DestinationPhase.PLAYOFFS, None, AccessPath.DIRECT
    )
    allocated = []
    for division, names in winners.items():
        for rank, name in enumerate(names, 1):
            allocated.append(AllocatedBerth(
                participant=identities[name], destination=dest, source=ids.NHL,
                resolution=BerthResolution.PROJECTED,
                berth_type=BerthType.PHASE, table_rank=rank,
                ranking_group=division.casefold(),
            ))
    for rank, name in enumerate(wc, 1):
        allocated.append(AllocatedBerth(
            participant=identities[name], destination=dest, source=ids.NHL,
            resolution=BerthResolution.PROJECTED,
            berth_type=BerthType.PHASE, table_rank=rank,
            ranking_group="eastern",
        ))

    allocation = BerthAllocation(2026, tuple(allocated))
    result = team_boundaries(
        "Florida Panthers", rows, COMPETITION_PROFILES[ids.NHL],
        allocation, games_per_team=84,
    )
    assert result.issue is None
    defending = [b for b in result.boundaries if b.side == DEFEND]
    assert len(defending) == 1
    # The current Atlantic #4 is an upside/division challenger but cannot
    # immediately take Florida's *postseason berth* when fallback is valid.
    assert defending[0].rival != "Toronto Maple Leafs"
