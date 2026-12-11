"""What M5 prices: the value that changes across a boundary, times how open it is."""
from __future__ import annotations

from dataclasses import replace

import pytest

from modules.competition import competition_ids as ids
from modules.competition.competition_profiles import (
    COMPETITION_PROFILES, UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS, UEFA_VALUES, apply_european_performance_spot,
)
from modules.competition.competitive_boundaries import CHASE, DEFEND, Boundary, TeamBoundaries
from modules.competition.competitive_rules import CompetitiveValue, QualificationDestination
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import AccessPath, DestinationPhase, ObjectiveType, SportingOutcome
from modules.pillars.pillar_1_team_structure.module_5 import contextual_competitive_cost_engine as m5
from tests.pillars.pillar_1_team_structure.test_module_5_late_season import _analysis, _calculate_m5, _event

UCL = QualificationDestination(ids.UEFA_CHAMPIONS_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)
UEL = QualificationDestination(ids.UEFA_EUROPA_LEAGUE, DestinationPhase.LEAGUE_PHASE, None, AccessPath.DIRECT)
RULES = replace(_event().competition.competitive_rules, competitive_values=UEFA_VALUES)
QUALIFICATION = ObjectiveType.COMPETITION_QUALIFICATION
RETENTION = ObjectiveType.DIVISION_RETENTION


def boundary(better, worse, gap=0, horizon=9, side=DEFEND, objective_type=QUALIFICATION):
    return Boundary(objective_type, side, better, worse, "Rival", gap, horizon, cutoff=0)


def metrics(*boundaries, rules=RULES):
    return m5._build_team_metrics(
        team_label="HOME", team_name="Club", standing=None, found=TeamBoundaries(boundaries), rules=rules,
        games_remaining=3, max_points_remaining=9,
    )


def test_values_come_from_the_category_or_from_an_explicit_override():
    assert m5._outcome_value(UCL, RULES) == (0.70, "category:CONTINENTAL_ELITE")
    override = replace(RULES, competitive_values=(CompetitiveValue(UCL, value=0.9),))
    assert m5._outcome_value(UCL, override) == (0.9, "declared")
    assert m5._outcome_value(SportingOutcome.RELEGATION_PLAYOFF, RULES) == (0.45, "m5_scale")


def test_dropping_to_the_next_berth_costs_less_than_dropping_out():
    to_europa = m5._price_boundary(boundary(UCL, UEL), RULES)["final_cost"]
    to_nothing = m5._price_boundary(boundary(UCL, SportingOutcome.NO_BERTH), RULES)["final_cost"]
    assert to_europa == pytest.approx(0.70 - 0.455)
    assert to_nothing == pytest.approx(0.70)


def test_nba_play_in_values_price_each_cut():
    rules = COMPETITION_PROFILES[ids.NBA]
    playoffs, upper, lower = [rule.qualification_destination for rule in rules.objectives]
    metrics = m5._price_boundary(boundary(upper, lower, gap=1, horizon=2), rules)
    assert metrics["value_better"] == pytest.approx(0.4675)
    assert metrics["value_worse"] == pytest.approx(0.3000)
    assert metrics["value_source"] == {"better": "category:PLAY_IN", "worse": "declared"}
    assert metrics["urgency_factor"] == pytest.approx(0.5)
    assert metrics["final_cost"] == pytest.approx(0.08375)
    assert m5._price_boundary(boundary(playoffs, upper), rules)["final_cost"] == pytest.approx(0.255)
    assert m5._price_boundary(boundary(lower, SportingOutcome.NO_BERTH), rules)["final_cost"] == pytest.approx(0.3000)


def test_a_relegation_playoff_softens_the_drop():
    playoff = boundary(SportingOutcome.DIVISION_RETAINED, SportingOutcome.RELEGATION_PLAYOFF, objective_type=RETENTION)
    direct = boundary(SportingOutcome.DIVISION_RETAINED, SportingOutcome.DIRECT_RELEGATION, objective_type=RETENTION)
    assert m5._price_boundary(playoff, RULES)["final_cost"] == pytest.approx(0.55)
    assert m5._price_boundary(direct, RULES)["final_cost"] == pytest.approx(1.0)


def test_the_team_is_priced_at_its_dearest_boundary_and_a_tie_goes_to_defending():
    chosen = metrics(boundary(UCL, UEL, side=CHASE), boundary(UEL, SportingOutcome.NO_BERTH, gap=3))
    # 0.455 * 2/3 against 0.245: the dearest, not their sum.
    assert chosen["final_cost"] == pytest.approx(0.455 * 2 / 3)
    tie = metrics(boundary(UCL, UEL, side=CHASE), boundary(UCL, UEL, side=DEFEND))
    assert tie["boundary_side"] == DEFEND


def test_a_live_boundary_without_a_value_is_insufficient_data():
    unvalued = metrics(boundary(UCL, SportingOutcome.NO_BERTH), rules=replace(RULES, competitive_values=()))
    assert unvalued["rule_reason"] == "MISSING_COMPETITIVE_VALUE"
    assert unvalued["unvalued_boundary"]["outcome"] == "UEFA Champions League · LEAGUE_PHASE"
    inverted = metrics(boundary(UEL, UCL))
    assert inverted["rule_reason"] == "INVERTED_COMPETITIVE_VALUE"
    # A decided boundary costs nothing whatever its configuration.
    decided = metrics(boundary(UCL, SportingOutcome.NO_BERTH, horizon=0), rules=replace(RULES, competitive_values=()))
    assert decided["rule_reason"] is None and decided["final_cost"] == 0


def test_unresolved_fallback_blocks_m5_only_when_it_can_change_the_team_cost(monkeypatch):
    unknown = boundary(UCL, None, gap=2, horizon=4)
    retention = boundary(SportingOutcome.DIVISION_RETAINED, SportingOutcome.DIRECT_RELEGATION,
                         objective_type=RETENTION)

    def calculate(*home):
        given = {"Valencia": TeamBoundaries(home), "Real Sociedad": TeamBoundaries()}
        monkeypatch.setattr(m5, "fixture_boundaries", lambda names, *_a, **_k: {name: given[name] for name in names})
        return _calculate_m5(_analysis())

    blocked = calculate(unknown, boundary(UCL, UEL))
    assert blocked.raw["m5_status"] == "INSUFFICIENT_DATA"
    assert blocked.raw["m5_status_reason"] == "UNRESOLVED_WILD_CARD_FALLBACK"
    uncertain, known = blocked.raw["home"]["boundaries"]
    assert uncertain["final_cost"] is None and uncertain["cost_upper_bound"] == pytest.approx(0.35)
    assert known["final_cost"] == pytest.approx(0.245)
    assert blocked.value == 0

    decided = calculate(unknown, retention)
    assert decided.raw["m5_status"] == "ACTIVE"
    assert decided.raw["home"]["objective_type"] == RETENTION
    assert decided.value == 1.0

    closed = calculate(replace(unknown, gap=4))
    assert closed.raw["m5_status"] == "ACTIVE"
    assert closed.value == 0


def _all_profiles():
    for identity, rules in COMPETITION_PROFILES.items():
        yield identity, rules
        year = next((year for year, federations in UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS.items()
                     if identity in federations), None)
        with_eps = apply_european_performance_spot(identity, rules, year, 1.0)
        if with_eps is not rules:
            yield identity, with_eps


@pytest.mark.parametrize("identity,rules", list(_all_profiles()), ids=lambda item: getattr(item, "competition_name", ""))
def test_every_reachable_destination_has_a_value(identity, rules):
    declared = build_qualification_rules(rules)
    berths = () if declared is None else (*declared.table_berths, *declared.tournament_berths, *declared.phase_berths)
    for berth in berths:
        assert m5._outcome_value(berth.destination, rules)[0] is not None, berth.destination


def _edge(monkeypatch, home, away):
    """M5 on the late-season fixture with the boundaries each team is given."""
    given = {"Valencia": TeamBoundaries(home), "Real Sociedad": TeamBoundaries(away)}
    monkeypatch.setattr(m5, "fixture_boundaries", lambda names, *_a, **_k: {name: given[name] for name in names})
    result = _calculate_m5(_analysis())
    assert result.raw["m5_status"] == "ACTIVE"
    return result.value


def test_the_edge_follows_the_size_and_side_of_the_pressure(monkeypatch):
    mild = (boundary(UCL, UEL, gap=6),)
    strong = (boundary(UCL, SportingOutcome.NO_BERTH),)
    low, high = _edge(monkeypatch, mild, ()), _edge(monkeypatch, strong, ())
    # A mild one-sided pressure stays mild instead of saturating.
    assert 0 < low < high
    assert low == pytest.approx(0.245 / 3)
    assert _edge(monkeypatch, (), strong) == pytest.approx(-high)
    assert _edge(monkeypatch, strong, strong) == 0
