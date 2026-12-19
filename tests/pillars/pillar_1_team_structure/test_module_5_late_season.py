from __future__ import annotations

from contextlib import nullcontext
from copy import deepcopy
from dataclasses import replace
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from modules.competition.competitive_rules import (
    CompetitionRules, EditionStandingsFormat, ObjectiveRule, RankSelection, FOOTBALL_SCORING,
)
from modules.competition.competitive_rules import QualificationDestination
from modules.competition import competition_ids
from modules.competition.competition_profiles import UEFA_VALUES
from modules.competition.rule_terms import ObjectiveType, AccessPath, DestinationPhase
from modules.competition.standings_policies import LALIGA
from modules.pillars.common import ModuleResult
from modules.pillars.mining.adapters.pillar_1 import P1SideMiningAdapter
from modules.pillars.mining.contracts import validate_mining_run
from modules.pillars.pillar_1_team_structure import qualification_preparation
from modules.pillars.pillar_1_team_structure.competition_context_resolver import bind_competition_rules
from modules.pillars.pillar_1_team_structure.module_5 import contextual_competitive_cost_engine as m5_engine
from modules.pillars.pillar_1_team_structure.side import side as side_engine
from modules.pillars.pillar_1_team_structure.side.side import (
    _aggregate_multilayer_side_engine_v3,
)
from tests.pillars.pillar_1_team_structure.test_module_4_quality_adjusted_immediate_state_engine import (
    _build_event_context,
)


def _event(total_games=38):
    event = replace(
        _build_event_context(home_name="Valencia", away_name="Real Sociedad"),
        event_id=303597,
        participants_label="Valencia vs Real Sociedad",
    )
    # Explicit policy isolates the calculations from the production catalogue.
    rules = CompetitionRules(
        edition_standings_formats=(EditionStandingsFormat(2025, "regular_season", 20, total_games),),
        scoring=FOOTBALL_SCORING, standings=LALIGA,
        competitive_values=UEFA_VALUES,
        objectives=(
            ObjectiveRule(
                ObjectiveType.COMPETITION_QUALIFICATION,
                rank_selection=RankSelection(rank_start=1, rank_end=7, reference_rank=7),
                qualification_destination=QualificationDestination(
                    destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    qualification_path=AccessPath.DIRECT,
                ),
            ),
            ObjectiveRule(ObjectiveType.DIVISION_RETENTION, relegation_path=AccessPath.DIRECT,
                          rank_selection=RankSelection(rank_start=18, rank_end=20, reference_rank=17)),
        ),
    )
    event.competition = bind_competition_rules(event.to_identity(), event.competition, rules)
    return event


def _calculate_m5(analysis, event=None):
    """M5 after the pipeline's berth allocation, without tournament evidence in storage."""
    event = event or _event()
    identity = event.to_identity()
    with patch.object(qualification_preparation, "db_manager", SimpleNamespace(get_session=lambda: nullcontext(None))), \
            patch.object(qualification_preparation, "read_tournament_finals", lambda *_a, **_k: ()), \
            patch.object(qualification_preparation, "read_semifinal_finalists", lambda *_a, **_k: None), \
            patch.object(qualification_preparation, "read_tournament_eliminations", lambda *_a, **_k: ()):
        competition = qualification_preparation.prepare_qualification(
            identity, replace(event.competition, current_standings=analysis.current_standings), analysis,
        )
    return m5_engine.calculate_contextual_competitive_cost_engine(analysis, identity, competition)


def participant(number):
    return {"source": "sofascore", "source_participant_id": number}


def _analysis(games_played=35, home_rank=19, away_rank=15):
    names = {home_rank: "Valencia", away_rank: "Real Sociedad"}
    standings = {
        names.get(rank, f"Team {rank}"): {
            "rank": rank, "points": 60 - 2 * rank, "games_played": games_played,
            "participant_identity": participant(rank),
        }
        for rank in range(1, 21)
    }
    return SimpleNamespace(current_standings=standings)


def _valencia_analysis():
    path = Path(__file__).with_name("fixtures") / "303597_m5_standings.json"
    return SimpleNamespace(current_standings=json.loads(path.read_text(encoding="utf-8"))["current_standings"])


def _modules():
    # Values recorded by the original event 303597 simulation.
    values = (-0.12797112757218695, -0.08417972717745636, 0.12153846153846154,
              -0.2567375886524825, 1.0, 0.0, 0.03010526315789472)
    modules = []
    for ordinal, value in enumerate(values, 1):
        module_id = f"M{ordinal}"
        status = "INSUFFICIENT_DATA" if ordinal == 6 else "DEGRADED" if ordinal == 7 else "ACTIVE"
        raw = {f"m{ordinal}_status": status, f"m{ordinal}_status_reason": "recorded_sample"}
        if ordinal == 5:
            raw["m5_pressure_side"] = "HOME"
        modules.append(ModuleResult(
            "pillar_1_team_structure", module_id, module_id, 303597,
            "Valencia vs Real Sociedad", value, "HOME", "LOW", raw=raw,
        ))
    return modules


@pytest.mark.parametrize("status", ["INACTIVE", "INSUFFICIENT_DATA", "INVALID"])
def test_unusable_m5_cannot_reuse_pressure_or_override_away_core(status):
    modules = _modules()
    modules[4] = replace(modules[4], raw={
        "m5_status": status,
        "m5_status_reason": "OUTSIDE_LATE_SEASON_WINDOW",
        "m5_pressure_side": "HOME",
    })
    value, raw = _aggregate_multilayer_side_engine_v3(modules)

    assert value == pytest.approx(-0.09248072500269389)
    assert value == raw["p1_effective_core"]
    assert raw["m5_edge"] == 0
    assert raw["m5_strength"] == status
    assert raw["m5_pressure_side"] == "NONE"
    assert raw["pressure_relation"] == "NO_PRESSURE"
    assert raw["p1_final_state"] == "CONFIRMED"
    assert raw["p1_final_bias"] == "AWAY"


def test_inactive_m5_cannot_create_context_only_window_without_operative_core():
    modules = [replace(module, value=0.0) for module in _modules()]
    modules[4] = replace(modules[4], value=1.0, raw={
        "m5_status": "INACTIVE",
        "m5_status_reason": "OUTSIDE_LATE_SEASON_WINDOW",
        "m5_pressure_side": "HOME",
    })
    value, raw = _aggregate_multilayer_side_engine_v3(modules)

    assert value == 0
    assert raw["pressure_relation"] == "NO_PRESSURE"
    assert raw["p1_final_state"] == "NO_BET"
    assert raw["p1_final_bias"] == "NONE"


def test_valencia_early_season_stops_before_objectives_and_preserves_away_core(monkeypatch, caplog):
    def unexpected_calculation(**kwargs):
        pytest.fail("An early-season match must not calculate team pressure")

    monkeypatch.setattr(m5_engine, "_build_team_metrics", unexpected_calculation)
    analysis = _valencia_analysis()
    before = deepcopy(analysis.current_standings)
    with caplog.at_level(logging.INFO):
        result = _calculate_m5(analysis)

    assert result.raw["m5_status"] == "INACTIVE"
    assert result.raw["m5_status_reason"] == "OUTSIDE_LATE_SEASON_WINDOW"
    assert result.raw["games_played_reference"] == 7
    assert result.raw["total_season_games"] == 38
    assert result.raw["games_remaining"] == {"home": 32, "away": 32}
    assert result.raw["season_applicability"]["completion_ratio"] == pytest.approx(7 / 38)
    assert result.raw["m5_edge"] is None
    assert result.value == 0
    assert result.bias == "NONE"
    assert result.strength == "INACTIVE"
    assert result.components == []
    assert "home" not in result.raw  # No calculated objective, urgency or cost.
    assert analysis.current_standings == before
    assert "reason=OUTSIDE_LATE_SEASON_WINDOW" in caplog.text
    assert "games_played_reference=7" in caplog.text

    modules = _modules()
    modules[4] = result
    value, raw = _aggregate_multilayer_side_engine_v3(modules)
    assert value == pytest.approx(-0.09248072500269389)
    assert raw["p1_final_bias"] == "AWAY"
    assert raw["p1_final_state"] == "CONFIRMED"
    assert raw["m5_strength"] == "INACTIVE"
    assert raw["pressure_relation"] == "NO_PRESSURE"


@pytest.mark.parametrize("total,played,expected", [
    (38, 26, "INACTIVE"), (38, 27, "ACTIVE"),
    (50, 34, "INACTIVE"), (50, 35, "ACTIVE"),
])
def test_late_season_boundary_uses_configured_duration(total, played, expected):
    result = _calculate_m5(_analysis(played), _event(total))
    assert result.raw["m5_status"] == expected
    assert result.raw["total_season_games"] == total
    assert result.raw["games_remaining"] == {"home": total - played, "away": total - played}
    assert result.raw["season_applicability"]["minimum_completion_ratio"] == 0.7


def test_late_season_duration_follows_the_event_edition():
    event = _event(38)
    # The profile describes 2026 with 38 games; the event's own 2025 edition was published with 50.
    rules = replace(event.competition.competitive_rules, edition_standings_formats=(
        EditionStandingsFormat(2025, "regular_season", 20, 50),
        EditionStandingsFormat(2026, "regular_season", 20, 38),
    ))
    event.competition = bind_competition_rules(event.to_identity(), event.competition, rules)
    assert event.season_year == 2025
    assert _calculate_m5(_analysis(30), event).raw["total_season_games"] == 50


def test_late_season_unknown_edition_never_borrows_the_profile_length():
    event = _event(38)
    rules = replace(event.competition.competitive_rules, edition_standings_formats=(
        EditionStandingsFormat(2026, "regular_season", 20, 38),
    ))
    event.competition = bind_competition_rules(event.to_identity(), event.competition, rules)
    result = _calculate_m5(_analysis(30), event)
    assert event.competition.current_season_format.reason == "EDITION_PHASE_FORMAT_UNCONFIGURED"
    assert result.raw["total_season_games"] is None
    assert result.raw["m5_status_reason"] == "MISSING_TOTAL_SEASON_GAMES"


def test_late_season_survival_prices_the_value_at_stake():
    result = _calculate_m5(_analysis())
    assert result.raw["m5_status"] == "ACTIVE"
    home = result.raw["home"]
    # 19th chases the last safe club, four points ahead with nine still open: staying up against going down.
    assert home["objective_type"] == "DIVISION_RETENTION"
    assert home["boundary_side"] == "CHASE"
    assert (home["better_outcome"], home["worse_outcome"]) == ("DIVISION_RETAINED", "DIRECT_RELEGATION")
    assert (home["value_better"], home["value_worse"]) == (1.0, 0.0)
    assert home["points_cutoff"] == 26
    assert home["gap"] == 4
    assert home["urgency_factor"] == pytest.approx(5 / 9)
    assert home["final_cost"] == pytest.approx(5 / 9)
    # 15th is outside every zone but defends its safety against the best club in the drop.
    away = result.raw["away"]
    assert away["objective_type"] == "DIVISION_RETENTION"
    assert away["boundary_side"] == "DEFEND"
    assert away["points_cutoff"] == 24
    assert away["final_cost"] == pytest.approx(1 - 6 / 9)
    # The edge is the difference of costs against a fixed reference of 1.
    assert result.value == pytest.approx(5 / 9 - 1 / 3)
    assert result.bias == "HOME"


def test_late_season_europe_calculates_target_pressure():
    result = _calculate_m5(_analysis(home_rank=7))
    home = result.raw["home"]
    assert result.raw["m5_status"] == "ACTIVE"
    assert home["objective_type"] == "COMPETITION_QUALIFICATION"
    assert home["points_cutoff"] == 44
    assert home["gap"] == 2
    assert home["urgency_factor"] == pytest.approx(7 / 9)
    assert home["boundary_side"] == "DEFEND"
    # Seventh defends the last Champions League place against eighth, who has no berth.
    assert home["worse_outcome"] == "NO_BERTH"
    assert home["value_source"] == {"better": "category:CONTINENTAL_ELITE", "worse": "m5_scale"}
    assert home["final_cost"] == pytest.approx(0.70 * 7 / 9)
    assert result.value == pytest.approx(0.70 * 7 / 9 - 1 / 3)


def test_applicable_m5_with_no_pressure_is_distinct_from_inactive():
    # Both clubs are further from Europe and from the drop than the nine points still open.
    result = _calculate_m5(_analysis(home_rank=12, away_rank=13))
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["m5_edge"] == 0
    assert result.value == 0
    assert result.bias == "NONE"
    assert result.strength == "IGNORE"


@pytest.mark.parametrize("total,played,status,reason", [
    (None, 35, "INSUFFICIENT_DATA", "MISSING_TOTAL_SEASON_GAMES"),
    (38, None, "INSUFFICIENT_DATA", "MISSING_GAMES_PLAYED"),
    (38, 38, "INACTIVE", "NO_REMAINING_SEASON_GAMES"),
])
def test_unresolved_or_finished_season_cannot_generate_pressure(total, played, status, reason):
    result = _calculate_m5(_analysis(played), _event(total))
    assert result.raw["m5_status"] == status
    assert result.raw["m5_status_reason"] == reason
    assert result.raw["m5_edge"] is None
    assert result.components == []


def test_applicable_m5_still_reports_missing_competitive_data():
    analysis = _analysis()
    analysis.current_standings["Valencia"]["points"] = None
    result = _calculate_m5(analysis)
    assert result.raw["season_applicability"]["is_applicable"] is True
    assert result.raw["m5_status"] == "INSUFFICIENT_DATA"
    assert result.raw["m5_status_reason"] == "missing_points_or_rank"


def test_joint_side_execution_keeps_other_module_results_and_shared_inputs(monkeypatch):
    modules = _modules()
    functions = (
        "calculate_base_strength", "calculate_performance_profile",
        "calculate_direct_matchup_profile", "calculate_quality_adjusted_immediate_state_engine",
        "calculate_contextual_competitive_cost_engine", "calculate_structural_drift_engine",
        "calculate_m7_opponent_expectation_engine",
    )
    for function, module in zip(functions, modules):
        if module.module_id != "M5":
            monkeypatch.setattr(side_engine, function, lambda *args, _module=module, **kwargs: _module)
    analysis = _valencia_analysis()
    before = deepcopy(analysis.current_standings)
    event = _event()
    result = side_engine.calculate_p1_side(
        analysis, event.to_identity(), replace(event.competition, current_standings=analysis.current_standings),
    )
    expected = [side_engine._serialize_module_result(module) for module in modules if module.module_id != "M5"]
    actual = [module for module in result["modules"] if module["module_id"] != "M5"]
    assert actual == expected
    assert analysis.current_standings == before
    assert result["value"] == pytest.approx(-0.09248072500269389)
    assert result["raw"]["final"]["p1_final_bias"] == "AWAY"
    assert result["raw"]["engine_version"] == "side_engine_multilayer_v3_2_executive_summary"

    mining_run = P1SideMiningAdapter().build(_event(), result)
    validate_mining_run(replace(mining_run, evaluation_id="evaluation"))
    m5_unit = next(unit for unit in mining_run.units if unit.unit_key == "module:M5")
    assert m5_unit.status == "BLOCKED"
    assert m5_unit.is_valid is False
    assert m5_unit.strength == "INACTIVE"
    assert m5_unit.diagnostics["evidence"]["status_reason"] == "OUTSIDE_LATE_SEASON_WINDOW"


@pytest.mark.parametrize("other_played", [36, 38])
def test_remaining_points_use_each_participant_record(other_played):
    analysis = _analysis(games_played=35)
    analysis.current_standings["Real Sociedad"]["games_played"] = 34
    analysis.current_standings["Team 1"]["games_played"] = other_played
    result = _calculate_m5(analysis)
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["home"]["games_remaining"] == 3
    assert result.raw["home"]["max_points_remaining"] == 9
    assert result.raw["away"]["games_remaining"] == 4
    assert result.raw["away"]["max_points_remaining"] == 12
    assert result.raw["home"]["urgency_factor"] == pytest.approx(1 - 4 / 9)
