"""M5 - Contextual Competitive Cost Engine.

After at least 70% of the regular season has been played, this module measures
how expensive it would be competitively not to add points in the current match.
It does not use recent form, goal difference, odds, H2H, PPG, streaks, or market
signals.

The boundaries come from ``modules.competition.competitive_boundaries``: each
separates two sporting outcomes (a better and a worse one) and names the closest
rival. A boundary costs what changes between those outcomes, scaled by how open
it still is: ``cost = (value_better - value_worse) * urgency``. Each team is
priced at its most expensive boundary, and the edge compares both costs against
a fixed reference, so a mild one-sided pressure stays smaller than a strong one.
"""

from __future__ import annotations

import logging
import math
from typing import Any, Dict, Iterable, List, Optional, Tuple

from modules.pillars.common import (
    ModuleComponentResult,
    ModuleResult,
    clamp,
    classify_strength,
)
from modules.competition.competitive_boundaries import (
    DEFEND, UNRESOLVED_WILD_CARD_FALLBACK, Boundary, Outcome, TeamBoundaries, fixture_boundaries, outcome_label,
)
from modules.competition.competitive_rules import CompetitionRules
from modules.competition.rule_terms import CompetitiveValueCategory, SportingOutcome
from modules.competition.standings_rows import StandingMeasures, standing_measures
from modules.pillars.context import CompetitionContext, EventIdentity

logger = logging.getLogger(__name__)

LATE_SEASON_MIN_COMPLETION_RATIO = 0.70
NO_APPLICABLE_OBJECTIVE = "NO_APPLICABLE_OBJECTIVE"

# The common value scale, from 0 (no berth, direct relegation) to 1 (keeping the division).
# Initial anchors keep the former severities: the best continental destination is
# worth 0.70 and the best postseason place 0.85; the rest are fractions of them.
# Pending calibration against live boundaries.
_CONTINENTAL_TOP = 0.70
_POSTSEASON_TOP = 0.85
CATEGORY_VALUES = {
    CompetitiveValueCategory.CONTINENTAL_ELITE: _CONTINENTAL_TOP,
    CompetitiveValueCategory.CONTINENTAL_ELITE_QUALIFYING: 0.75 * _CONTINENTAL_TOP,
    CompetitiveValueCategory.CONTINENTAL_SECOND: 0.65 * _CONTINENTAL_TOP,
    CompetitiveValueCategory.CONTINENTAL_SECOND_QUALIFYING: 0.50 * _CONTINENTAL_TOP,
    CompetitiveValueCategory.CONTINENTAL_THIRD: 0.40 * _CONTINENTAL_TOP,
    CompetitiveValueCategory.PLAYOFFS_BYE: _POSTSEASON_TOP,
    CompetitiveValueCategory.PLAYOFFS: 0.85 * _POSTSEASON_TOP,
    CompetitiveValueCategory.PLAY_IN: 0.55 * _POSTSEASON_TOP,
}
OUTCOME_VALUES = {
    SportingOutcome.NO_BERTH: 0.0,
    SportingOutcome.DIVISION_RETAINED: 1.0,
    SportingOutcome.RELEGATION_PLAYOFF: 0.45,
    SportingOutcome.DIRECT_RELEGATION: 0.0,
}
# Both costs are compared against this fixed reference, not against their own sum.
EDGE_REFERENCE = 1.0

FORMULAS = {
    "urgency_factor": "clamp(1 - max(GAP, 0) / HORIZON, 0, 1); 0 with a closed horizon",
    "final_cost": "(VALUE_BETTER - VALUE_WORSE) * URGENCY_FACTOR",
    "m5_edge": "clamp((FINAL_COST_HOME - FINAL_COST_AWAY) / EDGE_REFERENCE, -1, 1)",
}

# ---------------------------------------------------------------------------
# Debug logging helpers
# ---------------------------------------------------------------------------

def _debug_section(title: str) -> None:
    logger.info("========== M5_COMPETITIVE_COST_ENGINE DEBUG | %s ==========", title)


def _debug_line(message: str, *args: Any) -> None:
    logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG | " + message, *args)


def _debug_formula(
    name: str,
    formula: str,
    substitution: str,
    result: Any,
    meaning: Optional[str] = None,
) -> None:
    logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG | %s", name)
    logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG |   Formula: %s", formula)
    logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG |   Sustitución: %s", substitution)
    logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG |   Resultado: %s", result)
    if meaning:
        logger.info("M5_COMPETITIVE_COST_ENGINE DEBUG |   Lectura: %s", meaning)


def _fmt(value: Any, decimals: int = 6) -> str:
    if value is None:
        return "N/A"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isfinite(value):
            return f"{value:.{decimals}f}"
        return str(value)
    if isinstance(value, dict):
        items = list(value.items())
        preview = ", ".join(f"{k}: {_fmt(v, decimals)}" for k, v in items[:4])
        if len(items) > 4:
            preview += ", ..."
        return f"{{{preview}}} (n={len(items)})"
    if isinstance(value, (list, tuple, set)):
        sequence = list(value)
        preview = ", ".join(_fmt(item, decimals) for item in sequence[:5])
        if len(sequence) > 5:
            preview += ", ..."
        return f"[{preview}] (n={len(sequence)})"
    return str(value)


def _coerce_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        coerced = float(value)
    except (TypeError, ValueError):
        return None
    if coerced != coerced or coerced == float("inf") or coerced == float("-inf"):
        return None
    return coerced


def _coerce_int(value: Any) -> Optional[int]:
    float_value = _coerce_float(value)
    if float_value is None:
        return None
    if not float_value.is_integer():
        return None
    return int(float_value)


def _pressure_side_from_edge(m5_edge: float) -> str:
    if m5_edge > 0:
        return "HOME"
    if m5_edge < 0:
        return "AWAY"
    return "NONE"


def _normalize_name(value: Any) -> str:
    return str(value or "").strip().casefold()


def _standings_items(current_standings: Any) -> List[Tuple[Any, Any]]:
    if isinstance(current_standings, dict):
        return list(current_standings.items())
    if isinstance(current_standings, list):
        return list(enumerate(current_standings))
    return []


def _extract_record_name(record: Any) -> Optional[str]:
    if not isinstance(record, dict):
        return None
    for key in ("team_name", "teamName", "name", "display_name", "short_name", "team"):
        value = record.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def _measures(record: Any) -> Optional[StandingMeasures]:
    return standing_measures(record)


def _games_played(record: Any) -> Optional[int]:
    measures = _measures(record)
    return measures.games_played if measures is not None else None


def _standing_is_valid(record: Any) -> bool:
    measures = _measures(record)
    return measures is not None and measures.rank is not None and measures.points >= 0


def _count_valid_standings(current_standings: Any) -> Optional[int]:
    items = _standings_items(current_standings)
    if not items:
        return None
    valid_count = sum(1 for _, record in items if _standing_is_valid(record))
    return valid_count if valid_count > 0 else None


def _find_standing_by_team(current_standings: Any, team_name: Optional[str]) -> Optional[Dict[str, Any]]:
    normalized_team = _normalize_name(team_name)
    if not normalized_team:
        return None

    for key, record in _standings_items(current_standings):
        if _normalize_name(key) == normalized_team and isinstance(record, dict):
            return record
        if not isinstance(record, dict):
            continue
        if _normalize_name(_extract_record_name(record)) == normalized_team:
            return record
    return None


def _resolve_team_standing(
    current_standings: Any,
    team_name: Optional[str],
    direct_standing: Any,
) -> Optional[Dict[str, Any]]:
    if isinstance(direct_standing, dict) and _standing_is_valid(direct_standing):
        return direct_standing
    return _find_standing_by_team(current_standings, team_name)


def _calculate_urgency_factor(gap: Optional[float], horizon: Optional[float]) -> float:
    """Share of the horizon still open: 1 at a level gap, 0 once the gap cannot be closed."""
    if horizon is None or horizon <= 0:
        return 0.0
    return clamp(1.0 - max(gap or 0.0, 0.0) / float(horizon), 0.0, 1.0)


def _outcome_value(outcome: Outcome, rules: CompetitionRules) -> Tuple[Optional[float], str]:
    """The value of an outcome and where it comes from, or None and why it has none."""
    if isinstance(outcome, SportingOutcome):
        return OUTCOME_VALUES[outcome], "m5_scale"
    matches = [(item.specificity(outcome), item) for item in rules.competitive_values]
    matches = [(score, item) for score, item in matches if score is not None]
    if not matches:
        return None, "MISSING_COMPETITIVE_VALUE"
    best = max(score for score, _ in matches)
    chosen = [item for score, item in matches if score == best]
    resolved = {(item.category, item.value) for item in chosen}
    if len(resolved) > 1:
        return None, "AMBIGUOUS_COMPETITIVE_VALUE"
    item = chosen[0]
    if item.category is not None:
        return CATEGORY_VALUES[item.category], f"category:{item.category}"
    return float(item.value), "declared"


def _price_boundary(boundary: Boundary, rules: CompetitionRules) -> Dict[str, Any]:
    """What the team stands to win or lose across this boundary, scaled by how open it is."""
    urgency_factor = _calculate_urgency_factor(boundary.gap, boundary.horizon)
    value_better, source_better = _outcome_value(boundary.better_outcome, rules)
    value_worse, source_worse = (
        (None, UNRESOLVED_WILD_CARD_FALLBACK) if boundary.worse_outcome is None
        else _outcome_value(boundary.worse_outcome, rules)
    )
    cost_upper_bound = None
    value_issue = None
    if boundary.worse_outcome is None:
        value_issue = UNRESOLVED_WILD_CARD_FALLBACK
        if urgency_factor > 0:
            # The worst case loses the whole known value. All values lie in [0, 1].
            cost_upper_bound = (1.0 if value_better is None else value_better) * urgency_factor
    elif value_better is None or value_worse is None:
        value_issue = source_better if value_better is None else source_worse
    elif value_better < value_worse:
        value_issue = "INVERTED_COMPETITIVE_VALUE"
    final_cost = None if cost_upper_bound is not None else (
        0.0 if value_issue else (value_better - value_worse) * urgency_factor
    )
    return {
        "objective_type": boundary.objective_type,
        "boundary_side": boundary.side,
        "outcome": boundary.outcome,
        "better_outcome": boundary.better_outcome,
        "worse_outcome": boundary.worse_outcome,
        "worse_outcome_label": outcome_label(boundary.worse_outcome) if boundary.worse_outcome is not None else None,
        "value_better": value_better,
        "value_worse": value_worse,
        "value_source": {"better": source_better, "worse": source_worse},
        # A boundary already decided costs nothing, whatever its configuration.
        "value_issue": value_issue if urgency_factor > 0 else None,
        "cost_upper_bound": cost_upper_bound,
        "rival": boundary.rival,
        "table": boundary.table,
        "points_cutoff": boundary.cutoff,
        "gap": boundary.gap,
        "horizon": boundary.horizon,
        "urgency_factor": urgency_factor,
        "final_cost": final_cost,
    }


_EMPTY_CHOICE = {
    "boundary_side": None, "outcome": None, "better_outcome": None, "worse_outcome": None,
    "worse_outcome_label": None, "value_better": None, "value_worse": None, "value_source": None,
    "value_issue": None, "rival": None, "table": None, "points_cutoff": None, "gap": None,
    "horizon": None, "urgency_factor": 0.0, "final_cost": 0.0,
}


def _build_team_metrics(
    *,
    team_label: str,
    team_name: Optional[str],
    standing: Optional[Dict[str, Any]],
    found: Optional[TeamBoundaries],
    rules: CompetitionRules,
    games_remaining: Optional[int],
    max_points_remaining: Optional[float],
    debug_mode: bool = False,
) -> Dict[str, Any]:
    """The most expensive boundary of the team: defending its place, chasing the next or avoiding relegation."""
    measures = _measures(standing)
    rule_reason = found.issue if found is not None else None
    priced = [] if found is None or rule_reason else [_price_boundary(b, rules) for b in found.boundaries]
    # Ties go to defending: losing a place already held weighs more than missing the next one.
    chosen = max(
        (item for item in priced if not item["value_issue"]),
        key=lambda item: (item["final_cost"], item["boundary_side"] == DEFEND), default=None,
    )
    known_cost = chosen["final_cost"] if chosen is not None else 0.0
    # Unknown outcomes matter only if they could increase the highest cost.
    unvalued = next((item for item in priced if item["value_issue"] and (
        item["cost_upper_bound"] is None or item["cost_upper_bound"] > known_cost
    )), None)
    if unvalued is not None:
        rule_reason = unvalued["value_issue"]
    if chosen is None or rule_reason:
        chosen = {**_EMPTY_CHOICE, "objective_type": None if rule_reason else NO_APPLICABLE_OBJECTIVE}
    metrics = {
        **chosen,
        "team": team_name, "team_label": team_label,
        "points": measures.points if measures else None,
        "rank": measures.rank if measures else None,
        "games_played": measures.games_played if measures else None,
        "games_remaining": games_remaining, "max_points_remaining": max_points_remaining,
        "rule_reason": rule_reason,
        "unvalued_boundary": None if unvalued is None else {
            "outcome": unvalued["outcome"], "worse_outcome": unvalued["worse_outcome_label"],
            "value_source": unvalued["value_source"], "rival": unvalued["rival"],
            "cost_upper_bound": unvalued["cost_upper_bound"],
        },
        "boundaries": priced,
        "unsupported_boundaries": list(found.unsupported) if found is not None else [],
    }
    if debug_mode:
        _debug_section(f"Métricas del equipo: {team_label} ({team_name})")
        _debug_line("rank=%s points=%s games_played=%s objective_type=%s side=%s outcome=%s -> %s rival=%s reason=%s",
                    metrics["rank"], metrics["points"], metrics["games_played"], metrics["objective_type"],
                    metrics["boundary_side"], metrics["outcome"], metrics["worse_outcome_label"],
                    metrics["rival"], rule_reason)
        for item in priced:
            _debug_line("  frontera %s %s %s (%s) -> %s (%s) vs %s (%s): gap=%s horizon=%s urgency=%s cost=%s",
                        item["objective_type"], item["boundary_side"], item["outcome"], _fmt(item["value_better"]),
                        item["worse_outcome_label"], _fmt(item["value_worse"]), item["rival"], item["table"],
                        item["gap"], item["horizon"], _fmt(item["urgency_factor"]), _fmt(item["final_cost"]))
        if found is not None and found.unsupported:
            _debug_line("  escaleras omitidas: %s", ", ".join(found.unsupported))
        _debug_formula("FINAL_COMPETITIVE_COST", FORMULAS["final_cost"],
                       f"({metrics['value_better']} - {metrics['value_worse']}) * {_fmt(metrics['urgency_factor'])}",
                       metrics["final_cost"])
    return metrics


def _build_component(name: str, edge: float, weight: float, raw: Dict[str, Any]) -> ModuleComponentResult:
    pressure_side = _pressure_side_from_edge(edge)
    return ModuleComponentResult(
        name=name,
        edge=edge,
        bias=pressure_side,
        strength=classify_strength(edge),
        weight=weight,
        weighted_edge=edge * weight,
        raw=raw,
    )


def _determine_status(
    *,
    current_standings: Any,
    home_standing: Optional[Dict[str, Any]],
    away_standing: Optional[Dict[str, Any]],
    home_metrics: Dict[str, Any],
    away_metrics: Dict[str, Any],
    n_league: Optional[int],
) -> Tuple[str, str]:
    if current_standings is None:
        return "INSUFFICIENT_DATA", "missing_current_standings"
    if n_league is None:
        return "INSUFFICIENT_DATA", "missing_current_standings"
    if n_league <= 1:
        return "INVALID", "invalid_league_size"
    if home_standing is None or away_standing is None:
        return "INSUFFICIENT_DATA", "missing_team_standing"
    if home_metrics["points"] is None or away_metrics["points"] is None or home_metrics["rank"] is None or away_metrics["rank"] is None:
        return "INSUFFICIENT_DATA", "missing_points_or_rank"
    if home_metrics["points"] < 0 or away_metrics["points"] < 0:
        return "INVALID", "invalid_team_rank"
    for metrics in (home_metrics, away_metrics):
        if metrics["rule_reason"]:
            return "INSUFFICIENT_DATA", metrics["rule_reason"]
    for metrics in (home_metrics, away_metrics):
        if metrics["max_points_remaining"] is None or metrics["max_points_remaining"] <= 0:
            return "INSUFFICIENT_DATA", "no_remaining_points_window"
    return "ACTIVE", "active"


_TEAM_RAW_KEYS = (
    "team", "points", "rank", "games_played", "games_remaining", "max_points_remaining",
    "objective_type", "boundary_side", "outcome", "better_outcome", "worse_outcome", "worse_outcome_label",
    "value_better", "value_worse", "value_source", "rival", "table", "rule_reason", "unvalued_boundary",
    "points_cutoff", "gap", "horizon", "urgency_factor", "final_cost", "boundaries", "unsupported_boundaries",
)
_COMPONENT_RAW_KEYS = (
    "objective_type", "boundary_side", "outcome", "worse_outcome_label", "value_better", "value_worse",
    "points", "rank", "points_cutoff", "gap", "horizon", "urgency_factor", "final_cost",
)


def _project(metrics: Dict[str, Any], keys: Tuple[str, ...]) -> Dict[str, Any]:
    return {key: metrics[key] for key in keys}


def _games_played_reference(values: Iterable[Optional[int]]) -> Optional[int]:
    numeric_values = [value for value in values if value is not None and value >= 0]
    if not numeric_values:
        return None
    return max(numeric_values)


def _determine_season_applicability(
    total_season_games: Optional[int],
    games_played_reference: Optional[int],
    remaining_by_team: Iterable[Optional[int]],
) -> Tuple[str, str, Optional[float]]:
    """One policy: at least 70% completed, with regular-season games remaining."""
    if total_season_games is None or total_season_games <= 0:
        return "INSUFFICIENT_DATA", "MISSING_TOTAL_SEASON_GAMES", None
    if games_played_reference is None:
        return "INSUFFICIENT_DATA", "MISSING_GAMES_PLAYED", None
    completion_ratio = games_played_reference / total_season_games
    if all(remaining == 0 for remaining in remaining_by_team):
        return "INACTIVE", "NO_REMAINING_SEASON_GAMES", completion_ratio
    if completion_ratio < LATE_SEASON_MIN_COMPLETION_RATIO:
        return "INACTIVE", "OUTSIDE_LATE_SEASON_WINDOW", completion_ratio
    return "ACTIVE", "active", completion_ratio


def calculate_contextual_competitive_cost_engine(
    streak_analysis: Any,
    event_identity: EventIdentity,
    competition_context: CompetitionContext,
    debug_mode: bool = False,
) -> ModuleResult:
    event_id = event_identity.event_id
    participants = event_identity.participants_label or ""
    home_team = event_identity.home_team_name
    away_team = event_identity.away_team_name
    competition_name = competition_context.display_name or competition_context.canonical_name
    competition_slug = competition_context.slug or competition_context.unique_slug
    season_id = event_identity.season_id
    season_name = event_identity.season_name
    current_standings = getattr(streak_analysis, "current_standings", None)

    home_direct_standing = getattr(streak_analysis, "home_team_current_standing", None)
    away_direct_standing = getattr(streak_analysis, "away_team_current_standing", None)
    home_rank_direct = getattr(streak_analysis, "home_team_current_rank", None)
    away_rank_direct = getattr(streak_analysis, "away_team_current_rank", None)

    home_standing = _resolve_team_standing(current_standings, home_team, home_direct_standing)
    away_standing = _resolve_team_standing(current_standings, away_team, away_direct_standing)

    rules = competition_context.competitive_rules
    points_per_win = rules.scoring.maximum_per_game if rules else None
    n_league = _count_valid_standings(current_standings)
    edition_format = competition_context.regular_season_format
    total_season_games = _coerce_int(edition_format.games_per_team if edition_format else None)
    games_played_home = _games_played(home_standing)
    games_played_away = _games_played(away_standing)
    games_played_reference = _games_played_reference([
        games_played_home,
        games_played_away,
        *(_games_played(standing) for _, standing in _standings_items(current_standings)),
    ])

    games_remaining = {
        side: max(total_season_games - played, 0)
        if total_season_games is not None and total_season_games > 0 and played is not None else None
        for side, played in (("home", games_played_home), ("away", games_played_away))
    }
    max_points_remaining = {
        side: float(remaining * points_per_win)
        if remaining is not None and points_per_win is not None else None
        for side, remaining in games_remaining.items()
    }

    season_status, season_reason, completion_ratio = _determine_season_applicability(
        total_season_games, games_played_reference, games_remaining.values(),
    )
    season_applicable = season_status == "ACTIVE"
    if rules is None:
        season_status, season_reason = "INSUFFICIENT_DATA", "MISSING_COMPETITION_RULES"
    elif season_applicable:
        if rules.objectives is None:
            season_status, season_reason = "INSUFFICIENT_DATA", "MISSING_OBJECTIVE_RULES"
    context_raw = {
        "event_id": event_id,
        "participants": participants,
        "home_team": home_team,
        "away_team": away_team,
        "competition_name": competition_name,
        "competition_slug": competition_slug,
        "season_id": season_id,
        "season_name": season_name,
        "n_league": n_league,
        "points_per_win": points_per_win,
        "rules_reference_season": rules.reference_season if rules else None,
        "ranking_metric": rules.standings.primary_metric.name if rules else None,
        "total_season_games": total_season_games,
        "games_played_reference": games_played_reference,
        "games_remaining": games_remaining,
        "max_points_remaining": max_points_remaining,
        "season_applicability": {
            "policy": "late_season_70_percent_v1",
            "total_season_games_source": "regular_season_format.games_per_team",
            "minimum_completion_ratio": LATE_SEASON_MIN_COMPLETION_RATIO,
            "completion_ratio": completion_ratio,
            "is_applicable": season_applicable,
        },
        "current_standings_count": n_league,
        "home_team_current_standing": home_standing,
        "away_team_current_standing": away_standing,
        "home_team_current_rank": home_rank_direct,
        "away_team_current_rank": away_rank_direct,
        "current_standings": current_standings,
    }

    if debug_mode or season_status != "ACTIVE":
        logger.info(
            "M5 applicability | event=%s status=%s reason=%s games_played_reference=%s "
            "total_season_games=%s games_remaining=%s completion_ratio=%s minimum=%s",
            event_id, season_status, season_reason, games_played_reference,
            total_season_games, games_remaining, completion_ratio,
            LATE_SEASON_MIN_COMPLETION_RATIO,
        )
    if season_status != "ACTIVE":
        return ModuleResult(
            pillar_id="pillar_1_team_structure",
            module_id="M5",
            module_name="Contextual Competitive Cost Engine",
            event_id=event_id,
            participants=participants,
            value=0.0,
            bias="NONE",
            strength=season_status,
            raw={
                **context_raw,
                "m5_edge": None,
                "m5_abs_edge": None,
                "m5_pressure_side": "NONE",
                "m5_status": season_status,
                "m5_status_reason": season_reason,
            },
        )

    if debug_mode:
        _debug_section("Propósito del módulo")
        _debug_line("M5 mide qué tan costoso sería competitivamente no sumar puntos en el partido actual.")
        _debug_line("No utiliza forma reciente, diferencia de goles, cuotas, H2H, PPG o rachas.")

        _debug_section("Parámetros Globales y Constantes")
        _debug_line("points_per_win: %s", _fmt(points_per_win))
        _debug_line("CATEGORY_VALUES: %s", _fmt({str(key): value for key, value in CATEGORY_VALUES.items()}))
        _debug_line("OUTCOME_VALUES: %s", _fmt({str(key): value for key, value in OUTCOME_VALUES.items()}))
        _debug_line("EDGE_REFERENCE: %s", _fmt(EDGE_REFERENCE))

        _debug_section("Datos del Evento")
        _debug_line("Event ID: %s", _fmt(event_id))
        _debug_line("Participantes: %s", _fmt(participants))
        _debug_line("Equipo Local (Home): %s", _fmt(home_team))
        _debug_line("Equipo Visitante (Away): %s", _fmt(away_team))
        _debug_line("Competición: %s (slug: %s)", _fmt(competition_name), _fmt(competition_slug))
        _debug_line("Temporada: %s (ID: %s)", _fmt(season_name), _fmt(season_id))
        _debug_line("Tamaño de la liga (n_league): %s", _fmt(n_league))
        _debug_line("Partidos totales de temporada (total_season_games): %s", _fmt(total_season_games))
        _debug_line("Partidos jugados de referencia (games_played_reference): %s", _fmt(games_played_reference))
        _debug_line("Partidos restantes (games_remaining): %s", _fmt(games_remaining))
        _debug_line("Puntos máximos restantes (max_points_remaining): %s", _fmt(max_points_remaining))

        valid_records = []
        for _, record in _standings_items(current_standings):
            if not isinstance(record, dict):
                continue
            measures = _measures(record)
            if measures is not None and measures.rank is not None:
                name = _extract_record_name(record) or "Unknown"
                valid_records.append((measures.rank, name, measures.points, str(measures.games_played)))

        if valid_records:
            valid_records.sort(key=lambda x: x[0])
            _debug_section("Tabla de Posiciones (Standings pre-partido)")
            _debug_line(f"{'Pos':<3} | {'Equipo':<25} | {'Pts':<5} | {'PJ':<3}")
            _debug_line("-" * 45)
            for rank, name, points, gp_str in valid_records:
                pts_str = f"{points:.1f}" if points % 1 != 0 else f"{int(points)}"
                disp_name = name[:25]
                _debug_line(f"{rank:<3} | {disp_name:<25} | {pts_str:<5} | {gp_str:<3}")

    standings_by_name = {
        key if isinstance(key, str) else (_extract_record_name(record) or str(key)): record
        for key, record in _standings_items(current_standings)
    }
    # Both teams read the same snapshot, prepared once for the fixture.
    found = fixture_boundaries(
        [team for team in (home_team, away_team) if team in standings_by_name],
        standings_by_name, rules, competition_context.berth_allocation, games_per_team=total_season_games,
        match_records=(getattr(streak_analysis, "league_totals_context", None) or {}).get("matches"),
    ) if total_season_games else {}
    home_metrics, away_metrics = (
        _build_team_metrics(
            team_label=label, team_name=team, standing=standing, found=found.get(team), rules=rules,
            games_remaining=games_remaining[side], max_points_remaining=max_points_remaining[side],
            debug_mode=debug_mode,
        )
        for label, side, team, standing in (
            ("HOME", "home", home_team, home_standing), ("AWAY", "away", away_team, away_standing),
        )
    )

    m5_status, m5_status_reason = _determine_status(
        current_standings=current_standings,
        home_standing=home_standing,
        away_standing=away_standing,
        home_metrics=home_metrics,
        away_metrics=away_metrics,
        n_league=n_league,

    )

    if debug_mode:
        _debug_section("Validación de Estado")
        _debug_line("Estado M5 obtenido: %s (razón: %s)", _fmt(m5_status), _fmt(m5_status_reason))

    if m5_status != "ACTIVE":
        home_metrics["final_cost"] = 0.0
        away_metrics["final_cost"] = 0.0

    final_cost_home = float(home_metrics["final_cost"])
    final_cost_away = float(away_metrics["final_cost"])
    m5_numerator = final_cost_home - final_cost_away
    m5_edge = clamp(m5_numerator / EDGE_REFERENCE)
    m5_pressure_side = _pressure_side_from_edge(m5_edge)
    # The module's generic strength; P1 classifies the pressure with its own thresholds.
    module_strength = classify_strength(m5_edge) if m5_status == "ACTIVE" else m5_status

    if debug_mode:
        _debug_section("Cálculo de la presión (M5_EDGE)")
        _debug_formula(
            "M5_EDGE", FORMULAS["m5_edge"],
            f"({_fmt(final_cost_home)} - {_fmt(final_cost_away)}) / {_fmt(EDGE_REFERENCE)}",
            _fmt(m5_edge), f"Presión hacia {m5_pressure_side}",
        )
        _debug_section("Resumen del Output")
        _debug_line("M5_EDGE: %s", _fmt(m5_edge))
        _debug_line("M5_PRESSURE_SIDE: %s", _fmt(m5_pressure_side))
        _debug_line("M5_STATUS: %s (%s)", _fmt(m5_status), _fmt(m5_status_reason))

    components = [
        _build_component("HOME_COMPETITIVE_COST", final_cost_home, 0.50, _project(home_metrics, _COMPONENT_RAW_KEYS)),
        _build_component("AWAY_COMPETITIVE_COST", -final_cost_away, 0.50, _project(away_metrics, _COMPONENT_RAW_KEYS)),
        _build_component("M5_RELATIVE_EDGE", m5_edge, 1.00, {
            "formula": FORMULAS["m5_edge"], "numerator": m5_numerator, "reference": EDGE_REFERENCE,
            "final_cost_home": final_cost_home, "final_cost_away": final_cost_away,
        }),
    ]

    raw = {
        **context_raw,
        "home": _project(home_metrics, _TEAM_RAW_KEYS),
        "away": _project(away_metrics, _TEAM_RAW_KEYS),
        "m5_numerator": m5_numerator,
        "m5_reference": EDGE_REFERENCE,
        "m5_edge": m5_edge,
        "m5_abs_edge": abs(m5_edge),
        "m5_pressure_side": m5_pressure_side,
        "m5_status": m5_status,
        "m5_status_reason": m5_status_reason,
        "formula": FORMULAS,
        "sealed_rules": [
            "M5 applies only after at least 70% of the regular season, with games remaining.",
            "M5 measures contextual competitive cost, not motivation, team strength, PPG, goal difference or form.",
            "Boundaries come from the berth allocation and the retention objectives.",
            "A boundary costs the value that changes between its two outcomes, scaled by its urgency.",
            "Values come from the profile's competitive values and M5's scale; a live boundary without one is INSUFFICIENT_DATA.",
            "Each team is priced at its most expensive boundary; ties go to defending.",
            "M5_EDGE compares both costs against a fixed reference; it emits M5_PRESSURE_SIDE, not M5_BIAS.",
        ],
    }

    return ModuleResult(
        pillar_id="pillar_1_team_structure",
        module_id="M5",
        module_name="Contextual Competitive Cost Engine",
        event_id=event_id,
        participants=participants,
        value=m5_edge if m5_status == "ACTIVE" else 0.0,
        bias=m5_pressure_side,
        strength=module_strength,
        components=components,
        raw=raw,
    )
