"""M5 - Contextual Competitive Cost Engine.

After at least 70% of the regular season has been played, this module measures
how expensive it would be competitively not to add points in the current match.
It does not use recent form, goal difference, odds, H2H, PPG, streaks, or market
signals.

The boundaries come from ``modules.competition.competitive_boundaries``: each
team defends the outcome it holds, chases the next one or avoids relegation, and
is priced at the most expensive of those boundaries.
"""

from __future__ import annotations

import logging
from dataclasses import asdict
import math
from typing import Any, Dict, Iterable, List, Optional, Tuple

from modules.pillars.common import (
    ModuleComponentResult,
    ModuleResult,
    clamp,
    classify_strength,
)
from modules.competition.competitive_boundaries import DEFEND, Boundary, team_boundaries
from modules.competition.competitive_rules import CompetitionRules
from modules.competition.rule_terms import AccessPath, ObjectiveType
from modules.pillars.context import CompetitionContext, EventIdentity

logger = logging.getLogger(__name__)

LATE_SEASON_MIN_COMPLETION_RATIO = 0.70
NO_APPLICABLE_OBJECTIVE = "NO_APPLICABLE_OBJECTIVE"

BASE_SEVERITY = {
    ObjectiveType.COMPETITION_QUALIFICATION: 0.70,
    ObjectiveType.PHASE_QUALIFICATION: 0.85,
    ObjectiveType.DIVISION_RETENTION: 1.00,
    NO_APPLICABLE_OBJECTIVE: 0.00,
}

REGIME_MULTIPLIER = {
    "QUALIFYING_POSITION": 1.00,
    "DIRECT_RELEGATION_POSITION": 1.25,
    "RELEGATION_PLAYOFF_POSITION": 1.25,
    NO_APPLICABLE_OBJECTIVE: 0.00,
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


def _extract_points(record: Any) -> Optional[float]:
    if not isinstance(record, dict):
        return None
    for key in ("points", "pts"):
        value = _coerce_float(record.get(key))
        if value is not None:
            return value
    return None


def _extract_rank(record: Any) -> Optional[int]:
    if not isinstance(record, dict):
        return None
    for key in ("rank", "position", "current_rank", "standing_rank"):
        value = _coerce_int(record.get(key))
        if value is not None and value > 0:
            return value
    return None


def _extract_games_played(record: Any) -> Optional[int]:
    if not isinstance(record, dict):
        return None
    for key in ("games_played", "gp", "matches"):
        value = _coerce_int(record.get(key))
        if value is not None and value >= 0:
            return value
    return None


def _standing_is_valid(record: Any) -> bool:
    points = _extract_points(record)
    rank = _extract_rank(record)
    return points is not None and rank is not None and points >= 0 and rank > 0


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
    if isinstance(direct_standing, dict) and _extract_points(direct_standing) is not None and _extract_rank(direct_standing) is not None:
        return direct_standing
    return _find_standing_by_team(current_standings, team_name)


def _regime_state(boundary: Boundary) -> str:
    if boundary.objective_type != ObjectiveType.DIVISION_RETENTION:
        return "QUALIFYING_POSITION"
    return ("RELEGATION_PLAYOFF_POSITION" if boundary.relegation_path == AccessPath.PLAYOFF
            else "DIRECT_RELEGATION_POSITION")


def _calculate_urgency_factor(gap: Optional[float], horizon: Optional[float]) -> Tuple[float, float, float]:
    """Share of the horizon still open: 1 at a level gap, 0 once the gap cannot be closed."""
    if horizon is None or horizon <= 0:
        return 0.0, 0.0, 0.0

    gap_for_urgency = max(gap or 0.0, 0.0)
    raw_value = 1.0 - (gap_for_urgency / float(horizon))
    urgency_factor = clamp(raw_value, 0.0, 1.0)
    return urgency_factor, gap_for_urgency, raw_value


def _calculate_final_cost(
    base_severity: float,
    regime_multiplier: float,
    urgency_factor: float,
) -> float:
    return base_severity * regime_multiplier * urgency_factor


def _price_boundary(boundary: Boundary) -> Dict[str, Any]:
    regime_state = _regime_state(boundary)
    base_severity = BASE_SEVERITY[boundary.objective_type]
    regime_multiplier = REGIME_MULTIPLIER[regime_state]
    urgency_factor, gap_for_urgency, urgency_raw = _calculate_urgency_factor(boundary.gap, boundary.horizon)
    return {
        "objective_type": boundary.objective_type,
        "boundary_side": boundary.side,
        "outcome": boundary.outcome,
        "rival": boundary.rival,
        "regime_state": regime_state,
        "table": boundary.table,
        "points_cutoff": boundary.cutoff,
        "gap": boundary.gap,
        "horizon": boundary.horizon,
        "gap_for_urgency": gap_for_urgency,
        "urgency_factor": urgency_factor,
        "urgency_formula_raw": urgency_raw,
        "base_severity": base_severity,
        "regime_multiplier": regime_multiplier,
        "final_cost": _calculate_final_cost(base_severity, regime_multiplier, urgency_factor),
    }


def _build_team_metrics(
    *,
    team_label: str,
    team_name: Optional[str],
    standing: Optional[Dict[str, Any]],
    standings_by_name: Dict[str, Any],
    rules: CompetitionRules,
    berth_allocation: Any,
    total_season_games: Optional[int],
    games_remaining: Optional[int],
    max_points_remaining: Optional[float],
    debug_mode: bool = False,
) -> Dict[str, Any]:
    """The most expensive boundary of the team: defending its place, chasing the next or avoiding relegation."""
    points = _extract_points(standing)
    rank = _extract_rank(standing)
    games_played = _extract_games_played(standing)
    found = team_boundaries(
        team_name, standings_by_name, rules, berth_allocation, games_per_team=total_season_games,
    ) if team_name in standings_by_name and total_season_games else None
    rule_reason = found.issue if found is not None else None
    priced = [] if found is None or rule_reason else [_price_boundary(b) for b in found.boundaries]
    # Ties go to defending: losing a place already held weighs more than missing the next one.
    chosen = max(priced, key=lambda item: (item["final_cost"], item["boundary_side"] == DEFEND), default=None)
    if chosen is None:
        chosen = {
            "objective_type": None if rule_reason else NO_APPLICABLE_OBJECTIVE,
            "boundary_side": None, "outcome": None, "rival": None,
            "regime_state": None if rule_reason else NO_APPLICABLE_OBJECTIVE,
            "table": None, "points_cutoff": None, "gap": None, "horizon": None, "gap_for_urgency": 0.0,
            "urgency_factor": 0.0, "urgency_formula_raw": 0.0,
            "base_severity": 0.0, "regime_multiplier": 0.0, "final_cost": 0.0,
        }
    if debug_mode:
        _debug_section(f"Métricas del equipo: {team_label} ({team_name})")
        _debug_line("rank=%s points=%s games_played=%s objective_type=%s side=%s outcome=%s rival=%s reason=%s",
                    rank, points, games_played, chosen["objective_type"], chosen["boundary_side"],
                    chosen["outcome"], chosen["rival"], rule_reason)
        for item in priced:
            _debug_line("  frontera %s %s %s vs %s (%s): gap=%s horizon=%s cost=%s", item["objective_type"],
                        item["boundary_side"], item["outcome"], item["rival"], item["table"], item["gap"], item["horizon"],
                        _fmt(item["final_cost"]))
        if found is not None and found.unsupported:
            _debug_line("  escaleras omitidas: %s", ", ".join(found.unsupported))
        _debug_formula("URGENCY_FACTOR", "clamp(1 - max(gap, 0) / horizon, 0, 1)",
                       f"gap={chosen['gap']}, horizon={chosen['horizon']}", chosen["urgency_factor"])
        _debug_formula("FINAL_COMPETITIVE_COST", "base_severity * regime_multiplier * urgency_factor",
                       f"{chosen['base_severity']} * {chosen['regime_multiplier']} * {chosen['urgency_factor']}",
                       chosen["final_cost"])
    return {
        **chosen,
        "team": team_name, "team_label": team_label,
        "points": points, "rank": rank, "games_played": games_played,
        "games_remaining": games_remaining, "max_points_remaining": max_points_remaining,
        "rule_reason": rule_reason,
        "boundaries": priced,
        "unsupported_boundaries": list(found.unsupported) if found is not None else [],
    }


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
    if home_metrics["rank"] <= 0 or away_metrics["rank"] <= 0:
        return "INVALID", "invalid_team_rank"
    if home_metrics["points"] < 0 or away_metrics["points"] < 0:
        return "INVALID", "invalid_team_rank"
    for metrics in (home_metrics, away_metrics):
        if metrics["rule_reason"]:
            return "INSUFFICIENT_DATA", metrics["rule_reason"]
    if (
        home_metrics["objective_type"] != NO_APPLICABLE_OBJECTIVE
        and home_metrics["points_cutoff"] is None
    ) or (
        away_metrics["objective_type"] != NO_APPLICABLE_OBJECTIVE
        and away_metrics["points_cutoff"] is None
    ):
        return "INSUFFICIENT_DATA", "missing_points_or_rank"
    for metrics in (home_metrics, away_metrics):
        if metrics["max_points_remaining"] is None or metrics["max_points_remaining"] <= 0:
            return "INSUFFICIENT_DATA", "no_remaining_points_window"
    return "ACTIVE", "active"


def _serialize_team_raw(metrics: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "team": metrics["team"],
        "points": metrics["points"],
        "rank": metrics["rank"],
        "games_played": metrics["games_played"],
        "games_remaining": metrics["games_remaining"],
        "max_points_remaining": metrics["max_points_remaining"],
        "objective_type": metrics["objective_type"],
        "regime_state": metrics["regime_state"],
        "boundary_side": metrics["boundary_side"],
        "outcome": metrics["outcome"],
        "rival": metrics["rival"],
        "rule_reason": metrics["rule_reason"],
        "points_cutoff": metrics["points_cutoff"],
        "gap": metrics["gap"],
        "horizon": metrics["horizon"],
        "urgency_factor": metrics["urgency_factor"],
        "base_severity": metrics["base_severity"],
        "regime_multiplier": metrics["regime_multiplier"],
        "final_cost": metrics["final_cost"],
        "boundaries": metrics["boundaries"],
        "unsupported_boundaries": metrics["unsupported_boundaries"],
    }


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
    total_season_games = _coerce_int(
        rules.regular_season_games(event_identity.season_year) if rules else None
    )
    games_played_home = _extract_games_played(home_standing)
    games_played_away = _extract_games_played(away_standing)
    games_played_reference = _games_played_reference([
        games_played_home,
        games_played_away,
        *(_extract_games_played(standing) for _, standing in _standings_items(current_standings)),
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
            "total_season_games_source": "competitive_rules.regular_season_games(season_year)",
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
                "m5_strength": season_status,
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
        _debug_line("BASE_SEVERITY: %s", _fmt(BASE_SEVERITY))
        _debug_line("REGIME_MULTIPLIER: %s", _fmt(REGIME_MULTIPLIER))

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
            rank = _extract_rank(record)
            points = _extract_points(record)
            if rank is not None and points is not None:
                name = _extract_record_name(record) or "Unknown"
                gp = _extract_games_played(record)
                gp_str = str(gp) if gp is not None else "N/A"
                valid_records.append((rank, name, points, gp_str))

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
    home_metrics = _build_team_metrics(
        team_label="HOME",
        team_name=home_team,
        standing=home_standing,
        standings_by_name=standings_by_name,
        rules=rules,
        berth_allocation=competition_context.berth_allocation,
        total_season_games=total_season_games,
        games_remaining=games_remaining["home"],
        max_points_remaining=max_points_remaining["home"],
        debug_mode=debug_mode,
    )
    away_metrics = _build_team_metrics(
        team_label="AWAY",
        team_name=away_team,
        standing=away_standing,
        standings_by_name=standings_by_name,
        rules=rules,
        berth_allocation=competition_context.berth_allocation,
        total_season_games=total_season_games,
        games_remaining=games_remaining["away"],
        max_points_remaining=max_points_remaining["away"],
        debug_mode=debug_mode,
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
    m5_denominator = abs(final_cost_home) + abs(final_cost_away)
    if m5_denominator == 0:
        m5_edge = 0.0
    else:
        m5_edge = clamp(m5_numerator / m5_denominator)
    m5_abs_edge = abs(m5_edge)
    m5_pressure_side = _pressure_side_from_edge(m5_edge)
    m5_strength = classify_strength(m5_edge) if m5_status == "ACTIVE" else m5_status

    if debug_mode:
        _debug_section("Cálculo de Relación y Ventaja (M5_EDGE)")
        _debug_line("Costo Local (final_cost_home): %s", _fmt(final_cost_home))
        _debug_line("Costo Visitante (final_cost_away): %s", _fmt(final_cost_away))

        # formula for relative edge
        _debug_formula(
            "M5_RELATIVE_EDGE",
            "(final_cost_home - final_cost_away) / (abs(final_cost_home) + abs(final_cost_away))",
            f"({_fmt(final_cost_home)} - {_fmt(final_cost_away)}) / (abs({_fmt(final_cost_home)}) + abs({_fmt(final_cost_away)}))",
            _fmt(m5_edge),
            f"Diferencia de costo competitivo relativo, bias hacia {m5_pressure_side} con fuerza {m5_strength}"
        )

        _debug_section("Resumen del Output")
        _debug_line("M5_EDGE: %s", _fmt(m5_edge))
        _debug_line("M5_PRESSURE_SIDE: %s", _fmt(m5_pressure_side))
        _debug_line("M5_STRENGTH: %s", _fmt(m5_strength))
        _debug_line("M5_STATUS: %s (%s)", _fmt(m5_status), _fmt(m5_status_reason))
        _debug_line("Componentes:")
        _debug_line("  - HOME_COMPETITIVE_COST: edge=%s, weight=0.50", _fmt(final_cost_home))
        _debug_line("  - AWAY_COMPETITIVE_COST: edge=%s, weight=0.50", _fmt(-final_cost_away))
        _debug_line("  - M5_RELATIVE_EDGE: edge=%s, weight=1.00", _fmt(m5_edge))

    home_component_raw = {
        "objective_type": home_metrics["objective_type"],
        "regime_state": home_metrics["regime_state"],
        "points": home_metrics["points"],
        "rank": home_metrics["rank"],
        "points_cutoff": home_metrics["points_cutoff"],
        "gap": home_metrics["gap"],
        "urgency_factor": home_metrics["urgency_factor"],
        "base_severity": home_metrics["base_severity"],
        "regime_multiplier": home_metrics["regime_multiplier"],
        "final_cost": home_metrics["final_cost"],
    }
    away_component_raw = {
        "objective_type": away_metrics["objective_type"],
        "regime_state": away_metrics["regime_state"],
        "points": away_metrics["points"],
        "rank": away_metrics["rank"],
        "points_cutoff": away_metrics["points_cutoff"],
        "gap": away_metrics["gap"],
        "urgency_factor": away_metrics["urgency_factor"],
        "base_severity": away_metrics["base_severity"],
        "regime_multiplier": away_metrics["regime_multiplier"],
        "final_cost": away_metrics["final_cost"],
    }

    components = [
        _build_component(
            "HOME_COMPETITIVE_COST",
            float(home_metrics["final_cost"]),
            0.50,
            home_component_raw,
        ),
        _build_component(
            "AWAY_COMPETITIVE_COST",
            -float(away_metrics["final_cost"]),
            0.50,
            away_component_raw,
        ),
        _build_component(
            "M5_RELATIVE_EDGE",
            m5_edge,
            1.00,
            {
                "formula": "(FINAL_COST_HOME - FINAL_COST_AWAY) / (abs(FINAL_COST_HOME) + abs(FINAL_COST_AWAY))",
                "numerator": m5_numerator,
                "denominator": m5_denominator,
                "final_cost_home": final_cost_home,
                "final_cost_away": final_cost_away,
            },
        ),
    ]

    raw = {
        **context_raw,
        "home": _serialize_team_raw(home_metrics),
        "away": _serialize_team_raw(away_metrics),
        "m5_numerator": m5_numerator,
        "m5_denominator": m5_denominator,
        "m5_edge": m5_edge,
        "m5_abs_edge": m5_abs_edge,
        "m5_pressure_side": m5_pressure_side,
        "m5_strength": m5_strength,
        "m5_status": m5_status,
        "m5_status_reason": m5_status_reason,
        "formula": {
            "urgency_factor": "1 - (GAP / HORIZON)",
            "final_cost": "BASE_SEVERITY * REGIME_MULTIPLIER * URGENCY_FACTOR",
            "m5_edge": "(FINAL_COST_HOME - FINAL_COST_AWAY) / (abs(FINAL_COST_HOME) + abs(FINAL_COST_AWAY))",
        },
        "sealed_rules": [
            "M5 applies only after at least 70% of the regular season, with games remaining.",
            "M5 measures contextual competitive cost.",
            "M5 does not measure emotional motivation.",
            "M5 does not measure team strength.",
            "M5 does not use PPG.",
            "M5 does not use goal difference.",
            "M5 does not use recent form.",
            "Boundaries come from the berth allocation and the retention objectives.",
            "Each team is priced at its most expensive boundary: defending its outcome or chasing the next.",
            "The cutoff is the closest rival in points; the horizon is what the side closing the gap can still add.",
            "FINAL_COST = BASE_SEVERITY * REGIME_MULTIPLIER * URGENCY_FACTOR.",
            "M5_EDGE uses the relative formula.",
            "M5 emits M5_PRESSURE_SIDE, not M5_BIAS.",
            "The side with greater FINAL_COST has greater measurable competitive pressure.",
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
        strength=m5_strength,
        components=components,
        raw=raw,
    )
