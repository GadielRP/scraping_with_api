"""M7 - Opponent Expectation Engine.

Measures team performance against opponent difficulty rather than the result
alone. Positive values favor HOME; negative values favor AWAY.
"""

from __future__ import annotations

import datetime
import logging
import math
from typing import Any, Dict, List, Optional, Tuple

from infrastructure.settings import Config
from modules.competition.rule_terms import RankingIssue, RankingStatus
from modules.pillars.common import (
    ModuleComponentResult,
    ModuleResult,
    calculate_bias,
    clamp,
)
from modules.pillars.context import CompetitionContext, EventIdentity
from modules.pillars.score_series import extract_score_for_against

logger = logging.getLogger(__name__)

_INITIAL_SEASON_GAMES_TO_SKIP = 1

_SKIPPABLE_HISTORICAL_RANK_REASONS = frozenset({
    RankingIssue.OFFICIAL_DECIDER_REQUIRED,
    RankingIssue.OFFICIAL_DRAW_PENDING,
    RankingIssue.OFFICIAL_RESOLUTION_PENDING,
    RankingIssue.OFFICIAL_TIEBREAK_PENDING,
    RankingIssue.OFFICIAL_TIEBREAK_UNRESOLVED,
    RankingIssue.OPPONENT_SEASON_OPENER,
    RankingIssue.PLAYOFF_MATCH_PENDING,
    RankingIssue.UNIMPLEMENTED_MLB_FIVE_PLUS_TEAM_PROCEDURE,
})

_ROE_WEIGHT = 0.60
_GDOE_WEIGHT = 0.40

_EXPECTED_GD_FACTOR = 1.5
_GDOE_DIVISOR = 5.0

_MIN_VALID_GAMES_ACTIVE = 10
_MIN_VALID_GAMES_DEGRADED = 5

_M7_STRENGTH_THRESHOLDS = [
    (0.05, "VERY_LOW"),
    (0.15, "LOW"),
    (0.30, "MEDIUM"),
    (0.50, "HIGH"),
]

_M7_STRENGTH_MAX_LABEL = "VERY_HIGH"

_OPPONENT_NAME_KEYS = (
    "opponent_name",
    "opponent_team_name",
    "rival_name",
    "rival_team_name",
    "opponent",
)


# ---------------------------------------------------------------------------
# Debug logging helpers
# ---------------------------------------------------------------------------

def _debug_section(title: str) -> None:
    logger.info("========== M7_OPPONENT_EXPECTATION_ENGINE DEBUG | %s ==========", title)


def _debug_line(message: str, *args: Any) -> None:
    logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG | " + message, *args)


def _debug_formula(
    name: str,
    formula: str,
    substitution: str,
    result: Any,
    meaning: Optional[str] = None,
) -> None:
    logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG | %s", name)
    logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG |   Formula: %s", formula)
    logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG |   Sustitución: %s", substitution)
    logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG |   Resultado: %s", result)
    if meaning:
        logger.info("M7_OPPONENT_EXPECTATION_ENGINE DEBUG |   Lectura: %s", meaning)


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
        preview = ", ".join(f"{k}: {_fmt(v, decimals)}" for k, v in items)
        return f"{{{preview}}} (n={len(items)})"
    if isinstance(value, (list, tuple, set)):
        sequence = list(value)
        preview = ", ".join(_fmt(item, decimals) for item in sequence)
        return f"[{preview}] (n={len(sequence)})"
    return str(value)


def _format_timestamp(ts: Any) -> str:
    if ts is None:
        return "N/A"
    try:
        val = float(ts)
        if val > 0:
            dt = datetime.datetime.fromtimestamp(val, tz=datetime.timezone.utc)
            return dt.strftime("%y-%m-%d")
    except Exception:
        pass
    return str(ts)


def _coerce_float(value: Any) -> Optional[float]:
    """Convert values to float while treating invalid values as missing."""
    if value is None:
        return None
    try:
        coerced = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(coerced) or math.isinf(coerced):
        return None
    return coerced


def _coerce_int(value: Any) -> Optional[int]:
    """Convert values to int, accepting numeric strings and floats like 16.0."""
    float_value = _coerce_float(value)
    if float_value is None:
        return None
    int_value = int(float_value)
    if not math.isclose(float_value, float(int_value), abs_tol=1e-9):
        return None
    return int_value


def _safe_mean(values: List[float]) -> float:
    """Return the arithmetic mean, or 0.0 when the input is empty."""
    if not values:
        return 0.0
    return sum(values) / float(len(values))


def _population_std(values: List[float]) -> float:
    """Return population standard deviation for a numeric series."""
    if len(values) <= 1:
        return 0.0
    mean_value = _safe_mean(values)
    variance = sum((value - mean_value) ** 2 for value in values) / float(len(values))
    return math.sqrt(variance)


def _clamp(value: float, min_value: float = -1.0, max_value: float = 1.0) -> float:
    """Module-local wrapper around the shared clamp helper."""
    return clamp(value, min_value, max_value)




def _extract_timestamp_value(game: Dict[str, Any]) -> Optional[float]:
    for key in ("startTimestamp", "start_timestamp", "timestamp", "date"):
        value = _coerce_float(game.get(key))
        if value is not None:
            return value
    return None


def _resolve_max_rank(
    streak_analysis: Any,
    competition_context: CompetitionContext,
    debug_mode: bool = False,
) -> Tuple[Optional[int], str]:
    """Use the competition size from the profile bound to this event."""
    rules = competition_context.competitive_rules
    value = _coerce_int(rules.number_of_teams) if rules else None
    if value is not None and value > 1:
        return value, "competitive_rules.number_of_teams"
    return None, "unresolved"


def _extract_opponent_name(game: Dict[str, Any]) -> Optional[str]:
    for key in _OPPONENT_NAME_KEYS:
        value = game.get(key)
        if isinstance(value, dict):
            for nested_key in ("name", "teamName", "team_name", "short_name"):
                nested_value = value.get(nested_key)
                if nested_value is not None and str(nested_value).strip():
                    return str(nested_value).strip()
            continue
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def _extract_own_rank(game: Dict[str, Any]) -> Tuple[Optional[int], Optional[str]]:
    rank = _coerce_int(game.get("own_ranking"))
    if rank is not None and rank > 0:
        return rank, "game.own_ranking"

    team_standing = game.get("team_standing")
    if isinstance(team_standing, dict):
        rank = _coerce_int(team_standing.get("league_position"))
        if rank is not None and rank > 0:
            return rank, "game.team_standing.league_position"

    return None, None


def _filter_initial_season_games(
    results: List[Dict[str, Any]],
    initial_games_to_skip: int = _INITIAL_SEASON_GAMES_TO_SKIP,
    team_label: str = "",
    debug_mode: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    if initial_games_to_skip <= 0:
        return results, []

    indexed_games: List[Tuple[int, Dict[str, Any], Optional[float]]] = [
        (index, game, _extract_timestamp_value(game) if isinstance(game, dict) else None)
        for index, game in enumerate(results)
    ]

    sortable_games = sorted(
        indexed_games,
        key=lambda item: (
            0 if item[2] is not None else 1,
            item[2] if item[2] is not None else 0.0,
            -item[0],
        ),
    )
    filtered_indices = {index for index, _, _ in sortable_games[:initial_games_to_skip]}

    filtered_results: List[Dict[str, Any]] = []
    filtered_out_games: List[Dict[str, Any]] = []

    for index, game in enumerate(results):
        if index in filtered_indices:
            opp_name = _extract_opponent_name(game) if isinstance(game, dict) else None
            ts = _extract_timestamp_value(game) if isinstance(game, dict) else None
            filtered_out_games.append(
                {
                    "original_index": index,
                    "event_id": game.get("event_id") if isinstance(game, dict) else None,
                    "opponent_name": opp_name,
                    "startTimestamp": ts,
                    "reason": "initial_season_games_filter",
                }
            )
            if debug_mode:
                _debug_line("  [%s] Encuentro inicial OMITIDO (filtro de inicio de temporada): index=%d, event_id=%s, rival=%s, timestamp=%s",
                            team_label, index, _fmt(game.get("event_id") if isinstance(game, dict) else None), _fmt(opp_name), _format_timestamp(ts))
        else:
            filtered_results.append(game)

    return filtered_results, filtered_out_games


def _has_historical_standings_cutoff(game: Dict[str, Any]) -> bool:
    kickoff = _extract_timestamp_value(game)
    return kickoff is not None and _coerce_float(game.get("standings_as_of_timestamp")) == kickoff


def _historical_opponent_standing(game: Dict[str, Any]) -> Dict[str, Any]:
    standing = game.get("opponent_standing")
    if isinstance(standing, dict) and _has_historical_standings_cutoff(game):
        return standing
    return {}


def _historical_season_completion_ratio(game: Dict[str, Any]) -> Optional[float]:
    if _has_historical_standings_cutoff(game):
        for key in ("team_standing", "opponent_standing"):
            standing = game.get(key)
            if isinstance(standing, dict):
                ratio = _coerce_float(standing.get("season_completion_ratio"))
                if ratio is not None and 0.0 <= ratio <= 1.0:
                    return ratio
    return None


def _extract_opponent_rank(
    game: Dict[str, Any],
    max_rank: Optional[int] = None,
    team_label: str = "",
    game_index: int = 0,
    debug_mode: bool = False,
) -> Tuple[Optional[int], Optional[str]]:
    """Use only the standings snapshot computed before this historical game."""
    if max_rank is None or max_rank <= 1:
        return None, None

    opponent_standing = _historical_opponent_standing(game)
    if opponent_standing.get("league_ranking_status") != RankingStatus.UNRESOLVED:
        rank = _coerce_int(opponent_standing.get("league_position"))
        if rank is not None and 1 <= rank <= max_rank:
            if debug_mode:
                _debug_line("    [%s][%d] Puesto histórico del rival en toda la liga: %d", team_label, game_index, rank)
            return rank, "game.opponent_standing.league_position"
    return None, None


def _calculate_opponent_strength(opponent_rank: int, max_rank: int) -> Optional[float]:
    if max_rank <= 1:
        return None
    if opponent_rank < 1 or opponent_rank > max_rank:
        return None
    strength = (max_rank - opponent_rank) / float(max_rank - 1)
    return _clamp(strength, 0.0, 1.0)


def _calculate_expected_result(opp_strength: float) -> float:
    return _clamp(1.0 - (2.0 * opp_strength))


def _calculate_real_result(game_gd: float) -> int:
    if game_gd > 0:
        return 1
    if game_gd < 0:
        return -1
    return 0


def _calculate_roe(real_result: float, expected_result: float) -> float:
    return _clamp((real_result - expected_result) / 2.0)


def _calculate_expected_gd(expected_result: float) -> float:
    return expected_result * _EXPECTED_GD_FACTOR


def _calculate_gdoe(game_gd: float, expected_gd: float) -> float:
    return _clamp((game_gd - expected_gd) / _GDOE_DIVISOR)


def _calculate_context_score(roe: float, gdoe: float) -> float:
    score = (_ROE_WEIGHT * roe) + (_GDOE_WEIGHT * gdoe)
    return _clamp(score)


def _classify_game_context_score(score: float) -> str:
    if score >= 0.50:
        return "ELITE_OVERPERFORMANCE"
    if score >= 0.30:
        return "STRONG_OVERPERFORMANCE"
    if score >= 0.15:
        return "MODERATE_OVERPERFORMANCE"
    if score >= 0.05:
        return "LIGHT_OVERPERFORMANCE"
    if score > -0.05:
        return "NEUTRAL_EXPECTATION"
    if score > -0.15:
        return "LIGHT_UNDERPERFORMANCE"
    if score > -0.30:
        return "MODERATE_UNDERPERFORMANCE"
    if score > -0.50:
        return "STRONG_UNDERPERFORMANCE"
    return "SEVERE_CONTEXTUAL_COLLAPSE"


def _classify_m7_strength(edge: float) -> str:
    abs_edge = abs(edge)
    for threshold, label in _M7_STRENGTH_THRESHOLDS:
        if abs_edge < threshold:
            return label
    return _M7_STRENGTH_MAX_LABEL


def _skipped_game(index: int, team_label: str, reason: str, game: Any) -> Dict[str, Any]:
    record = game if isinstance(game, dict) else {}
    return {
        "index": index,
        "team_label": team_label,
        "opponent_name": _extract_opponent_name(record) if record else None,
        "event_id": record.get("event_id"),
        "game_timestamp": _extract_timestamp_value(record),
        "standings_as_of_timestamp": record.get("standings_as_of_timestamp"),
        "reason": reason,
    }


def _build_team_context_series(
    results: List[Dict[str, Any]],
    max_rank: int,
    team_label: str,
    debug_mode: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    valid_games: List[Dict[str, Any]] = []
    skipped_games: List[Dict[str, Any]] = []
    minimum_ratio = Config.M7_MIN_HISTORICAL_SEASON_COMPLETION_RATIO

    if debug_mode:
        _debug_section(f"Procesamiento de la Serie Contextual ({team_label})")
        _debug_line("building context series: total_games=%s max_rank=%s", len(results), max_rank)

    for index, game in enumerate(results):
        opp_name = _extract_opponent_name(game) if isinstance(game, dict) else "Desconocido"
        ts = _extract_timestamp_value(game) if isinstance(game, dict) else None
        
        if debug_mode:
            _debug_line("  [%s] Analizando partido %d: rival=%s, timestamp=%s", team_label, index + 1, opp_name, _format_timestamp(ts))

        if not isinstance(game, dict):
            skipped_games.append(_skipped_game(index, team_label, "not_a_dict", game))
            if debug_mode:
                _debug_line("    -> Omitido: el partido no es un diccionario")
            continue

        score = extract_score_for_against(game)
        if score is None:
            skipped_games.append(_skipped_game(index, team_label, "missing_score", game))
            if debug_mode:
                _debug_line("    -> Omitido: marcador no interpretable (missing_score)")
            continue

        if minimum_ratio > 0:
            historical_ratio = _historical_season_completion_ratio(game)
            if historical_ratio is not None and historical_ratio < minimum_ratio:
                skipped = _skipped_game(index, team_label, "BELOW_MINIMUM_HISTORICAL_SEASON_COMPLETION", game)
                skipped.update(season_completion_ratio=historical_ratio, minimum_season_completion_ratio=minimum_ratio)
                skipped_games.append(skipped)
                if debug_mode:
                    _debug_line("    -> Omitido: avance histórico de liga %.2f%% < %.2f%%", historical_ratio * 100, minimum_ratio * 100)
                continue

        goals_for, goals_against = score
        game_gd = goals_for - goals_against
        
        opponent_rank, opponent_rank_source = _extract_opponent_rank(
            game, max_rank, team_label, index + 1, debug_mode
        )
        if opponent_rank is None:
            historical = _historical_opponent_standing(game)
            global_reason = historical.get("league_ranking_reason")
            if (historical.get("league_ranking_status") == RankingStatus.UNRESOLVED
                    and historical.get("league_position") is None and isinstance(global_reason, str)
                    and global_reason in _SKIPPABLE_HISTORICAL_RANK_REASONS):
                skipped_games.append(_skipped_game(index, team_label, global_reason, game))
                if debug_mode:
                    _debug_line("    -> Omitido: puesto global histórico no disponible (%s)", global_reason)
                continue

            standing = game.get("opponent_standing")
            reason = (standing.get("league_ranking_reason", standing.get("ranking_reason"))
                      if isinstance(standing, dict) else None) or "NO_VALID_HISTORICAL_RANK"
            message = (
                f"M7 aborted: missing historical opponent rank; event_id={game.get('event_id')} "
                f"team={team_label} opponent={opp_name} game_date={_format_timestamp(ts)} "
                f"reason={reason} standings_as_of_timestamp={game.get('standings_as_of_timestamp')}"
            )
            logger.error(message)
            raise ValueError(message)

        opp_strength = _calculate_opponent_strength(opponent_rank, max_rank)
        if opp_strength is None:
            skipped_games.append(_skipped_game(index, team_label, "invalid_opponent_rank", game))
            if debug_mode:
                _debug_line("    -> Omitido: ranking del rival inválido o fuera de rango (invalid_opponent_rank, rank=%s, max_rank=%s)", _fmt(opponent_rank), _fmt(max_rank))
            continue

        own_rank, own_rank_source = _extract_own_rank(game)
        expected_result = _calculate_expected_result(opp_strength)
        real_result = _calculate_real_result(game_gd)
        roe = _calculate_roe(float(real_result), expected_result)
        expected_gd = _calculate_expected_gd(expected_result)
        gdoe = _calculate_gdoe(game_gd, expected_gd)
        game_context_score = _calculate_context_score(roe, gdoe)
        classification = _classify_game_context_score(game_context_score)

        if debug_mode:
            _debug_line("    Marcador: goles_favor=%s, goles_contra=%s -> game_gd=%s", _fmt(goals_for), _fmt(goals_against), _fmt(game_gd))
            _debug_formula(
                f"OPP_STRENGTH_{team_label}_{index+1}",
                "(max_rank - opponent_rank) / (max_rank - 1)",
                f"({max_rank} - {opponent_rank}) / ({max_rank} - 1)",
                _fmt(opp_strength),
                "Fuerza normalizada del oponente"
            )
            _debug_formula(
                f"EXPECTED_RESULT_{team_label}_{index+1}",
                "1.0 - (2.0 * opp_strength)",
                f"1.0 - (2.0 * {_fmt(opp_strength)})",
                _fmt(expected_result),
                "Resultado esperado"
            )
            _debug_formula(
                f"REAL_RESULT_{team_label}_{index+1}",
                "sign(game_gd)",
                f"sign({_fmt(game_gd)})",
                _fmt(real_result),
                "Resultado real obtenido (ganó=1, empató=0, perdió=-1)"
            )
            _debug_formula(
                f"ROE_{team_label}_{index+1}",
                "clamp((real_result - expected_result) / 2.0)",
                f"clamp(({_fmt(real_result)} - {_fmt(expected_result)}) / 2.0)",
                _fmt(roe),
                "Result Over Expectation (Rendimiento sobre expectativa de resultado)"
            )
            _debug_formula(
                f"EXPECTED_GD_{team_label}_{index+1}",
                "expected_result * 1.5",
                f"{_fmt(expected_result)} * 1.5",
                _fmt(expected_gd),
                "Diferencia de goles esperada"
            )
            _debug_formula(
                f"GDOE_{team_label}_{index+1}",
                "clamp((game_gd - expected_gd) / 5.0)",
                f"clamp(({_fmt(game_gd)} - {_fmt(expected_gd)}) / 5.0)",
                _fmt(gdoe),
                "Goal Difference Over Expectation (Diferencia de goles sobre expectativa)"
            )
            _debug_formula(
                f"GAME_CONTEXT_SCORE_{team_label}_{index+1}",
                "(0.60 * roe) + (0.40 * gdoe)",
                f"(0.60 * {_fmt(roe)}) + (0.40 * {_fmt(gdoe)})",
                _fmt(game_context_score),
                f"Puntuación de contexto del partido: {classification}"
            )

        valid_game = {
            "index": index,
            "team_label": team_label,
            "opponent_name": opp_name,
            "opponent_rank": opponent_rank,
            "opponent_rank_source": opponent_rank_source,
            "own_rank": own_rank,
            "own_rank_source": own_rank_source,
            "max_rank": max_rank,
            "goals_for": goals_for,
            "goals_against": goals_against,
            "game_gd": game_gd,
            "opp_strength": opp_strength,
            "expected_result": expected_result,
            "real_result": real_result,
            "roe": roe,
            "expected_gd": expected_gd,
            "gdoe": gdoe,
            "game_context_score": game_context_score,
            "context_classification": classification,
        }
        valid_games.append(valid_game)

    if debug_mode:
        _debug_line("Serie contextual completada para [%s]: valid_games=%d, skipped_games=%d",
                    team_label, len(valid_games), len(skipped_games))

    return valid_games, skipped_games


def _aggregate_team_context(series: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not series:
        return {
            "team_context_score": 0.0,
            "avg_roe": 0.0,
            "avg_gdoe": 0.0,
            "ceiling": 0.0,
            "floor": 0.0,
            "positives": 0,
            "negatives": 0,
            "neutrals": 0,
            "volatility": 0.0,
            "games_valid": 0,
        }

    scores = [float(game["game_context_score"]) for game in series]
    roes = [float(game["roe"]) for game in series]
    gdoes = [float(game["gdoe"]) for game in series]
    neutral_epsilon = 1e-9

    return {
        "team_context_score": _safe_mean(scores),
        "avg_roe": _safe_mean(roes),
        "avg_gdoe": _safe_mean(gdoes),
        "ceiling": max(scores),
        "floor": min(scores),
        "positives": sum(1 for score in scores if score > neutral_epsilon),
        "negatives": sum(1 for score in scores if score < -neutral_epsilon),
        "neutrals": sum(1 for score in scores if abs(score) < neutral_epsilon),
        "volatility": _population_std(scores),
        "games_valid": len(series),
    }


def _determine_status(home_valid_count: int, away_valid_count: int) -> Tuple[str, str]:
    if home_valid_count == 0 or away_valid_count == 0:
        return "INSUFFICIENT_DATA", "missing_valid_context_games_for_one_or_both_teams"
    if min(home_valid_count, away_valid_count) < _MIN_VALID_GAMES_DEGRADED:
        return "INSUFFICIENT_DATA", "valid_context_sample_below_minimum"
    if min(home_valid_count, away_valid_count) < _MIN_VALID_GAMES_ACTIVE:
        return "DEGRADED", "partial_context_sample"
    return "ACTIVE", "active"


def calculate_m7_opponent_expectation_engine(
    streak_analysis: Any,
    event_identity: EventIdentity,
    competition_context: CompetitionContext,
    debug_mode: bool = False,
) -> ModuleResult:
    event_id = event_identity.event_id
    participants = event_identity.participants_label or ""
    home_team = event_identity.home_team_name
    away_team = event_identity.away_team_name
    home_results = getattr(streak_analysis, "home_team_results", None) or []
    away_results = getattr(streak_analysis, "away_team_results", None) or []
    initial_games_to_skip = _INITIAL_SEASON_GAMES_TO_SKIP

    if debug_mode:
        _debug_section("Propósito del módulo")
        _debug_line("M7 mide el rendimiento del equipo contra la dificultad de los oponentes.")
        _debug_line("Valores positivos favorecen a HOME; valores negativos favorecen a AWAY.")

        _debug_section("Parámetros Globales y Constantes")
        _debug_line("INITIAL_SEASON_GAMES_TO_SKIP: %s", _fmt(_INITIAL_SEASON_GAMES_TO_SKIP))
        _debug_line("ROE_WEIGHT: %s", _fmt(_ROE_WEIGHT))
        _debug_line("GDOE_WEIGHT: %s", _fmt(_GDOE_WEIGHT))
        _debug_line("EXPECTED_GD_FACTOR: %s", _fmt(_EXPECTED_GD_FACTOR))
        _debug_line("GDOE_DIVISOR: %s", _fmt(_GDOE_DIVISOR))
        _debug_line("MIN_VALID_GAMES_ACTIVE: %s", _fmt(_MIN_VALID_GAMES_ACTIVE))
        _debug_line("MIN_VALID_GAMES_DEGRADED: %s", _fmt(_MIN_VALID_GAMES_DEGRADED))

        _debug_section("Datos del Evento")
        _debug_line("Event ID: %s", _fmt(event_id))
        _debug_line("Participantes: %s", _fmt(participants))
        _debug_line("Equipo Local (Home): %s", _fmt(home_team))
        _debug_line("Equipo Visitante (Away): %s", _fmt(away_team))

        _debug_section("Resolución de max_rank (Tamaño de la Liga)")

    max_rank, max_rank_source = _resolve_max_rank(
        streak_analysis, competition_context, debug_mode
    )

    if max_rank is None:
        return ModuleResult(
            pillar_id="pillar_1_team_structure", module_id="M7",
            module_name="Opponent Expectation Engine",
            event_id=event_identity.event_id,
            participants=event_identity.participants_label,
            value=0.0, bias="NONE", strength="INSUFFICIENT_DATA",
            raw={"m7_status": "INSUFFICIENT_DATA",
                 "m7_status_reason": "MISSING_COMPETITION_SIZE"},
        )

    if debug_mode:
        _debug_line("max_rank final resuelto = %d (fuente: %s)", max_rank, max_rank_source)
        _debug_section("Filtro de Temporada Inicial (Skip de partidos iniciales)")

    home_results_filtered, home_initial_filtered = _filter_initial_season_games(
        home_results,
        initial_games_to_skip,
        str(home_team or "HOME"),
        debug_mode,
    )
    away_results_filtered, away_initial_filtered = _filter_initial_season_games(
        away_results,
        initial_games_to_skip,
        str(away_team or "AWAY"),
        debug_mode,
    )

    home_series, home_skipped = _build_team_context_series(
        home_results_filtered,
        max_rank,
        str(home_team or "HOME"),
        debug_mode,
    )
    away_series, away_skipped = _build_team_context_series(
        away_results_filtered,
        max_rank,
        str(away_team or "AWAY"),
        debug_mode,
    )

    home_agg = _aggregate_team_context(home_series)
    away_agg = _aggregate_team_context(away_series)

    if debug_mode:
        _debug_section("Agregación de la Serie Contextual (HOME)")
        _debug_line("Agregado para HOME (%s):", _fmt(home_team))
        _debug_line("  - team_context_score (promedio): %s", _fmt(home_agg["team_context_score"]))
        _debug_line("  - avg_roe: %s", _fmt(home_agg["avg_roe"]))
        _debug_line("  - avg_gdoe: %s", _fmt(home_agg["avg_gdoe"]))
        _debug_line("  - ceiling (mejor partido): %s", _fmt(home_agg["ceiling"]))
        _debug_line("  - floor (peor partido): %s", _fmt(home_agg["floor"]))
        _debug_line("  - positives: %s, negatives: %s, neutrals: %s", _fmt(home_agg["positives"]), _fmt(home_agg["negatives"]), _fmt(home_agg["neutrals"]))
        _debug_line("  - volatility (desviación std): %s", _fmt(home_agg["volatility"]))
        _debug_line("  - games_valid: %s", _fmt(home_agg["games_valid"]))

        _debug_section("Agregación de la Serie Contextual (AWAY)")
        _debug_line("Agregado para AWAY (%s):", _fmt(away_team))
        _debug_line("  - team_context_score (promedio): %s", _fmt(away_agg["team_context_score"]))
        _debug_line("  - avg_roe: %s", _fmt(away_agg["avg_roe"]))
        _debug_line("  - avg_gdoe: %s", _fmt(away_agg["avg_gdoe"]))
        _debug_line("  - ceiling (mejor partido): %s", _fmt(away_agg["ceiling"]))
        _debug_line("  - floor (peor partido): %s", _fmt(away_agg["floor"]))
        _debug_line("  - positives: %s, negatives: %s, neutrals: %s", _fmt(away_agg["positives"]), _fmt(away_agg["negatives"]), _fmt(away_agg["neutrals"]))
        _debug_line("  - volatility (desviación std): %s", _fmt(away_agg["volatility"]))
        _debug_line("  - games_valid: %s", _fmt(away_agg["games_valid"]))

    m7_status, m7_status_reason = _determine_status(
        int(home_agg["games_valid"]),
        int(away_agg["games_valid"]),
    )

    home_team_context_score = float(home_agg["team_context_score"])
    away_team_context_score = float(away_agg["team_context_score"])
    m7_edge_raw = home_team_context_score - away_team_context_score
    m7_edge = _clamp(m7_edge_raw)
    if m7_status == "INSUFFICIENT_DATA":
        m7_edge = 0.0

    m7_bias = calculate_bias(m7_edge)
    m7_strength = _classify_m7_strength(m7_edge)

    if debug_mode:
        _debug_section("Validación de Estado del Motor")
        _debug_line("Estado M7 resuelto = %s (razón: %s)", _fmt(m7_status), _fmt(m7_status_reason))

        _debug_section("Cálculo de la Ventaja (M7_EDGE)")
        _debug_formula(
            "M7_EDGE_RAW",
            "home_team_context_score - away_team_context_score",
            f"{_fmt(home_team_context_score)} - {_fmt(away_team_context_score)}",
            _fmt(m7_edge_raw),
            "Diferencia cruda de los scores contextuales"
        )
        _debug_line("M7_EDGE (Clamped): %s", _fmt(m7_edge))

        _debug_section("Resumen de Output")
        _debug_line("M7_EDGE: %s", _fmt(m7_edge))
        _debug_line("M7_BIAS: %s", _fmt(m7_bias))
        _debug_line("M7_STRENGTH: %s", _fmt(m7_strength))
        _debug_line("M7_STATUS: %s (%s)", _fmt(m7_status), _fmt(m7_status_reason))
        _debug_line("-" * 60)

    components: List[ModuleComponentResult] = []
    if m7_status != "INSUFFICIENT_DATA":
        components = [
            ModuleComponentResult(
                name="TEAM_CONTEXT_SCORE_EDGE",
                edge=m7_edge,
                bias=m7_bias,
                strength=m7_strength,
                weight=1.0,
                weighted_edge=m7_edge,
                raw={
                    "formula": "HOME_TEAM_CONTEXT_SCORE - AWAY_TEAM_CONTEXT_SCORE",
                    "home_team_context_score": home_team_context_score,
                    "away_team_context_score": away_team_context_score,
                    "home_avg_roe": home_agg["avg_roe"],
                    "away_avg_roe": away_agg["avg_roe"],
                    "home_avg_gdoe": home_agg["avg_gdoe"],
                    "away_avg_gdoe": away_agg["avg_gdoe"],
                },
            )
        ]

    raw = {
        "module_version": "m7_opponent_expectation_engine_v2_3",
        "formula_profile": "m7_opponent_expectation_v2_3",
        "home_team": home_team,
        "away_team": away_team,
        "max_rank": max_rank,
        "max_rank_source": max_rank_source,
        "weights": {
            "roe": _ROE_WEIGHT,
            "gdoe": _GDOE_WEIGHT,
        },
        "constants": {
            "expected_gd_factor": _EXPECTED_GD_FACTOR,
            "gdoe_divisor": _GDOE_DIVISOR,
        },
        "filters": {
            "minimum_historical_season_completion_ratio": Config.M7_MIN_HISTORICAL_SEASON_COMPLETION_RATIO,
            "initial_season_games_to_skip": initial_games_to_skip,
            "home_initial_filtered_games": home_initial_filtered,
            "away_initial_filtered_games": away_initial_filtered,
        },
        "home": {
            "team": home_team,
            "aggregate": home_agg,
            "series": home_series,
            "skipped_games": home_skipped,
        },
        "away": {
            "team": away_team,
            "aggregate": away_agg,
            "series": away_series,
            "skipped_games": away_skipped,
        },
        "m7_edge_formula": "HOME_TEAM_CONTEXT_SCORE - AWAY_TEAM_CONTEXT_SCORE",
        "m7_edge_raw": m7_edge_raw,
        "m7_edge": m7_edge,
        "m7_abs_edge": abs(m7_edge),
        "m7_bias": m7_bias,
        "m7_strength": m7_strength,
        "m7_status": m7_status,
        "m7_status_reason": m7_status_reason,
    }

    return ModuleResult(
        pillar_id="pillar_1_team_structure",
        module_id="M7",
        module_name="Opponent Expectation Engine",
        event_id=event_id,
        participants=participants,
        value=m7_edge,
        bias=m7_bias,
        strength=m7_strength,
        components=components,
        raw=raw,
    )
