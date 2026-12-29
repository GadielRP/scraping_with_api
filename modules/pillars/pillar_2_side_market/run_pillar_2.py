"""Composition boundary for P2's independent market readings."""

from modules.pillars.market_evaluation import (
    FIRST_FIVE,
    FIRST_HALF,
    FT,
    FT_OT,
    missing_markets,
    prepare_event_markets,
)
from modules.pillars.profile_evaluation import evaluate_snapshot_profile
from .signal_engine import (
    ENGINE_VERSION,
    build_p2_executive_summary,
    build_p2_signal_profile,
    interpret_p2_result,
)
from .snapshot_policy import extract_p2_market_snapshot

ANALYTICAL_FIELDS = frozenset(
    (
        "PIN_EDGE",
        "B365_EDGE",
        "BOOK_RELATION",
        "BOOK_GAP",
        "REP_EDGE",
        "LINE_GAP",
        "PRICE_GAP",
        "FT_1X2_HANDICAP_RELATION",
        "FT_HANDICAP_CROSS_MARKET_GAP",
        "1H_1X2_HANDICAP_RELATION",
        "1H_HANDICAP_CROSS_MARKET_GAP",
        "FT_1X2_AH_RELATION",
        "FT_CROSS_MARKET_GAP",
        "1H_1X2_AH_RELATION",
        "1H_CROSS_MARKET_GAP",
        "FT_1H_1X2_RELATION",
        "FT_1H_1X2_GAP",
        "BACK_EDGE",
        "LAY_EDGE",
        "BACK_LAY_RELATION",
        "EXCHANGE_INTERNAL_GAP",
        "HOME_SPREAD",
        "AWAY_SPREAD",
        "SIDE_SPREAD",
        "RELATION",
        "GAP",
        "LINE_DIFF_RAW",
    )
)


def calculate_pillar_2(
    event_context,
    odds_trajectory_context,
    *,
    target_selection,
    debug_mode=False,
    market_evaluation=None
):
    evaluation = market_evaluation or prepare_event_markets(
        odds_trajectory_context, target_selection, event_context
    )
    result = evaluate_snapshot_profile(
        event_context,
        evaluation,
        pillar=2,
        engine_version=ENGINE_VERSION,
        extract=extract_p2_market_snapshot,
        build=build_p2_signal_profile,
        metric_fields=ANALYTICAL_FIELDS,
        debug_mode=debug_mode,
    )
    result["INTERPRETATION"] = interpret_p2_result(result)
    result["EXECUTIVE_SUMMARY"] = build_p2_executive_summary(
        result, result["INTERPRETATION"]
    )
    selected = evaluation.selection.get("selected_period")
    periods = {FIRST_HALF, *((selected,) if selected else (FT, FT_OT))}
    families = {"Asian Handicap", "Handicap"}
    families |= {
        line.market_group
        for line in evaluation.lines
        if line.market_group in ("1X2", "Home/Away")
    } or {"1X2"}
    if any(line.market_period == FIRST_FIVE for line in evaluation.lines):
        periods.add(FIRST_FIVE)
    result["EXECUTIVE_SUMMARY"]["missing_markets"] = missing_markets(
        result["coverage"], families, periods
    )
    return result


__all__ = ["ENGINE_VERSION", "calculate_pillar_2"]
