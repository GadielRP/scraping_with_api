"""Select the Historical Reference Line from a raw OddsPapi /historical-odds payload.

The current main line comes from /odds (``select_current_lines``) and is never
changed here. This policy chooses, per bookmaker and line family, the line whose
history is analysed:

1. A valid joint observation is an instant at or before the boundary when every
   choice of the line is active and priced above the placeholder price.
2. A line can carry an opening when it has a valid joint observation at or
   before ``kickoff - min_history_minutes`` (the opening span).
3. The current main line is also the reference when it can carry an opening.
4. Otherwise the reference is the most balanced line among those that can,
   each ranked by its last valid joint observation with ``select_current_lines``.
   Those prices only choose the line; gaps in history are never filled.
5. Without any such line there is no reference
   (``no_line_with_sufficient_history``).

The payload is read before historical filtering, so it remains available as a
whole for other analyses.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from infrastructure.persistence.repositories.market_mapping_repository import (
    MarketMappingIndex,
    MarketMappingRepository,
)
from modules.oddspapi.format_utils import normalize_source_id
from modules.oddspapi.historical_odds_normalizer import OddspapiHistoricalOddsNormalizer
from modules.odds_ingestion.oddspapi_line_selection import select_current_lines


@dataclass(frozen=True)
class HistoricalReferenceSelection:
    """Reference cache rows plus the families that were evaluated."""

    rows: tuple[dict, ...] = ()
    evaluated_families: tuple[tuple[str, str], ...] = ()
    diagnostics: tuple[dict, ...] = ()

    def outcome_ids_by_bookmaker(self) -> dict[str, set[str]]:
        grouped: dict[str, set[str]] = {}
        for row in self.rows:
            grouped.setdefault(row["bookmaker_slug"], set()).add(row["source_outcome_id"])
        return grouped


@dataclass(frozen=True)
class _Line:
    market_id: str
    first_valid_at: datetime | None
    last_valid: dict[str, dict] | None  # source outcome id -> {"price", "limit"}
    outcome_ids: tuple[str, ...]


def _decimal(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() else None


def _ticks(outcome: dict) -> list[tuple[datetime, dict]]:
    """Priced ticks with UTC instants, read as the historical odds reader reads them."""
    players = outcome.get("players")
    return [
        tick
        for history in (players.values() if isinstance(players, dict) else ())
        for tick in OddspapiHistoricalOddsNormalizer.ordered_priced_ticks(history)
    ]


def _line(
    market_id: str,
    market: dict,
    resolution,
    index: MarketMappingIndex,
    expected: set[str],
    *,
    boundary: datetime,
    placeholder_max_price: Decimal,
) -> _Line:
    """Replay the line's ticks to find its first and last valid joint observation."""
    events: list[tuple[datetime, str, str, dict]] = []
    outcome_ids: list[str] = []
    for raw_outcome_id, outcome in (market.get("outcomes") or {}).items():
        if not isinstance(outcome, dict):
            continue
        choice = MarketMappingRepository.resolve_outcome(
            index, market_source_mapping_id=resolution.mapping_id, source_outcome_id=raw_outcome_id,
        )
        outcome_id = normalize_source_id(raw_outcome_id)
        if not choice.resolved or outcome_id is None:
            continue
        outcome_ids.append(outcome_id)
        for at, tick in _ticks(outcome):
            if at <= boundary:
                events.append((at, choice.canonical_choice_name, outcome_id, tick))
    events.sort(key=lambda event: event[0])

    state: dict[str, tuple[str, dict]] = {}
    first_valid_at = None
    last_valid = None
    for position, (at, choice_name, outcome_id, tick) in enumerate(events):
        state[choice_name] = (outcome_id, tick)
        if position + 1 < len(events) and events[position + 1][0] == at:
            continue  # evaluate once all ticks of the same instant are applied
        if expected and set(state) == expected and all(
            current.get("active") is not False
            and (price := _decimal(current.get("price"))) is not None
            and price > placeholder_max_price
            for _, current in state.values()
        ):
            first_valid_at = first_valid_at or at
            last_valid = {
                outcome: {"price": current.get("price"), "limit": current.get("limit")}
                for outcome, current in state.values()
            }
    return _Line(market_id, first_valid_at, last_valid, tuple(outcome_ids))


def _rank(lines: list[_Line], markets: dict, index, source_sport_id) -> _Line | None:
    """Most balanced line by its last valid joint observation, as select_current_lines ranks."""
    shaped = {
        line.market_id: {
            **{key: value for key, value in markets[line.market_id].items() if key != "outcomes"},
            "outcomes": {
                outcome_id: {"players": {"0": {"price": quote["price"], "limit": quote["limit"], "active": True}}}
                for outcome_id, quote in line.last_valid.items()
            },
        }
        for line in lines
    }
    selection = select_current_lines(
        shaped, market_mapping_index=index, source_sport_id=source_sport_id, require_active_quotes=False,
    )
    by_id = {line.market_id: line for line in lines}
    winners = [by_id[market_id] for market_id in selection.selected_market_ids if market_id in by_id]
    return winners[0] if len(winners) == 1 else None


def select_historical_reference_lines(
    raw_payload: dict | None,
    *,
    current_outcome_ids_by_bookmaker: Mapping[str, Collection[object]],
    current_market_keys_by_bookmaker: Mapping[str, Collection[str]] | None = None,
    kickoff_utc: datetime,
    boundary_utc: datetime,
    min_history_minutes: float,
    placeholder_max_price: float,
    market_mapping_index: MarketMappingIndex | None,
    source_sport_id: Any,
) -> HistoricalReferenceSelection:
    """Choose the Historical Reference Line of each family with a current main line."""
    bookmakers = (raw_payload or {}).get("bookmakers")
    if market_mapping_index is None or not isinstance(bookmakers, dict):
        return HistoricalReferenceSelection()
    boundary = min(boundary_utc, kickoff_utc)
    opening_deadline = kickoff_utc - timedelta(minutes=float(min_history_minutes))
    placeholder = Decimal(str(placeholder_max_price))
    expected_by_mapping: dict[int, set[str]] = {}
    for (mapping_id, _), outcome in market_mapping_index.outcome_mappings.items():
        if outcome.resolved and outcome.canonical_choice_name:
            expected_by_mapping.setdefault(mapping_id, set()).add(outcome.canonical_choice_name)

    rows: list[dict] = []
    evaluated: list[tuple[str, str]] = []
    diagnostics: list[dict] = []
    for raw_slug, bookmaker in bookmakers.items():
        slug = str(raw_slug).strip().lower()
        current_ids = {str(value) for value in current_outcome_ids_by_bookmaker.get(slug) or ()}
        markets = bookmaker.get("markets") if isinstance(bookmaker, dict) else None
        if not current_ids or not isinstance(markets, dict):
            continue
        families: dict[str, list[_Line]] = {}
        current_by_family: dict[str, list[_Line]] = {}
        for raw_market_id, market in markets.items():
            market_id = normalize_source_id(raw_market_id)
            if market_id is None or not isinstance(market, dict) or market.get("isLive"):
                continue
            resolution = MarketMappingRepository.resolve_market(
                market_mapping_index, source="oddspapi", source_sport_id=source_sport_id,
                source_market_id=market_id,
            )
            if not resolution.resolved or not resolution.requires_line_value:
                continue
            line = _line(
                market_id, market, resolution, market_mapping_index,
                expected_by_mapping.get(resolution.mapping_id, set()),
                boundary=boundary, placeholder_max_price=placeholder,
            )
            key = resolution.canonical_market_key
            families.setdefault(key, []).append(line)
            if current_ids.intersection(line.outcome_ids):
                current_by_family.setdefault(key, []).append(line)

        current_keys = set(current_by_family) | {
            str(key) for key in (current_market_keys_by_bookmaker or {}).get(slug) or ()
        }
        for key in sorted(current_keys & set(families)):
            evaluated.append((slug, key))
            can_open = [line for line in families[key] if line.first_valid_at and line.first_valid_at <= opening_deadline]
            current = [line for line in current_by_family.get(key, []) if line in can_open]
            if current:
                reference, reason = (current[0] if len(current) == 1 else _rank(current, markets, market_mapping_index, source_sport_id)), "current_line_has_history"
            elif can_open:
                reference, reason = _rank(can_open, markets, market_mapping_index, source_sport_id), "alternative_line_selected"
            else:
                reference, reason = None, "no_line_with_sufficient_history"
            diagnostics.append({
                "bookmakerSlug": slug,
                "canonicalMarketKey": key,
                "reason": reason if reference is not None or reason == "no_line_with_sufficient_history" else "ambiguous_reference",
                "currentMarketIds": [line.market_id for line in current_by_family.get(key, [])],
                "referenceMarketId": reference.market_id if reference else None,
                "referenceFirstValidAt": reference.first_valid_at.isoformat() if reference else None,
            })
            if reference is None:
                continue
            rows.extend(
                {
                    "bookmaker_slug": slug,
                    "source_market_id": reference.market_id,
                    "source_outcome_id": outcome_id,
                    "canonical_market_key": key,
                    "is_exchange": False,
                }
                for outcome_id in reference.outcome_ids
            )
    return HistoricalReferenceSelection(tuple(rows), tuple(evaluated), tuple(diagnostics))


__all__ = ["HistoricalReferenceSelection", "select_historical_reference_lines"]
