"""Historical Reference Line: chosen from the raw history, independent of the current main line."""

from datetime import datetime, timezone

from infrastructure.persistence.repositories.market_mapping_repository import (
    CanonicalMarketResolution,
    CanonicalOutcomeResolution,
    MarketMappingIndex,
)
from modules.odds_ingestion.adapters.oddspapi_market_adapter import OddspapiMarketAdapter
from modules.odds_ingestion.oddspapi_historical_line_selection import (
    select_historical_reference_lines,
)

KICKOFF = datetime(2026, 10, 20, 19, 0, tzinfo=timezone.utc)
DAY_BEFORE = "2026-10-19T12:00:00Z"
SUSPENDED = "2026-10-20T18:07:00Z"
REOPENED = "2026-10-20T18:55:00Z"

# Ajax-AZ shape: bet365 suspends its lines, reopens 3.5 and creates 3.25 (no history).
LINES = {
    "1010": ("2.5", [(DAY_BEFORE, 1.30, 3.40)]),
    "1012": ("3.5", [(DAY_BEFORE, 1.97, 1.69), (SUSPENDED, None, None), (REOPENED, 2.10, 1.63)]),
    "10176": ("3.25", [(REOPENED, 1.94, 1.79)]),
}


def _index():
    index = MarketMappingIndex({}, {})
    for number, (market_id, (line, _)) in enumerate(LINES.items(), start=1):
        index.market_mappings[("oddspapi", "10", market_id)] = CanonicalMarketResolution(
            resolved=True, mapping_id=number, canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time", canonical_market_group="Over/Under",
            canonical_market_period="Full Time", requires_line_value=True, source_handicap=line,
        )
        for side, choice in enumerate(("Over", "Under")):
            index.outcome_mappings[(number, f"{market_id}{side}")] = CanonicalOutcomeResolution(
                resolved=True, canonical_choice_name=choice,
            )
    return index


def _history(market_ids):
    markets = {}
    for market_id in market_ids:
        _, ticks = LINES[market_id]
        outcomes = {}
        for side in range(2):
            outcomes[f"{market_id}{side}"] = {"players": {"0": [
                {"createdAt": at, "price": 1.01, "active": False} if over is None else
                {"createdAt": at, "price": (over, under)[side], "active": True, "limit": 500}
                for at, over, under in ticks
            ]}}
        markets[market_id] = {"outcomes": outcomes}
    return {"fixtureId": "f1", "bookmakers": {"bet365": {"markets": markets}}}


def _select(market_ids, current):
    return select_historical_reference_lines(
        _history(market_ids),
        current_outcome_ids_by_bookmaker={"bet365": {f"{current}0", f"{current}1"}},
        kickoff_utc=KICKOFF, boundary_utc=KICKOFF, min_history_minutes=60,
        placeholder_max_price=1.02, market_mapping_index=_index(), source_sport_id="10",
    )


def test_line_without_history_gets_the_most_balanced_line_with_history_as_reference():
    selection = _select(LINES, current="10176")

    assert {row["source_market_id"] for row in selection.rows} == {"1012"}
    assert selection.evaluated_families == (("bet365", "over_under_full_time"),)
    assert selection.diagnostics[0]["reason"] == "alternative_line_selected"


def test_current_line_with_history_holds_both_roles():
    selection = _select(LINES, current="1012")

    assert {row["source_market_id"] for row in selection.rows} == {"1012"}
    assert selection.diagnostics[0]["reason"] == "current_line_has_history"


def test_no_line_with_history_marks_no_reference():
    selection = _select(["10176"], current="10176")

    assert selection.rows == ()
    assert selection.evaluated_families == (("bet365", "over_under_full_time"),)
    assert selection.diagnostics[0]["reason"] == "no_line_with_sufficient_history"


def test_adapter_keeps_reference_line_without_making_it_current():
    history = _history(LINES)
    payload = {"fixtureId": "f1", "sportId": "10", "bookmakerOdds": {
        "bet365": {"markets": {
            market_id: {"outcomes": {
                outcome_id: {"players": {"0": players["0"][-1]}}
                for outcome_id, players in ((oid, o["players"]) for oid, o in market["outcomes"].items())
            }}
            for market_id, market in history["bookmakers"]["bet365"]["markets"].items()
        }},
    }}

    adapted = OddspapiMarketAdapter.from_odds_response(
        payload, market_mapping_index=_index(), use_mainline_cache=True, persist_main_line_only=True,
        require_active_quotes=False,
        mainline_outcome_ids_by_bookmaker={"bet365": {"101760", "101761"}},
        historical_reference_outcome_ids_by_bookmaker={"bet365": {"10120", "10121"}},
    )

    roles = {
        choice["sourceMarketId"]: (choice["mainLine"], choice["historicalReference"])
        for market in adapted["bookmakers"][0]["markets"] for choice in market["choices"]
    }
    assert roles == {"10176": (True, False), "1012": (False, True)}


def test_cache_keeps_both_roles_apart(tmp_path, monkeypatch):
    from infrastructure.persistence import database
    from infrastructure.persistence.database import DatabaseManager
    from infrastructure.persistence.models import OddspapiMainlineOutcomeCache
    from infrastructure.persistence.repositories import oddspapi_mainline_cache_repository as module

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'cache.db'}")
    manager.create_tables()
    monkeypatch.setattr(module, "db_manager", manager)
    monkeypatch.setattr(database, "db_manager", manager)
    repository = module.OddspapiMainlineCacheRepository

    def row(market_id, side):
        return {"bookmaker_slug": "bet365", "source_market_id": market_id, "source_outcome_id": f"{market_id}{side}",
                "canonical_market_key": "over_under_full_time", "is_exchange": False}

    family = [("bet365", "over_under_full_time")]
    repository.save_historical_reference_outcomes(1, "f1", "10", [row("1012", 0), row("1012", 1)], family)
    repository.save_mainline_outcomes(1, "f1", "10", [row("10176", 0), row("10176", 1)])

    assert repository.get_mainline_outcome_ids_by_bookmaker(1) == {"bet365": {"101760", "101761"}}
    assert repository.get_historical_reference_outcome_ids_by_bookmaker(1) == {"bet365": {"10120", "10121"}}

    # Reference rows take the key moment of the bookmaker's /odds rows.
    repository.save_mainline_outcomes(1, "f1", "10", [row("10176", 0), row("10176", 1)], minutes_until_start=30)
    repository.save_historical_reference_outcomes(1, "f1", "10", [row("1012", 0), row("1012", 1)], family)
    with manager.get_session() as session:
        stored = session.query(
            OddspapiMainlineOutcomeCache.historical_reference, OddspapiMainlineOutcomeCache.minutes_until_start,
        ).distinct().all()
    assert {tuple(item) for item in stored} == {(False, 30), (True, 30)}

    repository.save_historical_reference_outcomes(1, "f1", "10", [], family)  # re-evaluated: no reference
    assert repository.get_historical_reference_outcome_ids_by_bookmaker(1) == {}
    assert repository.get_mainline_outcome_ids_by_bookmaker(1) == {"bet365": {"101760", "101761"}}
