import json
from pathlib import Path

import pytest

from infrastructure.persistence.repositories.market_mapping_repository import (
    CanonicalMarketResolution,
    CanonicalOutcomeResolution,
    MarketMappingIndex,
)
from modules.odds_ingestion.canonical_market_resolver import resolve_oddspapi_key
from modules.odds_ingestion.adapters.oddspapi_market_adapter import OddspapiMarketAdapter
from modules.odds_ingestion.adapters.sofascore_market_adapter import SofaScoreMarketAdapter
from modules.oddspapi.catalog_mapping_service import canonical_choice_from_outcome
from modules.oddspapi.format_utils import format_line
from modules.oddspapi.historical_odds_normalizer import (
    OddspapiHistoricalOddsNormalizer,
)


def player(bookmaker_outcome_id, price, active=True, exchange_meta=None):
    result = {
        "active": active,
        "bookmakerOutcomeId": bookmaker_outcome_id,
        "price": price,
        "changedAt": "2026-06-19T00:00:00Z",
        "mainLine": True,
        "limit": 100,
    }
    if exchange_meta is not None:
        result["exchangeMeta"] = exchange_meta
    return result


def market(outcomes):
    return {
        "marketActive": True,
        "outcomes": {
            str(index): {"players": {"0": value}}
            for index, value in enumerate(outcomes, start=1)
        },
    }


def response(markets, slug="pinnacle"):
    return {
        "fixtureId": "fixture-1",
        "sportId": "10",
        "bookmakerOdds": {slug: {"markets": markets}},
    }


def catalog_item(
    *,
    market_type,
    outcomes,
    market_name="Sample market",
    period="fulltime",
    handicap=0,
):
    return {
        "sportId": "10",
        "marketType": market_type,
        "marketName": market_name,
        "period": period,
        "handicap": handicap,
        "outcomes": [
            {"outcomeId": index + 1, "outcomeName": outcome_name}
            for index, outcome_name in enumerate(outcomes)
        ],
    }


def mapped_index(
    *,
    source_market_id="101",
    source_sport_id="10",
    source_handicap=None,
    requires_line_value=False,
    canonical_market_key="1x2_full_time",
    canonical_market_name="1X2 Full Time",
    canonical_market_group="1X2",
    canonical_market_period="Full Time",
    market_family="side",
    outcome_pairs=(("101", "1"), ("102", "x"), ("103", "2")),
):
    mapping_id = 1
    return MarketMappingIndex(
        market_mappings={
            ("oddspapi", source_sport_id, source_market_id): CanonicalMarketResolution(
                resolved=True,
                mapping_id=mapping_id,
                canonical_market_key=canonical_market_key,
                canonical_market_name=canonical_market_name,
                canonical_market_group=canonical_market_group,
                canonical_market_period=canonical_market_period,
                market_family=market_family,
                requires_line_value=requires_line_value,
                source_handicap=source_handicap,
                reason="resolved_from_db_mapping",
            )
        },
        outcome_mappings={
            (mapping_id, source_outcome_id): CanonicalOutcomeResolution(
                resolved=True,
                canonical_choice_name=canonical_choice_name,
                display_order=index,
                reason="resolved_from_db_mapping",
            )
            for index, (source_outcome_id, canonical_choice_name) in enumerate(
                outcome_pairs,
                start=1,
            )
        },
    )


def test_moneyline_home_draw_away_and_bookmaker_catalog():
    payload = response(
        {"100": market([player("home", 1.9), player("draw", 3.4), player("away", 4.2)])}
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        bookmaker_catalog=[{"slug": "pinnacle", "bookmakerName": "Pinnacle Sports"}],
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"), ("2", "x"), ("3", "2")),
        ),
    )
    bookmaker = adapted["bookmakers"][0]
    assert bookmaker["name"] == "Pinnacle Sports"
    assert [choice["name"] for choice in bookmaker["markets"][0]["choices"]] == ["1", "x", "2"]


def test_historical_moneyline_without_flags_uses_cached_mainline_identity():
    payload = response(
        {
            "101": {
                "outcomes": {
                    outcome: {"players": {"0": {"price": price, "active": True}}}
                    for outcome, price in (("101", 2.8), ("102", 3.4), ("103", 2.5))
                }
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(),
        use_mainline_cache=True,
        mainline_outcome_ids_by_bookmaker={"pinnacle": {"101", "102", "103"}},
        persist_main_line_only=True,
    )
    choices = adapted["bookmakers"][0]["markets"][0]["choices"]
    assert [choice["name"] for choice in choices] == ["1", "x", "2"]
    assert all(choice["mainLine"] is True for choice in choices)


def test_moneyline_without_draw_is_kept():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"100": market([player("home", 1.6), player("away", 2.3)])}),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"), ("2", "2")),
        ),
    )
    assert [choice["name"] for choice in adapted["bookmakers"][0]["markets"][0]["choices"]] == [
        "1",
        "2",
    ]


def test_totals_are_grouped_by_line_without_catalog():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"200": market([player("62.5/over", 1.909), player("62.5/under", 1.925)])}),
        market_mapping_index=mapped_index(
            source_market_id="200",
            requires_line_value=True,
            source_handicap="62.5",
            canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time",
            canonical_market_group="Over/Under",
            market_family="total",
            outcome_pairs=(("1", "over"), ("2", "under")),
        ),
    )
    normalized = adapted["bookmakers"][0]["markets"][0]
    assert normalized["marketGroup"] == "Over/Under"
    assert normalized["lineValue"] == "62.5"
    assert [choice["name"] for choice in normalized["choices"]] == ["over", "under"]


def test_spreads_are_normalized_without_catalog():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"300": market([player("-3.5/home", 2.01), player("-3.5/away", 1.833)])}),
        market_mapping_index=mapped_index(
            source_market_id="300",
            requires_line_value=True,
            source_handicap="-3.5",
            canonical_market_key="asian_handicap_full_time",
            canonical_market_name="Asian Handicap Full Time",
            canonical_market_group="Asian Handicap",
            market_family="spread",
            outcome_pairs=(("1", "1"), ("2", "2")),
        ),
    )
    normalized = adapted["bookmakers"][0]["markets"][0]
    assert normalized["marketGroup"] == "Asian Handicap"
    assert normalized["lineValue"] == "-3.5"
    assert [choice["name"] for choice in normalized["choices"]] == ["1", "2"]


def test_mapping_index_resolves_market_and_outcomes():
    payload = response(
        {
            "101": {
                "marketActive": True,
                "outcomes": {
                    "101": {"players": {"0": player("opaque-home", 1.91)}},
                    "102": {"players": {"0": player("opaque-draw", 3.2)}},
                    "103": {"players": {"0": player("opaque-away", 4.4)}},
                },
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(),
    )

    normalized = adapted["bookmakers"][0]["markets"][0]
    assert normalized["canonicalMarketKey"] == "1x2_full_time"
    assert normalized["marketName"] == "1X2 Full Time"
    assert normalized["marketGroup"] == "1X2"
    assert normalized["marketPeriod"] == "Full Time"
    assert [choice["name"] for choice in normalized["choices"]] == ["1", "x", "2"]


def test_catalog_moneyline_resolves_to_home_away_full_time():
    canonical_key, reason = resolve_oddspapi_key(
        catalog_item(
            market_type="moneyline",
            market_name="Moneyline",
            outcomes=["1", "2"],
        )
    )

    assert canonical_key == "home_away_full_time"
    assert reason == "matched_home_away_full_time"
    assert canonical_choice_from_outcome(canonical_key, "1") == "1"
    assert canonical_choice_from_outcome(canonical_key, "2") == "2"
    assert canonical_choice_from_outcome(canonical_key, "X") is None


def test_catalog_1x2_resolves_to_1x2_full_time():
    canonical_key, reason = resolve_oddspapi_key(
        catalog_item(
            market_type="1x2",
            market_name="Full Time Result",
            outcomes=["1", "X", "2"],
        )
    )

    assert canonical_key == "1x2_full_time"
    assert reason == "matched_1x2_full_time"
    assert canonical_choice_from_outcome(canonical_key, "1") == "1"
    assert canonical_choice_from_outcome(canonical_key, "X") == "x"
    assert canonical_choice_from_outcome(canonical_key, "2") == "2"


def test_catalog_draw_no_bet_resolves_to_draw_no_bet_full_time():
    canonical_key, reason = resolve_oddspapi_key(
        catalog_item(
            market_type="drawnobet",
            market_name="Draw No Bet",
            outcomes=["1", "2"],
        )
    )

    assert canonical_key == "draw_no_bet_full_time"
    assert reason == "matched_draw_no_bet_full_time"
    assert canonical_choice_from_outcome(canonical_key, "1") == "1"
    assert canonical_choice_from_outcome(canonical_key, "2") == "2"


def test_catalog_double_chance_resolves_to_double_chance_full_time():
    canonical_key, reason = resolve_oddspapi_key(
        catalog_item(
            market_type="doublechance",
            market_name="Double Chance",
            outcomes=["1X", "X2", "12"],
        )
    )

    assert canonical_key == "double_chance_full_time"
    assert reason == "matched_double_chance_full_time"
    assert canonical_choice_from_outcome(canonical_key, "1X") == "1x"
    assert canonical_choice_from_outcome(canonical_key, "X2") == "x2"
    assert canonical_choice_from_outcome(canonical_key, "12") == "12"


def test_catalog_first_half_total_resolves_to_over_under_1st_half():
    canonical_key, reason = resolve_oddspapi_key(
        catalog_item(
            market_type="totals",
            market_name="1st Half Over Under",
            period="1st half",
            handicap=0.5,
            outcomes=["Over", "Under"],
        )
    )

    assert canonical_key == "over_under_1st_half"
    assert reason == "matched_over_under_1st_half"
    assert canonical_choice_from_outcome(canonical_key, "Over") == "over"
    assert canonical_choice_from_outcome(canonical_key, "Under") == "under"
    assert format_line(0.5) == "0.5"


def test_catalog_total_and_asian_handicap_regressions_still_resolve():
    total_key, _ = resolve_oddspapi_key(
        catalog_item(
            market_type="totals",
            market_name="Over Under Full Time",
            handicap=2.5,
            outcomes=["Over", "Under"],
        )
    )
    handicap_key, _ = resolve_oddspapi_key(
        catalog_item(
            market_type="spreads",
            market_name="Asian Handicap",
            handicap=-1.5,
            outcomes=["1", "2"],
        )
    )

    assert total_key == "over_under_full_time"
    assert handicap_key == "asian_handicap_full_time"


def test_mapping_line_value_comes_only_from_mapping_handicap():
    payload = response(
        {
            "1010": {
                "marketActive": True,
                "outcomes": {
                    "1010": {"players": {"0": player("62.5/over", 1.91)}},
                    "1011": {"players": {"0": player("62.5/under", 1.93)}},
                },
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(
            source_market_id="1010",
            requires_line_value=True,
            source_handicap="0.5",
            canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time",
            canonical_market_group="Over/Under",
            market_family="total",
            outcome_pairs=(("1010", "over"), ("1011", "under")),
        ),
    )

    normalized = adapted["bookmakers"][0]["markets"][0]
    assert normalized["lineValue"] == "0.5"
    assert [choice["name"] for choice in normalized["choices"]] == ["over", "under"]


def test_mapping_mode_does_not_use_bookmaker_outcome_id_to_override_line():
    payload = response(
        {
            "1010": {
                "marketActive": True,
                "outcomes": {
                    "1010": {"players": {"0": player("62.5/over", 1.91)}},
                    "1011": {"players": {"0": player("62.5/under", 1.93)}},
                },
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(
            source_market_id="1010",
            requires_line_value=True,
            source_handicap="0",
            canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time",
            canonical_market_group="Over/Under",
            market_family="total",
            outcome_pairs=(("1010", "over"), ("1011", "under")),
        ),
    )

    normalized = adapted["bookmakers"][0]["markets"][0]
    assert normalized["lineValue"] == "0"


def test_mapping_mode_skips_unmapped_market():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"999": market([player("home", 1.9)])}),
        market_mapping_index=mapped_index(),
    )

    assert adapted["bookmakers"] == []
    assert adapted["diagnostics"]["unmapped_markets"][0]["sourceMarketId"] == "999"


def test_mapping_mode_skips_unmapped_outcome():
    payload = response(
        {
            "101": {
                "marketActive": True,
                "outcomes": {
                    "101": {"players": {"0": player("opaque-home", 1.91)}},
                    "999": {"players": {"0": player("opaque-unknown", 9.99)}},
                },
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(
            outcome_pairs=(("101", "1"),),
        ),
    )

    normalized = adapted["bookmakers"][0]["markets"][0]
    assert [choice["name"] for choice in normalized["choices"]] == ["1"]
    assert adapted["diagnostics"]["unmapped_outcomes"][0]["sourceOutcomeId"] == "999"


def test_mapping_mode_requires_handicap_when_mapping_demands_line():
    payload = response(
        {
            "1010": {
                "marketActive": True,
                "outcomes": {
                    "1010": {"players": {"0": player("opaque-over", 1.91)}},
                    "1011": {"players": {"0": player("opaque-under", 1.93)}},
                },
            }
        }
    )
    adapted = OddspapiMarketAdapter.from_odds_response(
        payload,
        market_mapping_index=mapped_index(
            source_market_id="1010",
            requires_line_value=True,
            source_handicap=None,
            canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time",
            canonical_market_group="Over/Under",
            market_family="total",
            outcome_pairs=(("1010", "over"), ("1011", "under")),
        ),
    )

    assert adapted["bookmakers"] == []
    assert adapted["diagnostics"]["skipped_missing_handicap"][0]["sourceMarketId"] == "1010"


def test_market_mapping_index_is_required():
    try:
        OddspapiMarketAdapter.from_odds_response(
            response({"100": market([player("home", 1.8)])}),
        )
    except ValueError as exc:
        assert "market_mapping_index" in str(exc)
    else:
        raise AssertionError("Expected market mapping index to be required")


def test_incomplete_market_is_skipped_after_inactive_and_invalid_choices_are_removed():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response(
            {
                "100": market(
                    [
                        player("home", 1.8),
                        player("home", 1.9),
                        player("draw", 3.0, active=False),
                        player("away", None),
                    ]
                )
            }
        ),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"), ("2", "x"), ("3", "2")),
        ),
    )
    assert adapted["bookmakers"] == []
    incomplete = adapted["diagnostics"]["skipped_incomplete_markets"][0]
    assert incomplete["expectedChoices"] == ["1", "2", "x"]
    assert incomplete["detectedChoices"] == ["1", "x"]
    assert incomplete["missingChoices"] == ["2"]


def test_complete_active_line_is_promoted_when_no_provider_mainline_exists():
    over = player("2.5/over", 1.91)
    under = player("2.5/under", 1.93)
    over["mainLine"] = False
    under["mainLine"] = False

    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"200": market([over, under])}),
        market_mapping_index=mapped_index(
            source_market_id="200",
            requires_line_value=True,
            source_handicap="2.5",
            canonical_market_key="over_under_full_time",
            canonical_market_name="Over/Under Full Time",
            canonical_market_group="Over/Under",
            market_family="total",
            outcome_pairs=(("1", "over"), ("2", "under")),
        ),
    )

    choices = adapted["bookmakers"][0]["markets"][0]["choices"]
    assert [choice["name"] for choice in choices] == ["over", "under"]
    assert [choice["mainLine"] for choice in choices] == [True, True]


def test_historical_initial_price_is_forwarded_to_repository_contract():
    historical_player = player("home", 1.9)
    historical_player["initialPrice"] = 1.7
    historical_player["initialChangedAt"] = "2026-06-18T20:00:00Z"
    historical_player["initialLimit"] = 25
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"100": market([historical_player])}),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"),),
        ),
    )

    choice = adapted["bookmakers"][0]["markets"][0]["choices"][0]
    assert choice["initialDecimalValue"] == 1.7
    assert choice["initialChangedAt"] == "2026-06-18T20:00:00Z"
    assert choice["initialLimit"] == 25
    assert choice["decimalValue"] == 1.9


def test_historical_normalizer_uses_latest_active_quote_before_inactive_records():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "pinnacle": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-08-06T01:13:51.709Z",
                                            "price": 1.67,
                                            "active": False,
                                        },
                                        {
                                            "createdAt": "2026-08-06T00:29:34.413Z",
                                            "price": 1.67,
                                            "active": False,
                                        },
                                        {
                                            "createdAt": "2026-08-05T23:04:21.640Z",
                                            "price": 1.67,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-08-05T04:29:31.339Z",
                                            "price": 1.62,
                                            "active": True,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
    )
    normalized_player = (
        normalized["bookmakerOdds"]["pinnacle"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert normalized["sportId"] == "10"
    assert normalized_player["initialPrice"] == 1.62
    assert normalized_player["price"] == 1.67
    assert normalized_player["changedAt"] == "2026-08-05T23:04:21.640Z"


def test_historical_normalizer_selects_opening_and_latest_current_quote():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "pinnacle": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:03:00Z",
                                            "price": 2.0,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T00:02:00Z",
                                            "price": 1.9,
                                            "active": False,
                                        },
                                        {
                                            "createdAt": "2026-06-19T00:01:00Z",
                                            "price": 1.7,
                                            "active": True,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
    )
    normalized_player = (
        normalized["bookmakerOdds"]["pinnacle"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert normalized_player["initialPrice"] == 1.7
    assert normalized_player["price"] == 2.0
    assert normalized_player["changedAt"] == "2026-06-19T00:03:00Z"


def test_historical_normalizer_opening_allows_inactive_earliest_with_span():
    """With require_active_quotes=False, opening/current ignore active."""
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "1xbet": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:00:00Z",
                                            "price": 1.55,
                                            "limit": 100,
                                            "active": False,
                                        },
                                        {
                                            "createdAt": "2026-06-19T00:10:00Z",
                                            "price": 1.6,
                                            "active": False,
                                        },
                                        {
                                            "createdAt": "2026-06-19T01:30:00Z",
                                            "price": 1.72,
                                            "limit": 50,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T01:45:00Z",
                                            "price": 1.8,
                                            "limit": 40,
                                            "active": False,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        minimum_initial_span_minutes=60,
        require_active_quotes=False,
    )
    player = (
        normalized["bookmakerOdds"]["1xbet"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )
    assert player["price"] == 1.8
    assert player["active"] is False
    assert player["initialPrice"] == 1.55
    assert player["initialChangedAt"] == "2026-06-19T00:00:00Z"
    assert player["initialLimit"] == 100

    # Default require_active_quotes=True keeps current on last active only.
    active_only = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        minimum_initial_span_minutes=60,
        require_active_quotes=True,
    )
    active_player = (
        active_only["bookmakerOdds"]["1xbet"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )
    assert active_player["price"] == 1.72
    assert active_player["active"] is True
    assert "initialPrice" not in active_player


def test_historical_normalizer_uses_latest_bet365_observation():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "bet365": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:00:00Z",
                                            "price": 1.7,
                                            "limit": 30,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T00:30:00Z",
                                            "price": 1.9,
                                            "limit": 20,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T01:30:00Z",
                                            "price": 1.9,
                                            "limit": 10,
                                            "active": True,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        minimum_initial_span_minutes=60,
    )
    normalized_player = (
        normalized["bookmakerOdds"]["bet365"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert normalized_player["price"] == 1.9
    assert normalized_player["limit"] == 10
    assert normalized_player["changedAt"] == "2026-06-19T01:30:00Z"
    assert normalized_player["initialPrice"] == 1.7


def test_historical_normalizer_uses_latest_pinnacle_observation():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "pinnacle": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:30:00Z",
                                            "price": 1.9,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T01:30:00Z",
                                            "price": 1.9,
                                            "active": True,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
    )
    normalized_player = (
        normalized["bookmakerOdds"]["pinnacle"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert normalized_player["changedAt"] == "2026-06-19T01:30:00Z"


def test_historical_normalizer_does_not_emit_never_active_players():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "pinnacle": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:01:00Z",
                                            "price": 1.7,
                                            "active": False,
                                        }
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
    )

    assert normalized["bookmakerOdds"] == {}

    allowed = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        require_active_quotes=False,
    )
    player = (
        allowed["bookmakerOdds"]["pinnacle"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )
    assert player["price"] == 1.7
    assert player["active"] is False


def test_historical_normalizer_requires_configured_span_for_initial_price():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "pinnacle": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:00:00Z",
                                            "price": 1.7,
                                            "limit": 20,
                                            "active": True,
                                        },
                                        {
                                            "createdAt": "2026-06-19T00:30:00Z",
                                            "price": 1.9,
                                            "limit": 10,
                                            "active": True,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        minimum_initial_span_minutes=60,
    )
    normalized_player = (
        normalized["bookmakerOdds"]["pinnacle"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert normalized_player["price"] == 1.9
    assert "initialPrice" not in normalized_player


def test_historical_normalizer_preserves_opening_timestamp_and_limit():
    historical = {
        "fixtureId": "fixture-1",
        "bookmakers": {
            "betfair-ex": {
                "markets": {
                    "100": {
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": [
                                        {
                                            "createdAt": "2026-06-19T00:00:00Z",
                                            "price": 1.7,
                                            "limit": 25,
                                            "active": True,
                                            "exchangeMeta": None,
                                        },
                                        {
                                            "createdAt": "2026-06-19T02:00:00Z",
                                            "price": 1.9,
                                            "limit": 10,
                                            "active": True,
                                            "exchangeMeta": None,
                                        },
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        },
    }

    normalized = OddspapiHistoricalOddsNormalizer.normalize(
        historical,
        source_sport_id="10",
        minimum_initial_span_minutes=60,
    )
    player_data = (
        normalized["bookmakerOdds"]["betfair-ex"]["markets"]["100"]
        ["outcomes"]["1"]["players"]["0"]
    )

    assert player_data["initialPrice"] == 1.7
    assert player_data["initialChangedAt"] == "2026-06-19T00:00:00Z"
    assert player_data["initialLimit"] == 25
    assert player_data["exchangeMeta"] is None


def test_groups_markets_under_each_bookmaker():
    payload = {
        "fixtureId": "fixture-1",
        "sportId": "10",
        "bookmakerOdds": {
            "pinnacle": {"markets": {"1": market([player("home", 1.8)])}},
            "bet365": {"markets": {"2": market([player("away", 2.1)])}},
            "empty": {"markets": {}},
        },
    }
    index = MarketMappingIndex(
        market_mappings={
            ("oddspapi", "10", "1"): CanonicalMarketResolution(
                resolved=True,
                mapping_id=1,
                canonical_market_key="1x2_full_time",
                canonical_market_name="1X2 Full Time",
                canonical_market_group="1X2",
                canonical_market_period="Full Time",
                market_family="side",
                requires_line_value=False,
                source_handicap=None,
                reason="resolved_from_db_mapping",
            ),
            ("oddspapi", "10", "2"): CanonicalMarketResolution(
                resolved=True,
                mapping_id=2,
                canonical_market_key="1x2_full_time",
                canonical_market_name="1X2 Full Time",
                canonical_market_group="1X2",
                canonical_market_period="Full Time",
                market_family="side",
                requires_line_value=False,
                source_handicap=None,
                reason="resolved_from_db_mapping",
            ),
        },
        outcome_mappings={
            (1, "1"): CanonicalOutcomeResolution(resolved=True, canonical_choice_name="1", display_order=1),
            (2, "1"): CanonicalOutcomeResolution(resolved=True, canonical_choice_name="2", display_order=1),
        },
    )
    adapted = OddspapiMarketAdapter.from_odds_response(payload, market_mapping_index=index)
    assert [bookmaker["slug"] for bookmaker in adapted["bookmakers"]] == ["pinnacle", "bet365"]


def test_exchange_without_meta_is_back_only():
    adapted = OddspapiMarketAdapter.from_odds_response(
        response({"100": market([player("home", 1.8)])}),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"),),
        ),
    )

    choice = adapted["bookmakers"][0]["markets"][0]["choices"][0]
    assert "exchangeQuotes" not in choice

    exchange_without_meta = OddspapiMarketAdapter.from_odds_response(
        response({"100": market([player("home", 1.8)])}, slug="betfair-ex"),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"),),
        ),
    )
    exchange_choice = exchange_without_meta["bookmakers"][0]["markets"][0]["choices"][0]
    assert exchange_choice["exchangeQuotes"] == [
        {"side": "back", "level": 0, "price": 1.8, "size": 100.0}
    ]


def test_historical_exchange_initial_is_attached_to_back_without_lay():
    historical = {
        "fixtureId": "fixture-1",
        "sportId": "10",
        "bookmakerOdds": {
            "betfair-ex": {
                "markets": {
                    "100": {
                        "marketActive": True,
                        "outcomes": {
                            "1": {
                                "players": {
                                    "0": {
                                        "price": 1.9,
                                        "initialPrice": 1.7,
                                        "initialChangedAt": "2026-06-19T10:00:00Z",
                                        "initialLimit": 25,
                                        "changedAt": "2026-06-19T12:34:56Z",
                                        "limit": 10,
                                        "active": True,
                                        "exchangeMeta": None,
                                    }
                                }
                            }
                        },
                    }
                }
            }
        },
    }

    adapted = OddspapiMarketAdapter.from_odds_response(
        historical,
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"),),
        ),
    )

    choice = adapted["bookmakers"][0]["markets"][0]["choices"][0]
    assert choice["initialDecimalValue"] == 1.7
    assert choice["exchangeQuotes"] == [
        {"side": "back", "level": 0, "price": 1.9, "size": 10}
    ]


def test_exchange_choice_keeps_only_top_back_and_lay_quotes():
    exchange_meta = {
        "availableToBack": [
            {"price": 4.8, "size": 64.9},
            {"price": 4.7, "size": 2091.25},
        ],
        "availableToLay": [
            {"price": 5.0, "size": 100.92},
            {"price": 5.1, "size": 103.6},
        ],
        "tradedVolume": 10618.74,
    }
    adapted = OddspapiMarketAdapter.from_odds_response(
        response(
            {"100": market([player("away", 4.8, exchange_meta=exchange_meta)])},
            slug="betfair-ex",
        ),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "2"),),
        ),
    )

    choice = adapted["bookmakers"][0]["markets"][0]["choices"][0]
    assert choice["name"] == "2"
    assert choice["decimalValue"] == 4.8
    assert choice["exchangeQuotes"] == [
        {"side": "back", "level": 0, "price": 4.8, "size": 100.0},
        {"side": "lay", "level": 0, "price": 5.0, "size": 100.92},
    ]


def test_exchange_quotes_use_player_back_and_optional_valid_top_lay():
    back_only = OddspapiMarketAdapter.from_odds_response(
        response(
            {
                "100": market(
                    [
                        player(
                            "home",
                            1.8,
                            exchange_meta={
                                "availableToBack": [
                                    {"price": "invalid", "size": 10},
                                    {"price": 1.8, "size": "invalid"},
                                ]
                            },
                        )
                    ]
                )
            },
            slug="betfair-ex",
        ),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "1"),),
        ),
    )
    lay_only = OddspapiMarketAdapter.from_odds_response(
        response(
            {
                "100": market(
                    [
                        player(
                            "away",
                            2.2,
                            exchange_meta={"availableToLay": [{"price": 2.24, "size": 50}]},
                        )
                    ]
                )
            },
            slug="betfair-ex",
        ),
        market_mapping_index=mapped_index(
            source_market_id="100",
            outcome_pairs=(("1", "2"),),
        ),
    )

    back_quotes = back_only["bookmakers"][0]["markets"][0]["choices"][0][
        "exchangeQuotes"
    ]
    lay_quotes = lay_only["bookmakers"][0]["markets"][0]["choices"][0][
        "exchangeQuotes"
    ]
    assert back_quotes == [{"side": "back", "level": 0, "price": 1.8, "size": 100.0}]
    assert lay_quotes == [
        {"side": "back", "level": 0, "price": 2.2, "size": 100.0},
        {"side": "lay", "level": 0, "price": 2.24, "size": 50.0},
    ]


def _load_sofascore_fixture(name: str) -> dict:
    fixture_path = Path(__file__).resolve().parents[2] / name
    return json.loads(fixture_path.read_text(encoding="utf-8"))


def test_sofascore_adapter_preserves_provider_shapes_from_real_fixture():
    adapted = SofaScoreMarketAdapter.from_event_odds_response(
        _load_sofascore_fixture("61507_odds_response.json"),
        home_team="IFK Mariehamn",
        away_team="HJK",
    )

    markets = adapted["markets"]
    assert len(markets) == 17

    market_names = [market["marketName"] for market in markets]
    assert market_names.count("Full time") == 1
    assert market_names.count("Double chance") == 1
    assert market_names.count("1st half") == 1
    assert market_names.count("Draw no bet") == 1
    assert market_names.count("Both teams to score") == 1
    assert market_names.count("Asian handicap") == 1
    assert market_names.count("Corners 2-Way") == 1
    assert market_names.count("First team to score") == 1
    assert market_names.count("Match goals") == 9

    asian_handicap = next(market for market in markets if market["marketName"] == "Asian handicap")
    assert asian_handicap["lineValue"] is None
    assert [choice["name"] for choice in asian_handicap["choices"]] == [
        "(1.5) IFK Mariehamn",
        "(-1.5) HJK",
    ]
    assert asian_handicap["choices"][0]["sourceOutcomeId"] == "1468771326"
    assert asian_handicap["choices"][0]["sourceMarketId"] == "17"

    first_team_to_score = next(
        market for market in markets if market["marketName"] == "First team to score"
    )
    assert [choice["name"] for choice in first_team_to_score["choices"]] == [
        "IFK Mariehamn",
        "No goal",
        "HJK",
    ]


def test_sofascore_adapter_accepts_market_dict_containers():
    payload = {
        "markets": {
            "market-a": {
                "marketName": "Special market",
                "marketGroup": "Special market",
                "marketPeriod": "Full Time",
                "choices": [
                    {
                        "name": "(2.5) Team A",
                        "fractionalValue": "2/1",
                        "sourceId": 11,
                    },
                    {
                        "name": "(-2.5) Team B",
                        "fractionalValue": "3/1",
                        "sourceId": 12,
                    },
                ],
            }
        }
    }

    adapted = SofaScoreMarketAdapter.from_event_odds_response(payload)

    assert len(adapted["markets"]) == 1
    market = adapted["markets"][0]
    assert market["marketName"] == "Special market"
    assert market["lineValue"] is None
    assert [choice["name"] for choice in market["choices"]] == ["(2.5) Team A", "(-2.5) Team B"]
    assert market["choices"][0]["sourceOutcomeId"] == "11"


def test_sofascore_adapter_leaves_team_semantics_for_canonical_normalizer():
    payload = {
        "markets": {
            "market-a": {
                "marketName": "Asian handicap",
                "marketGroup": "Asian Handicap",
                "marketPeriod": "Full Time",
                "choices": [
                    {
                        "name": "(1.5) IFK Mariehamn",
                        "fractionalValue": "9/10",
                        "sourceId": 11,
                    },
                    {
                        "name": "(-1.5) HJK",
                        "fractionalValue": "9/10",
                        "sourceId": 12,
                    },
                ],
            }
        }
    }

    adapted = SofaScoreMarketAdapter.from_event_odds_response(
        payload,
        home_team="IFK Mariehamn",
        away_team="HJK",
    )

    market = adapted["markets"][0]
    assert market["lineValue"] is None
    assert [choice["name"] for choice in market["choices"]] == [
        "(1.5) IFK Mariehamn",
        "(-1.5) HJK",
    ]
    assert market["choices"][0]["sourceOutcomeId"] == "11"


@pytest.mark.parametrize(
    ("sport_id", "market_name", "market_type", "period", "outcomes", "expected"),
    [
        (15, "Total", "totals", "fulltime", ("Over", "Under"), "over_under_full_time"),
        (15, "Total (incl. overtime and penalties)", "totals", "result", ("Over", "Under"),
         "over_under_full_time_including_overtime"),
        (15, "Handicap", "spreads", "fulltime", ("1", "2"), "handicap_full_time"),
        (15, "Handicap (incl. overtime and penalties)", "spreads", "result", ("1", "2"),
         "handicap_full_time_including_overtime"),
        (22, "Handicap", "spreads", "fulltime", ("1", "2"), "handicap_full_time"),
        (14, "Handicap", "spreads", "overtime", ("1", "2"), None),
        (14, "Result (incl. overtime)", "1x2", "result", ("1", "X", "2"), None),
        (10, "Over Under (incl. overtime and penalties)", "totals", "result", ("Over", "Under"), None),
        (12, "Total Points", "totals-points", "result", ("Over", "Under"), None),
        (12, "Point Handicap", "spreads-points", "result", ("1", "2"), None),
        *(
            (sport_id, "Winner", "moneyline", "result", ("1", "2"), "home_away_full_time_including_overtime")
            for sport_id in (12, 22, 23, 26)
        ),
        (22, "1X2", "1x2", "fulltime", ("1", "X", "2"), "1x2_full_time"),
        (10, "To Qualify", "toqualify", "result", ("1", "2"), "to_qualify_full_time_including_overtime"),
        (10, "To Qualify Full Time", "toqualify", "fulltime", ("1", "2"), "to_qualify_full_time"),
    ],
)
def test_resolve_oddspapi_key_separates_regulation_from_overtime(
    sport_id, market_name, market_type, period, outcomes, expected
) -> None:
    item = catalog_item(market_type=market_type, market_name=market_name, period=period, outcomes=outcomes)
    assert resolve_oddspapi_key({**item, "sportId": sport_id})[0] == expected


def test_resolve_oddspapi_key_handicap_asian_european_distinction() -> None:
    # 1. MLB Winner (incl. extra innings)
    res_winner, _ = resolve_oddspapi_key({
        "sportId": "13",
        "marketType": "moneyline",
        "period": "result",
        "marketName": "Winner (incl. extra innings)",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert res_winner == "home_away_full_time_including_overtime"

    # 2. MLB Handicap (incl. extra innings)
    res_hc_ot, _ = resolve_oddspapi_key({
        "sportId": "13",
        "marketType": "spreads",
        "period": "result",
        "marketName": "Handicap (incl. extra innings)",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert res_hc_ot == "handicap_full_time_including_overtime"

    # 3. MLB Handicap First To Fifth Inning with period p1+p2+p3+p4+p5
    res_hc_f5, _ = resolve_oddspapi_key({
        "sportId": "13",
        "marketType": "spreads",
        "period": "p1+p2+p3+p4+p5",
        "marketName": "Handicap First To Fifth Inning",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert res_hc_f5 == "handicap_first_to_fifth_inning"

    # 4. Asian Handicap Full Time
    res_ah, _ = resolve_oddspapi_key({
        "sportId": "10",
        "marketType": "spreads",
        "period": "result",
        "marketName": "Asian Handicap",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert res_ah == "asian_handicap_full_time"

    # 5. European Handicap Full Time (3-way, spreads-european) -> rejected (not seeded)
    res_eh, reason = resolve_oddspapi_key({
        "sportId": "10",
        "marketType": "spreads-european",
        "period": "result",
        "marketName": "Handicap",
        "outcomes": [{"name": "1"}, {"name": "x"}, {"name": "2"}],
    })
    assert res_eh is None
    assert reason == "unsupported_market_type"


def test_p1_to_p5_period_is_baseball_only() -> None:
    key, reason = resolve_oddspapi_key({
        "sportId": "10",
        "marketType": "spreads",
        "period": "p1+p2+p3+p4+p5",
        "marketName": "Handicap First To Fifth Inning",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert key is None
    assert reason == "unsupported_period_context"


def test_resolve_oddspapi_key_first_to_fifth_inning_winner_and_result():
    """Verify distinct resolution for 2-way Winner vs 3-way Result for 1st to 5th Inning."""
    # 1. 2-way Moneyline / Winner First To Fifth Inning (e.g. marketId 131256)
    res_winner, _ = resolve_oddspapi_key({
        "sportId": "13",
        "marketType": "moneyline",
        "period": "p1+p2+p3+p4+p5",
        "marketName": "Winner First To Fifth Inning",
        "outcomes": [{"name": "1"}, {"name": "2"}],
    })
    assert res_winner == "home_away_first_to_fifth_inning"

    # 2. 3-way 1X2 First To Fifth Inning Result (e.g. marketId 131258)
    res_result, _ = resolve_oddspapi_key({
        "sportId": "13",
        "marketType": "1x2",
        "period": "p1+p2+p3+p4+p5",
        "marketName": "First To Fifth Inning Result",
        "outcomes": [{"name": "1"}, {"name": "X"}, {"name": "2"}],
    })
    assert res_result == "1x2_first_to_fifth_inning"

