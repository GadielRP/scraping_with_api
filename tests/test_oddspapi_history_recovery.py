"""The OddsPapi history recovery replaces returned quotes up to kickoff and keeps the rest."""

from datetime import datetime, timezone

import pytest

from infrastructure.persistence import database
from infrastructure.persistence.catalogs.canonical_market_types import CANONICAL_MARKET_TYPE_IDS
from infrastructure.persistence.database import DatabaseManager
from infrastructure.persistence.models import (
    Bookie, Event, Market, MarketChoice, MarketChoiceQuote, MarketChoiceSnapshot,
)
from infrastructure.persistence.repositories import market_repository
from infrastructure.persistence.repositories.market_repository import MarketRepository

KICKOFF = datetime(2026, 6, 20, 12, 0, tzinfo=timezone.utc)


def at(hour, minute):
    return datetime(2026, 6, 20, hour, minute, tzinfo=timezone.utc)


@pytest.mark.parametrize("opening_is_fixed", [False, True])
def test_recovery_replaces_returned_quotes_and_keeps_the_rest(tmp_path, monkeypatch, opening_is_fixed):
    manager = DatabaseManager(f"sqlite:///{tmp_path / 'recovery.db'}")
    manager.create_tables()
    monkeypatch.setattr(market_repository, "db_manager", manager)
    monkeypatch.setattr(database, "db_manager", manager)

    with manager.get_session() as session:
        event = Event(slug="recovery", starts_at=KICKOFF, sport="Football", competition="League",
                      home_team="Home", away_team="Away")
        bookie = Bookie(name="Pinnacle", slug="pinnacle")
        session.add_all([event, bookie])
        session.flush()
        market = Market(event_id=event.id, bookie_id=bookie.bookie_id, is_live=False,
                        market_type_id=CANONICAL_MARKET_TYPE_IDS["1x2_full_time"])
        session.add(market)
        session.flush()
        returned, kept = MarketChoice(market_id=market.market_id, choice_name="1"), \
            MarketChoice(market_id=market.market_id, choice_name="X")
        session.add_all([returned, kept])
        session.flush()
        quotes = [MarketChoiceQuote(choice_id=choice.choice_id, source="oddspapi", exchange_level=0,
                                    source_market_id="101", source_outcome_id=outcome, initial_odds=9.0)
                  for choice, outcome in ((returned, "1"), (kept, "2"))]
        session.add_all(quotes)
        session.flush()
        session.add_all([MarketChoiceSnapshot(quote_id=quote.quote_id, odds_value=9.0,
                                              collected_at=at(11, 59), source_collected_at=at(11, 59))
                         for quote in quotes])
        event_id, bookie_id = event.id, bookie.bookie_id
        returned_id, kept_id = (quote.quote_id for quote in quotes)

    opening_at = datetime(2026, 6, 19, 9, tzinfo=timezone.utc)
    moments = [
        {"price": 2.10, "createdAt": "2026-06-20T11:50:00Z"},
        {"price": 2.00, "createdAt": "2026-06-20T11:59:30Z"},
        {"price": 1.90, "createdAt": "2026-06-20T12:03:00Z"},
    ]
    if opening_is_fixed:
        moments.insert(0, {"price": 2.40, "createdAt": opening_at.isoformat(), "limit": 125})
    batches = [{"bookie_id": bookie_id, "markets": [{"choices": [{
        "sourceMarketId": "101", "sourceOutcomeId": "1",
        "decimalValue": 2.00, "changedAt": "2026-06-20T11:59:30Z",
        "initialDecimalValue": 2.40, "initialChangedAt": opening_at.isoformat(),
        "initialLimit": 125,
        "momentQuotes": moments,
    }]}]}]

    MarketRepository._recover_oddspapi_quotes(event_id, batches, KICKOFF)

    with manager.get_session() as session:
        quote = session.get(MarketChoiceQuote, returned_id)
        assert float(quote.initial_odds) == 2.40
        assert quote.initial_captured_at == opening_at
        assert float(quote.current_odds) == 2.00
        snapshots = session.query(MarketChoiceSnapshot).order_by(MarketChoiceSnapshot.source_collected_at).all()
        assert [(row.quote_id, float(row.odds_value)) for row in snapshots] == [
            (returned_id, 2.40),
            (returned_id, 2.10), (kept_id, 9.0), (returned_id, 2.00),
        ]
        assert snapshots[0].source_collected_at == opening_at
        assert snapshots[0].source_limit == 125


def _handicap_market(line, market_id, prices, *, history=False):
    choices = []
    for index, (name, price) in enumerate(zip(("1", "2"), prices)):
        choice = {"name": name, "decimalValue": price, "currentOdds": price, "mainLine": True,
                  "sourceMarketId": market_id, "sourceOutcomeId": f"{market_id}{index}"}
        if history:
            choice.update(changedAt="2026-06-20T11:58:00Z", momentQuotes=[
                {"price": price + 0.1, "createdAt": "2026-06-20T10:00:00Z"},
                {"price": price, "createdAt": "2026-06-20T11:58:00Z"},
                {"price": 1.01, "createdAt": "2026-06-20T12:05:00Z"},
            ])
        choices.append(choice)
    return {"marketName": "Asian Handicap Full Time", "marketGroup": "Asian Handicap",
            "marketPeriod": "Full Time", "canonicalMarketKey": "asian_handicap_full_time",
            "lineValue": line, "isLive": False, "choices": choices}


def test_recovery_creates_missing_cached_line_and_demotes_the_old_one(tmp_path, monkeypatch):
    from unittest.mock import patch

    from infrastructure.persistence.repositories.bookie_repository import BookieResolution
    from modules.odds_ingestion.market_odds_ingestion_service import MarketOddsIngestionService
    from modules.oddspapi import OddspapiEventResolution

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'recovery-create.db'}")
    manager.create_tables()
    monkeypatch.setattr(market_repository, "db_manager", manager)
    monkeypatch.setattr(database, "db_manager", manager)
    with manager.get_session() as session:
        event = Event(slug="recovery-create", starts_at=KICKOFF, sport="Football", competition="League",
                      home_team="Home", away_team="Away")
        bookie = Bookie(name="Bet365", slug="bet365")
        session.add_all([event, bookie])
        session.flush()
        event_id, bookie_id = event.id, bookie.bookie_id
    # Stored before option C: the suspended 1.01/1.01 line 0 was the main line.
    MarketRepository.save_canonical_bookmaker_batches(
        event_id, [{"bookie_id": bookie_id, "markets": [_handicap_market("0", "1072", (1.01, 1.01))]}],
        source="oddspapi",
    )

    service = "modules.odds_ingestion.market_odds_ingestion_service"
    adapted = {"fixtureId": "fixture-1", "bookmakers": [{"slug": "bet365", "name": "Bet365", "markets": [
        _handicap_market("0.25", "1074", (2.05, 1.8), history=True)]}]}
    with patch(f"{service}.OddspapiEventResolver.resolve_from_odds_response",
               return_value=OddspapiEventResolution(oddspapi_fixture_id="fixture-1", canonical_event_id=event_id,
                                                    resolved=True, created_mappings=[])), \
            patch(f"{service}.MarketMappingRepository.build_index",
                  return_value=type("Index", (), {"market_mappings": {("oddspapi", "10", "1074"): object()}})()), \
            patch(f"{service}.OddspapiMarketAdapter.from_odds_response", return_value=adapted), \
            patch(f"{service}.BookieRepository.resolve_bookie_from_source",
                  return_value=BookieResolution(bookie=type("B", (), {"bookie_id": bookie_id})(),
                                                resolved=True, reused=True)), \
            patch(f"{service}.DualProcessOddsRepository.event_has_dual_process_odds", return_value=False):
        result = MarketOddsIngestionService.save_from_oddspapi_response({}, recovery_cutoff=KICKOFF)

    assert not result.skipped
    with manager.get_session() as session:
        quotes = {q.source_market_id: q for q in session.query(MarketChoiceQuote)}
        assert {q.main_line for mid, q in quotes.items() if mid == "1072"} == {False}
        created = [q for q in session.query(MarketChoiceQuote) if q.source_market_id == "1074"]
        assert len(created) == 2 and all(q.main_line for q in created)
        prices = sorted(float(s.odds_value) for s in session.query(MarketChoiceSnapshot)
                        .filter(MarketChoiceSnapshot.quote_id == created[0].quote_id))
        assert prices == sorted([2.05, 2.15]) or prices == sorted([1.8, 1.9])


def test_recovery_keeps_current_line_and_reference_line_independently(tmp_path, monkeypatch):
    from unittest.mock import patch

    from infrastructure.persistence.repositories.bookie_repository import BookieResolution
    from modules.odds_ingestion.market_odds_ingestion_service import MarketOddsIngestionService
    from modules.oddspapi import OddspapiEventResolution

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'recovery-roles.db'}")
    manager.create_tables()
    monkeypatch.setattr(market_repository, "db_manager", manager)
    monkeypatch.setattr(database, "db_manager", manager)
    with manager.get_session() as session:
        event = Event(slug="recovery-roles", starts_at=KICKOFF, sport="Football", competition="League",
                      home_team="Home", away_team="Away")
        bookie = Bookie(name="Bet365", slug="bet365")
        session.add_all([event, bookie])
        session.flush()
        event_id, bookie_id = event.id, bookie.bookie_id
    # Stored earlier, when 0.5 was still the provider's main line.
    MarketRepository.save_canonical_bookmaker_batches(
        event_id, [{"bookie_id": bookie_id, "markets": [_handicap_market("0.5", "1076", (1.9, 1.9))]}],
        source="oddspapi",
    )

    current = _handicap_market("0.25", "1074", (1.95, 1.85))  # born at T-8: no history
    reference = _handicap_market("0.5", "1076", (2.05, 1.8), history=True)
    for choice in current["choices"]:
        choice["historicalReference"] = False
    for choice in reference["choices"]:
        choice.update(mainLine=False, historicalReference=True)
    service = "modules.odds_ingestion.market_odds_ingestion_service"
    adapted = {"fixtureId": "fixture-1", "bookmakers": [{"slug": "bet365", "name": "Bet365",
                                                          "markets": [current, reference]}]}
    with patch(f"{service}.OddspapiEventResolver.resolve_from_odds_response",
               return_value=OddspapiEventResolution(oddspapi_fixture_id="fixture-1", canonical_event_id=event_id,
                                                    resolved=True, created_mappings=[])), \
            patch(f"{service}.MarketMappingRepository.build_index",
                  return_value=type("Index", (), {"market_mappings": {("oddspapi", "10", "1074"): object()}})()), \
            patch(f"{service}.OddspapiMarketAdapter.from_odds_response", return_value=adapted), \
            patch(f"{service}.BookieRepository.resolve_bookie_from_source",
                  return_value=BookieResolution(bookie=type("B", (), {"bookie_id": bookie_id})(),
                                                resolved=True, reused=True)), \
            patch(f"{service}.DualProcessOddsRepository.event_has_dual_process_odds", return_value=False):
        result = MarketOddsIngestionService.save_from_oddspapi_response({}, recovery_cutoff=KICKOFF)

    assert not result.skipped
    with manager.get_session() as session:
        roles = {(q.source_market_id, q.main_line, q.historical_reference)
                 for q in session.query(MarketChoiceQuote)}
        assert roles == {("1074", True, False), ("1076", False, True)}
        reference_ids = [q.quote_id for q in session.query(MarketChoiceQuote)
                         if q.source_market_id == "1076"]
        assert session.query(MarketChoiceSnapshot).filter(
            MarketChoiceSnapshot.quote_id.in_(reference_ids)).count() >= 4
