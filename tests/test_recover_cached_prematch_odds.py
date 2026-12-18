"""The cached-odds backfill selects past events with pre-kickoff cache and reuses the job flow."""

import json
from datetime import timedelta

from infrastructure.persistence import database
from infrastructure.persistence.catalogs.canonical_market_types import CANONICAL_MARKET_TYPE_IDS
from infrastructure.persistence.database import DatabaseManager
from infrastructure.persistence.models import (
    Bookie, Event, EventSourceMapping, Market, MarketChoice, MarketChoiceQuote, MarketChoiceSnapshot,
    OddspapiMainlineOutcomeCache,
)
from scripts.maintenance.oddspapi import recover_cached_prematch_odds as script
from shared.temporal import utc_now


def seed(session, slug, kickoff, cache_at):
    event = Event(slug=slug, starts_at=kickoff, sport="Football", competition="League",
                  home_team="Home", away_team="Away")
    session.add(event)
    session.flush()
    session.add(EventSourceMapping(event_id=event.id, source="oddspapi", source_event_id=f"fx-{slug}"))
    if cache_at is not None:
        session.add(OddspapiMainlineOutcomeCache(
            event_id=event.id, fixture_id=f"fx-{slug}", bookmaker_slug="pinnacle",
            source_market_id="101", source_outcome_id="1", captured_at=cache_at))
    return event.id


def seed_quotes(session, event_id, collected_at):
    bookie = Bookie(name="Pinnacle", slug="pinnacle")
    session.add(bookie)
    session.flush()
    market = Market(event_id=event_id, bookie_id=bookie.bookie_id, is_live=False,
                    market_type_id=CANONICAL_MARKET_TYPE_IDS["1x2_full_time"])
    session.add(market)
    session.flush()
    quotes = []
    for name, outcome in (("1", "1"), ("X", "2")):
        choice = MarketChoice(market_id=market.market_id, choice_name=name)
        session.add(choice)
        session.flush()
        quote = MarketChoiceQuote(choice_id=choice.choice_id, source="oddspapi", exchange_level=0,
                                  source_market_id="101", source_outcome_id=outcome)
        session.add(quote)
        session.flush()
        session.add(MarketChoiceSnapshot(quote_id=quote.quote_id, odds_value=2.0, collected_at=collected_at))
        quotes.append(quote.quote_id)
    return quotes


def test_selects_past_cached_events_and_reports_untouched_quotes(tmp_path, monkeypatch):
    manager = DatabaseManager(f"sqlite:///{tmp_path / 'backfill.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    monkeypatch.setattr(script, "REPORT_DIRECTORY", tmp_path / "reports")
    past, future = utc_now() - timedelta(days=2), utc_now() + timedelta(days=1)
    with manager.get_session() as session:
        selected = seed(session, "past", past, past - timedelta(hours=1))
        seed(session, "future", future, future - timedelta(hours=1))
        seed(session, "no-cache", past, None)
        seed(session, "late-cache", past, past + timedelta(minutes=10))
        refreshed_id, untouched_id = seed_quotes(session, selected, past)

    rows = script.select_cached_rows()
    assert [(row[0], row[1], row[4]) for row in rows] == [(selected, "fx-past", "pinnacle")]

    received = []

    def fake_recover(batch, **_):
        received.append(batch)
        with manager.get_session() as session:
            session.add(MarketChoiceSnapshot(quote_id=refreshed_id, odds_value=2.1, collected_at=utc_now()))

    monkeypatch.setattr(script, "recover_prematch_odds", fake_recover)
    script.main([])
    assert received == []
    script.main(["--commit"])
    assert [[tuple(row) for row in batch] for batch in received] == [[tuple(row) for row in rows]]

    [report] = (tmp_path / "reports").iterdir()
    lines = [json.loads(line) for line in report.read_text(encoding="utf-8").splitlines()]
    assert [(line["event_id"], line["fixture_id"], line["quote_id"], line["snapshots"]) for line in lines] == [
        (selected, "fx-past", untouched_id, 1),
    ]


def test_cache_from_debug_rebuilds_cache_before_recovery(tmp_path, monkeypatch):
    from infrastructure.persistence.repositories import oddspapi_mainline_cache_repository as cache_module

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'debug-cache.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    monkeypatch.setattr(cache_module, "db_manager", manager)
    past = utc_now() - timedelta(days=2)
    with manager.get_session() as session:
        with_debug = seed(session, "debug", past, past - timedelta(hours=1))
        without_debug = seed(session, "plain", past, past - timedelta(hours=1))

    debug_dir = tmp_path / "debug" / "football" / "league" / f"{with_debug}_Home_Away"
    debug_dir.mkdir(parents=True)
    (debug_dir / f"{with_debug}_fx-debug_t_5_odds_pinnacle.json").write_text(
        json.dumps({"fixtureId": "fx-debug", "sportId": 10, "bookmakerOdds": {}}), encoding="utf-8")
    monkeypatch.setattr(script.MarketMappingRepository, "build_index", lambda **_: None)
    monkeypatch.setattr(script.OddspapiMainlineOutcomeExtractor, "extract", lambda *_a, **_k: [
        {"bookmaker_slug": "pinnacle", "source_market_id": "1074", "source_outcome_id": "1075"}])
    received = []
    monkeypatch.setattr(script, "recover_prematch_odds", lambda rows, **_: received.append(list(rows)))

    script.main(["--cache-from-debug", str(tmp_path / "debug"), "--commit"])

    with manager.get_session() as session:
        cache = {row.event_id: row for row in session.query(OddspapiMainlineOutcomeCache)}
    assert cache[with_debug].source_market_id == "1074"
    assert cache[with_debug].captured_at.replace(tzinfo=None) < past.replace(tzinfo=None)
    assert cache[without_debug].source_market_id == "101"
    assert sorted(row[0] for row in received[0]) == sorted([with_debug, without_debug])


def test_include_t1_uses_t1_debug_like_t5(tmp_path, monkeypatch):
    from infrastructure.persistence.repositories import oddspapi_mainline_cache_repository as cache_module

    manager = DatabaseManager(f"sqlite:///{tmp_path / 't1.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    monkeypatch.setattr(cache_module, "db_manager", manager)
    past = utc_now() - timedelta(days=2)
    with manager.get_session() as session:
        event_id = seed(session, "debug", past, past - timedelta(hours=1))
    debug_dir = tmp_path / "debug"
    debug_dir.mkdir()
    (debug_dir / f"{event_id}_fx-debug_t_1_odds_pinnacle.json").write_text(
        json.dumps({"fixtureId": "fx-debug", "sportId": 10, "bookmakerOdds": {}}), encoding="utf-8")
    monkeypatch.setattr(script.MarketMappingRepository, "build_index", lambda **_: None)
    monkeypatch.setattr(script.OddspapiMainlineOutcomeExtractor, "extract", lambda *_a, **_k: [
        {"bookmaker_slug": "pinnacle", "source_market_id": "1074", "source_outcome_id": "1075"}])
    monkeypatch.setattr(script, "recover_prematch_odds", lambda rows, **_: None)
    cache_file = tmp_path / "cache.json"

    script.main(["--cache-from-debug", str(debug_dir), "--save-cache", str(cache_file)])
    assert json.loads(cache_file.read_text(encoding="utf-8"))["events"] == []

    script.main(["--cache-from-debug", str(debug_dir), "--include-t1", "--save-cache", str(cache_file)])
    [cache] = json.loads(cache_file.read_text(encoding="utf-8"))["events"]
    assert cache["event_id"] == event_id
    assert cache["captured_at"] == (past - timedelta(minutes=1)).isoformat()


def test_explicit_event_without_cache_is_rebuilt_from_debug(tmp_path, monkeypatch):
    from infrastructure.persistence.repositories import oddspapi_mainline_cache_repository as cache_module

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'nocache.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    monkeypatch.setattr(cache_module, "db_manager", manager)
    past = utc_now() - timedelta(days=2)
    with manager.get_session() as session:
        event_id = seed(session, "debug", past, None)
    debug_dir = tmp_path / "debug"
    debug_dir.mkdir()
    (debug_dir / f"{event_id}_fx-debug_t_5_odds_pinnacle.json").write_text(
        json.dumps({"fixtureId": "fx-debug", "sportId": 10, "bookmakerOdds": {}}), encoding="utf-8")
    monkeypatch.setattr(script.MarketMappingRepository, "build_index", lambda **_: None)
    monkeypatch.setattr(script.OddspapiMainlineOutcomeExtractor, "extract", lambda *_a, **_k: [
        {"bookmaker_slug": "pinnacle", "source_market_id": "1074", "source_outcome_id": "1075"}])
    received = []
    monkeypatch.setattr(script, "recover_prematch_odds", lambda rows, **_: received.append(list(rows)))
    cache_file = tmp_path / "cache.json"

    script.main(["--event-id", str(event_id), "--cache-from-debug", str(debug_dir), "--save-cache", str(cache_file)])
    assert [c["event_id"] for c in json.loads(cache_file.read_text(encoding="utf-8"))["events"]] == [event_id]

    # Server: no cache and no debug; the file alone selects the event and rebuilds its cache.
    script.main(["--event-id", str(event_id), "--cache-from-file", str(cache_file), "--commit"])
    assert [(row[0], row[4]) for row in received[0]] == [(event_id, "pinnacle")]


def test_saved_cache_file_rebuilds_cache_without_debug(tmp_path, monkeypatch):
    from infrastructure.persistence.repositories import oddspapi_mainline_cache_repository as cache_module

    manager = DatabaseManager(f"sqlite:///{tmp_path / 'cache-file.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    monkeypatch.setattr(cache_module, "db_manager", manager)
    past = utc_now() - timedelta(days=2)
    with manager.get_session() as session:
        event_id = seed(session, "debug", past, past - timedelta(hours=1))

    debug_dir = tmp_path / "debug"
    debug_dir.mkdir()
    (debug_dir / f"{event_id}_fx-debug_t_5_odds_pinnacle.json").write_text(
        json.dumps({"fixtureId": "fx-debug", "sportId": 10, "bookmakerOdds": {}}), encoding="utf-8")
    monkeypatch.setattr(script.MarketMappingRepository, "build_index", lambda **_: None)
    monkeypatch.setattr(script.OddspapiMainlineOutcomeExtractor, "extract", lambda *_a, **_k: [
        {"bookmaker_slug": "pinnacle", "source_market_id": "1074", "source_outcome_id": "1075"}])
    received = []
    monkeypatch.setattr(script, "recover_prematch_odds", lambda rows, **_: received.append(list(rows)))
    cache_file = tmp_path / "cache.json"

    # Local dry run: writes the file, touches neither the database nor the API.
    script.main(["--cache-from-debug", str(debug_dir), "--save-cache", str(cache_file)])
    with manager.get_session() as session:
        assert [row.source_market_id for row in session.query(OddspapiMainlineOutcomeCache)] == ["101"]
    assert received == []

    # Server: no debug responses, the file rebuilds the cache before the recovery.
    monkeypatch.setattr(script.OddspapiMainlineOutcomeExtractor, "extract", None)
    script.main(["--cache-from-file", str(cache_file), "--commit"])
    with manager.get_session() as session:
        cache = session.query(OddspapiMainlineOutcomeCache).one()
    assert (cache.source_market_id, cache.source_outcome_id) == ("1074", "1075")
    assert cache.captured_at.replace(tzinfo=None) < past.replace(tzinfo=None)
    assert [row[0] for row in received[0]] == [event_id]


def test_save_debug_response_runs_recovery_in_debug_mode(tmp_path, monkeypatch):
    manager = DatabaseManager(f"sqlite:///{tmp_path / 'debug.db'}")
    manager.create_tables()
    monkeypatch.setattr(database, "db_manager", manager)
    past = utc_now() - timedelta(days=2)
    with manager.get_session() as session:
        seed(session, "past", past, past - timedelta(hours=1))
    monkeypatch.setattr(script.Config, "ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES", True)
    received = []
    monkeypatch.setattr(script, "recover_prematch_odds", lambda rows, **kwargs: received.append(kwargs))

    script.main(["--commit", "--save-debug-response"])

    assert received == [{"debug_mode": True}]
    assert script.Config.ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES is False
