"""Wiring tests: the batch processor should hand the acquisition service an
exchange fan-out executor whenever more than one OddsPapi API key is
available, even for a single candidate/event."""

from __future__ import annotations

import pytest
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

from infrastructure.settings.config import Config

from modules.jobs.pre_start_check_job.providers.oddspapi.event_selector import (
    OddspapiPreStartCandidate,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.exchange_historical_fetch_executor import (
    OddspapiExchangeHistoricalFetchExecutor,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.odds_acquisition_service import (
    OddspapiOddsAcquisitionResult,
    OddspapiPreStartOddsAcquisitionService,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.odds_batch_processor import (
    OddspapiPreStartOddsBatchProcessor,
)
from modules.jobs.pre_start_check_job.providers.oddspapi import odds_batch_processor as batch_module


@pytest.fixture(autouse=True)
def _isolate_unavailable_endpoint_writes(monkeypatch):
    module = "modules.jobs.pre_start_check_job.providers.oddspapi.odds_batch_processor"
    monkeypatch.setattr(f"{module}.free_endpoint_api_keys", lambda: [])
    monkeypatch.setattr(f"{module}.odds_endpoint_api_keys", lambda: [])
    monkeypatch.setattr(
        f"{module}.get_oddspapi_key_scheduler",
        lambda: SimpleNamespace(available_key_count=lambda endpoint: 0),
    )
    monkeypatch.setattr(
        f"{module}.OddspapiMainlineCacheRepository.event_ids_with_cache",
        lambda ids: set(ids),
    )
    monkeypatch.setattr(
        "modules.jobs.pre_start_check_job.providers.oddspapi."
        "odds_batch_processor.mark_missing_endpoints_unavailable",
        lambda *args: None,
    )


def _candidate(event_id=101) -> OddspapiPreStartCandidate:
    return OddspapiPreStartCandidate(
        event_id=event_id,
        fixture_id="fixture-1",
        minutes_until_start=120,
        has_odds=True,
        source_sport_id="10",
    )


def _capture_acquire_calls(monkeypatch):
    calls: list[dict] = []

    def fake_acquire(self, fixture_id, **kwargs):
        calls.append({"fixture_id": fixture_id, **kwargs})
        return OddspapiOddsAcquisitionResult()

    monkeypatch.setattr(
        OddspapiPreStartOddsAcquisitionService,
        "acquire",
        fake_acquire,
    )
    return calls


def _process(candidate, **kwargs):
    # No fetcher/acquisition_service injected: this keeps _custom_pipeline
    # False, matching the real production wiring in odds_phase.py.
    processor = OddspapiPreStartOddsBatchProcessor()
    return processor.process(
        [candidate],
        bookmakers=["pinnacle"],
        exchange_bookmakers=["betfair-ex"],
        market_mapping_index={},
        **kwargs,
    )


def test_single_event_gets_exchange_fetch_executor_with_multiple_keys(monkeypatch):
    calls = _capture_acquire_calls(monkeypatch)

    _process(
        _candidate(),
        api_keys=["key-1", "key-2", "key-3"],
        max_workers=3,
    )

    assert len(calls) == 1
    executor = calls[0]["exchange_fetch_executor"]
    assert isinstance(executor, OddspapiExchangeHistoricalFetchExecutor)


def test_single_api_key_does_not_build_an_executor(monkeypatch):
    calls = _capture_acquire_calls(monkeypatch)

    _process(
        _candidate(),
        api_keys=["key-1"],
        max_workers=3,
    )

    assert calls[0]["exchange_fetch_executor"] is None


def test_no_api_keys_does_not_build_an_executor(monkeypatch):
    calls = _capture_acquire_calls(monkeypatch)

    _process(_candidate())

    assert calls[0]["exchange_fetch_executor"] is None


@pytest.mark.parametrize("persist", [False, True])
def test_change_flag_does_not_override_persist_controls(monkeypatch, persist):
    monkeypatch.setattr(batch_module, "ODDSPAPI_PRE_START_SETTINGS", replace(
        batch_module.ODDSPAPI_PRE_START_SETTINGS,
        significant_change_enabled=True,
        historical_as_of_persist=persist,
    ))
    calls = _capture_acquire_calls(monkeypatch)
    candidate = replace(_candidate(), minutes_until_start=0)
    _process(candidate)
    assert calls[0]["attach_as_of"] is persist
    assert calls[0]["as_of_moments"] == (list(Config.PRE_START_ODDS_MOMENTS) if persist else None)


def test_forced_key_moment_routes_non_live_candidate_to_significant_change(monkeypatch):
    monkeypatch.setattr(
        batch_module,
        "ODDSPAPI_PRE_START_SETTINGS",
        replace(batch_module.ODDSPAPI_PRE_START_SETTINGS, significant_change_forced_moments=(5,)),
    )
    calls = _capture_acquire_calls(monkeypatch)
    candidate = replace(
        _candidate(),
        minutes_until_start=5,
        starts_at=datetime(2026, 9, 4, 12, tzinfo=timezone.utc),
    )

    _process(candidate)

    assert calls[0]["is_live"] is False
    assert calls[0]["force_significant_changes"] is True


@pytest.mark.parametrize("minute,use_cache", [(120, False), (5, True), (0, True)])
def test_historical_acquisition_keeps_mainline_cache_through_ingestion(
    monkeypatch, minute, use_cache
):
    from modules.odds_ingestion.market_odds_ingestion_service import (
        MarketIngestionResult,
    )

    monkeypatch.setattr(
        batch_module,
        "ODDSPAPI_PRE_START_SETTINGS",
        replace(
            batch_module.ODDSPAPI_PRE_START_SETTINGS,
            significant_change_forced_moments=(5,),
        ),
    )
    # Historical prices have no mainLine flags; the stored cache supplies identity.
    payload = {
        "fixtureId": "fixture-1",
        "sportId": "10",
        "bookmakerOdds": {
            "pinnacle": {
                "markets": {
                    "101": {
                        "outcomes": {
                            outcome: {"players": {"0": {"price": price}}}
                            for outcome, price in (
                                ("101", 2.8),
                                ("102", 3.4),
                                ("103", 2.5),
                            )
                        }
                    }
                }
            }
        },
    }
    monkeypatch.setattr(
        OddspapiPreStartOddsAcquisitionService,
        "acquire",
        lambda *args, **kwargs: OddspapiOddsAcquisitionResult(payload=payload),
    )
    ingestion_calls = []

    def ingest(response, **kwargs):
        ingestion_calls.append(kwargs)
        return MarketIngestionResult(event_id=101, source="oddspapi", markets_saved=1)

    monkeypatch.setattr(
        batch_module.MarketOddsIngestionService, "save_from_oddspapi_response", ingest
    )
    summary = _process(
        replace(
            _candidate(),
            minutes_until_start=minute,
            starts_at=datetime(2026, 9, 4, 12, tzinfo=timezone.utc),
        )
    )
    assert summary.events_ingested == 1
    assert ingestion_calls[0]["use_mainline_cache"] is use_cache


def test_forced_key_moment_bypasses_closing_only_gate(monkeypatch):
    monkeypatch.setattr(
        batch_module,
        "ODDSPAPI_PRE_START_SETTINGS",
        replace(
            batch_module.ODDSPAPI_PRE_START_SETTINGS,
            significant_change_forced_moments=(5,),
            closing_only=True,
        ),
    )
    calls = _capture_acquire_calls(monkeypatch)
    candidate = replace(
        _candidate(),
        minutes_until_start=5,
        starts_at=datetime(2026, 9, 4, 12, tzinfo=timezone.utc),
    )

    _process(candidate)

    assert len(calls) == 1
    assert calls[0]["force_significant_changes"] is True


def test_forced_key_moment_can_prime_missing_mainline_cache(monkeypatch):
    monkeypatch.setattr(
        batch_module,
        "ODDSPAPI_PRE_START_SETTINGS",
        replace(batch_module.ODDSPAPI_PRE_START_SETTINGS, significant_change_forced_moments=(5,)),
    )
    monkeypatch.setattr(
        batch_module.OddspapiMainlineCacheRepository,
        "event_ids_with_cache",
        lambda _event_ids: set(),
    )
    calls = _capture_acquire_calls(monkeypatch)
    candidate = replace(
        _candidate(),
        minutes_until_start=5,
        starts_at=datetime(2026, 9, 4, 12, tzinfo=timezone.utc),
    )

    _process(candidate)

    assert len(calls) == 1
    assert calls[0]["is_live"] is False
    assert calls[0]["force_significant_changes"] is True


def test_debug_mode_saves_each_retained_endpoint_response(monkeypatch):
    monkeypatch.setattr(Config, "ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES", False)
    saved = []
    monkeypatch.setattr(
        batch_module.OddspapiDebugResponseWriter,
        "save",
        lambda **kwargs: saved.append(kwargs),
    )

    def fake_acquire(self, fixture_id, **kwargs):
        return OddspapiOddsAcquisitionResult(
            debug_responses=[
                SimpleNamespace(
                    payload={"endpoint": "odds"},
                    endpoint="odds",
                    bookmakers=["pinnacle", "bet365"],
                ),
                SimpleNamespace(
                    payload={"endpoint": "historical-odds"},
                    endpoint="historical-odds",
                    bookmakers=["pinnacle", "bet365"],
                ),
            ]
        )

    monkeypatch.setattr(
        OddspapiPreStartOddsAcquisitionService,
        "acquire",
        fake_acquire,
    )
    _process(_candidate(), debug_mode=True)

    assert [item["endpoint"] for item in saved] == ["odds", "historical-odds"]


def test_exchange_debug_responses_require_independent_flag(monkeypatch):
    monkeypatch.setattr(
        Config, "ENABLE_ODDSPAPI_SAVE_EXCHANGE_HISTORICAL_RESPONSES", True
    )
    saved = []
    monkeypatch.setattr(
        batch_module.OddspapiDebugResponseWriter,
        "save",
        lambda **kwargs: saved.append(kwargs),
    )

    def fake_acquire(self, fixture_id, **kwargs):
        return OddspapiOddsAcquisitionResult(
            debug_responses=[
                SimpleNamespace(
                    payload={"outcome": 301},
                    endpoint="historical-odds",
                    bookmakers=["betfair-ex"],
                    is_exchange_historical=True,
                    outcome_id="301",
                )
            ]
        )

    monkeypatch.setattr(
        OddspapiPreStartOddsAcquisitionService,
        "acquire",
        fake_acquire,
    )
    _process(_candidate(), debug_mode=False)

    assert len(saved) == 1
    assert saved[0]["outcome_id"] == "301"


def test_exchange_debug_files_are_unique_per_outcome(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    writer = batch_module.OddspapiDebugResponseWriter

    first = writer.save(
        event_id=101,
        fixture_id="fixture-1",
        bookmakers=["betfair-ex"],
        payload={"outcome": 301},
        endpoint="historical-odds",
        outcome_id="301",
        minutes_until_start=0,
    )
    second = writer.save(
        event_id=101,
        fixture_id="fixture-1",
        bookmakers=["betfair-ex"],
        payload={"outcome": 302},
        endpoint="historical-odds",
        outcome_id="302",
        minutes_until_start=0,
    )

    assert first is not None and second is not None
    assert first != second
    assert first.exists() and second.exists()



def test_custom_pipeline_never_builds_an_executor_even_with_multiple_keys():
    """A caller-supplied fetcher/acquisition_service marks a custom
    test/pipeline path; we must not silently spin up real OddsPapiClient
    instances behind it."""
    captured: list[dict] = []

    class _CapturingAcquisitionService:
        def acquire(self, fixture_id, **kwargs):
            captured.append({"fixture_id": fixture_id, **kwargs})
            return OddspapiOddsAcquisitionResult()

    processor = OddspapiPreStartOddsBatchProcessor(
        acquisition_service=_CapturingAcquisitionService(),
    )

    processor.process(
        [_candidate()],
        bookmakers=["pinnacle"],
        exchange_bookmakers=["betfair-ex"],
        market_mapping_index={},
        api_keys=["key-1", "key-2"],
        max_workers=2,
    )

    # This processor was built with a custom acquisition_service, so
    # _custom_pipeline is True and the executor must stay disabled.
    assert captured[0]["exchange_fetch_executor"] is None


def test_debug_response_writer_competition_folder(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    writer = batch_module.OddspapiDebugResponseWriter

    saved_path = writer.save(
        event_id=286174,
        fixture_id="id1000000872478580",
        bookmakers=["pinnacle", "bet365", "betfair-ex"],
        payload={"odds": []},
        endpoint="odds",
        minutes_until_start=5,
        competition_slug="LaLiga",
        sport="Football",
        home_participant="Málaga CF",
        away_participant="Villarreal",
    )

    assert saved_path is not None
    assert saved_path.resolve().parent == tmp_path / "debug" / "oddspapi" / "odds_responses" / "football" / "laliga" / "286174_Malaga_CF_Villarreal"
    assert saved_path.exists()
