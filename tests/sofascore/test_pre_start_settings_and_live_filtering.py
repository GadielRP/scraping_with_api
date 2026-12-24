"""Tests for versioned SofaScore pre-start settings and live-market filtering."""

from __future__ import annotations

import pytest

from modules.jobs.pre_start_check_job.providers.sofascore import (
    SOFASCORE_PRE_START_SETTINGS,
    SofaScorePreStartSettings,
    run_sofascore_pre_start_odds,
)
from modules.odds_ingestion.adapters.sofascore_market_adapter import (
    SofaScoreMarketAdapter,
)
from modules.odds_ingestion.fetch_result import OddsFetchResult
from modules.odds_ingestion.market_odds_ingestion_service import (
    MarketIngestionResult,
    MarketOddsIngestionService,
)


def _sample_sofascore_payload() -> dict:
    return {
        "eventId": 16416297,
        "markets": [
            {
                "marketId": 1,
                "sourceId": 204738955,
                "marketName": "Full time",
                "marketGroup": "1X2",
                "marketPeriod": "Full-time",
                "isLive": False,
                "suspended": False,
                "choices": [
                    {"name": "1", "fractionalValue": "29/10", "sourceId": 1},
                    {"name": "X", "fractionalValue": "5/2", "sourceId": 2},
                    {"name": "2", "fractionalValue": "19/20", "sourceId": 3},
                ],
            },
            {
                "marketId": 9,
                "sourceId": 204738956,
                "marketName": "Match goals",
                "marketGroup": "Match goals",
                "marketPeriod": "Full-time",
                "choiceGroup": "2.5",
                "isLive": True,
                "suspended": False,
                "choices": [
                    {"name": "Over", "fractionalValue": "1/1", "sourceId": 4},
                    {"name": "Under", "fractionalValue": "4/5", "sourceId": 5},
                ],
            },
        ],
    }


def test_sofascore_pre_start_settings_defaults_and_validation():
    assert SOFASCORE_PRE_START_SETTINGS.allowed_moments == ()
    assert SOFASCORE_PRE_START_SETTINGS.ingest_live_markets is False

    with pytest.raises(ValueError, match="ingest_live_markets"):
        SofaScorePreStartSettings(ingest_live_markets="false")  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="allowed_moments"):
        SofaScorePreStartSettings(allowed_moments=(True,))  # type: ignore[arg-type]


def test_sofascore_adapter_filters_live_markets_when_disabled():
    payload = _sample_sofascore_payload()

    filtered = SofaScoreMarketAdapter.from_event_odds_response(
        payload,
        include_live_markets=False,
    )
    assert len(filtered["markets"]) == 1
    assert filtered["markets"][0]["marketId"] == 1
    assert filtered["markets"][0]["isLive"] is False

    unfiltered = SofaScoreMarketAdapter.from_event_odds_response(
        payload,
        include_live_markets=True,
    )
    assert [m["isLive"] for m in unfiltered["markets"]] == [False, True]


def test_run_sofascore_pre_start_odds_applies_settings(monkeypatch):
    payload = _sample_sofascore_payload()
    captured: list[dict] = []

    class _StubFetcher:
        def fetch_odds(self, source_event_id, slug=None, *, capture_raw_response=False):
            return OddsFetchResult.from_payload(payload)

    def _fake_save(event_id, odds_response, **kwargs):
        captured.append({"event_id": event_id, **kwargs})
        return MarketIngestionResult(event_id=event_id, source="sofascore", markets_saved=1)

    monkeypatch.setattr(
        MarketOddsIngestionService,
        "save_from_sofascore_response",
        staticmethod(_fake_save),
    )

    candidates = [
        {
            "event_id": 101,
            "sofascore_event_id": 1001,
            "minutes_until_start": 5,
            "should_extract_odds": True,
            "event_data": {
                "competition_id": 1,
                "slug": "a-vs-b",
                "home_team": "A",
                "away_team": "B",
            },
        },
        {
            "event_id": 102,
            "sofascore_event_id": 1002,
            "minutes_until_start": 0,
            "should_extract_odds": True,
            "event_data": {
                "competition_id": 1,
                "slug": "c-vs-d",
                "home_team": "C",
                "away_team": "D",
            },
        },
    ]

    summary = run_sofascore_pre_start_odds(
        candidates,
        source_states={},
        odds_fetcher=_StubFetcher(),
        tracked_competition_ids=None,
        settings=SofaScorePreStartSettings(
            allowed_moments=(5,),
            ingest_live_markets=False,
        ),
    )

    assert summary.events_ingested == 1
    assert len(captured) == 1
    assert captured[0]["event_id"] == 101
    assert captured[0]["include_live_markets"] is False
