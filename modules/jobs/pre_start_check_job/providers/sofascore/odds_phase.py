"""SofaScore pre-start odds request and ingestion flow."""

from __future__ import annotations

from collections.abc import Collection
import logging
from infrastructure.settings import Config


from modules.competition.tracked_competitions import (
    tracked_competition_ids as get_tracked_competition_ids,
)
from modules.jobs.pre_start_check_job.odds_source_state import (
    SOFASCORE_SOURCE,
    PreStartOddsSourceStates,
)
from modules.odds_ingestion import (
    MarketOddsIngestionService,
    ProviderOddsSummary,
    restrict_candidates_to_allowed_moments,
    restrict_candidates_to_tracked_competitions,
    run_provider_odds_phase,
)
from modules.sofascore import api_client
from modules.sofascore.odds_fetcher import SofaScoreOddsFetcher

from .debug_response_writer import SofaScoreDebugResponseWriter
from .settings import SOFASCORE_PRE_START_SETTINGS, SofaScorePreStartSettings
from .tennis_observations import enrich_tennis_observations

logger = logging.getLogger(__name__)


def _merge_summaries(*summaries: ProviderOddsSummary) -> ProviderOddsSummary:
    merged = ProviderOddsSummary()
    for s in summaries:
        merged.candidates_seen += s.candidates_seen
        merged.requests_attempted += s.requests_attempted
        merged.events_ingested += s.events_ingested
        merged.events_skipped += s.events_skipped
        merged.events_failed += s.events_failed
        merged.missing_endpoints += s.missing_endpoints
        merged.markets_saved += s.markets_saved
    return merged


def run_sofascore_pre_start_odds(
    events_to_process: list[dict],
    source_states: PreStartOddsSourceStates,
    *,
    source: str = SOFASCORE_SOURCE,
    debug_mode: bool = False,
    odds_fetcher: SofaScoreOddsFetcher | None = None,
    tracked_competition_ids: Collection[int] | None = None,
    cooldown=None,
    settings: SofaScorePreStartSettings = SOFASCORE_PRE_START_SETTINGS,
) -> ProviderOddsSummary:
    """Fetch eligible SofaScore odds and persist confirmed 404s in one update."""
    logger.info("🔵 SofaScore pre-start odds starting...")
    events_to_process = restrict_candidates_to_tracked_competitions(
        events_to_process,
        tracked_competition_ids,
        provider="SofaScore",
    )
    events_to_process = restrict_candidates_to_allowed_moments(
        events_to_process,
        settings.allowed_moments,
        provider="SofaScore",
    )
    fetcher = odds_fetcher or SofaScoreOddsFetcher(api_client)

    def _has_resolved_sofascore_id(candidate: dict) -> bool:
        if candidate.get("sofascore_event_id") is None:
            logger.warning(
                "No sofascore_event_id available for event %s, skipping odds extraction",
                candidate["event_id"],
            )
            return False
        if cooldown and not cooldown.allows(candidate['sofascore_event_id'], candidate.get('minutes_until_start'), Config.PRE_START_ODDS_MOMENTS):
            logger.info('SofaScore missing odds retry suppressed event_id=%s moment=%s', candidate['event_id'], candidate.get('minutes_until_start'))
            return False
        return True

    def _fetch_sofascore_odds(candidate: dict):
        sofascore_event_id = candidate["sofascore_event_id"]
        result = fetcher.fetch_odds(
            sofascore_event_id,
            candidate["event_data"].get("slug"),
            capture_raw_response=debug_mode,
        )
        raw_payload = getattr(result, "raw_payload", None)
        if debug_mode and raw_payload is not None:
            SofaScoreDebugResponseWriter.save(
                event_id=candidate["event_id"],
                source_event_id=sofascore_event_id,
                minutes_until_start=candidate.get("minutes_until_start"),
                payload=raw_payload,
                competition_slug=candidate["event_data"].get("competition_slug"),
                sport=candidate["event_data"].get("sport"),
                home_participant=candidate["event_data"].get("home_team"),
                away_participant=candidate["event_data"].get("away_team"),
                event_label=candidate["event_data"].get("slug"),
            )
        if result.endpoint_missing:
            if cooldown:
                cooldown.missing(sofascore_event_id, candidate.get('minutes_until_start'))
            logger.info(
                "🚫 SofaScore odds endpoint missing for event_id=%s sofascore_event_id=%s",
                candidate["event_id"],
                sofascore_event_id,
            )
        elif result.payload and cooldown:
            cooldown.available(sofascore_event_id)
        return result

    def _ingest_sofascore_odds(candidate: dict, payload: dict):
        event_data = candidate["event_data"]
        # Raw SofaScore JSON is passed through unchanged from odds_fetcher.
        # SofaScoreMarketAdapter + CanonicalMarketNormalizer stamp each choice
        # with mainLine=True and sourceMarketId=<catalog marketId> before
        # MarketRepository persists MarketChoiceQuote.source_market_id.
        return MarketOddsIngestionService.save_from_sofascore_response(
            candidate["event_id"],
            payload,
            source=source,
            home_team=event_data.get("home_team"),
            away_team=event_data.get("away_team"),
            debug_mode=debug_mode,
            include_live_markets=settings.ingest_live_markets,
        )

    tracked_set = (
        set(tracked_competition_ids)
        if tracked_competition_ids is not None
        else set(get_tracked_competition_ids())
    )
    tracked_events = [
        e for e in events_to_process
        if (e.get("competition_id") or (e.get("event_data") or {}).get("competition_id")) in tracked_set
    ]
    untracked_events = [
        e for e in events_to_process
        if (e.get("competition_id") or (e.get("event_data") or {}).get("competition_id")) not in tracked_set
    ]

    summaries: list[ProviderOddsSummary] = []
    has_active_tracked = any(e.get("should_extract_odds") for e in tracked_events)
    if tracked_events:
        if has_active_tracked:
            logger.info(
                "🔵 [TRACKED] START SofaScore odds extraction (%s candidates)",
                len(tracked_events),
            )
        s_tracked = run_provider_odds_phase(
            tracked_events,
            source_states,
            source=source,
            can_fetch=_has_resolved_sofascore_id,
            fetch=_fetch_sofascore_odds,
            ingest=_ingest_sofascore_odds,
            on_ingested=enrich_tennis_observations,
            retry_missing=_has_resolved_sofascore_id if cooldown else None,
        )
        if has_active_tracked:
            logger.info(
                "🔵 [TRACKED] END SofaScore odds extraction (ingested=%s skipped=%s failed=%s)",
                s_tracked.events_ingested,
                s_tracked.events_skipped,
                s_tracked.events_failed,
            )
        summaries.append(s_tracked)

    has_active_untracked = any(e.get("should_extract_odds") for e in untracked_events)
    if untracked_events:
        if has_active_untracked:
            logger.info(
                "⚪ [UNTRACKED] START SofaScore odds extraction (%s candidates)",
                len(untracked_events),
            )
        s_untracked = run_provider_odds_phase(
            untracked_events,
            source_states,
            source=source,
            can_fetch=_has_resolved_sofascore_id,
            fetch=_fetch_sofascore_odds,
            ingest=_ingest_sofascore_odds,
            on_ingested=enrich_tennis_observations,
            retry_missing=_has_resolved_sofascore_id if cooldown else None,
        )
        if has_active_untracked:
            logger.info(
                "⚪ [UNTRACKED] END SofaScore odds extraction (ingested=%s skipped=%s failed=%s)",
                s_untracked.events_ingested,
                s_untracked.events_skipped,
                s_untracked.events_failed,
            )
        summaries.append(s_untracked)

    summary = _merge_summaries(*summaries) if summaries else ProviderOddsSummary()

    logger.info(
        "SofaScore pre-start odds summary: candidates=%s requests=%s ingested=%s "
        "skipped=%s failed=%s missing_endpoints=%s markets_saved=%s",
        summary.candidates_seen,
        summary.requests_attempted,
        summary.events_ingested,
        summary.events_skipped,
        summary.events_failed,
        summary.missing_endpoints,
        summary.markets_saved,
    )
    return summary
