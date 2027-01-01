"""Compose current and historical OddsPapi requests for one fixture."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging

from infrastructure.persistence.repositories.market_mapping_repository import (
    MarketMappingIndex,
)
from infrastructure.persistence.repositories.oddspapi_mainline_cache_repository import (
    OddspapiMainlineCacheRepository,
)
from infrastructure.settings.config import Config
from modules.oddspapi.historical_odds_as_of import OddspapiHistoricalOddsAsOf
from modules.odds_ingestion.fetch_result import OddsFetchResult

from .constants import (
    ODDSPAPI_CURRENT_ODDS_ENDPOINT,
    ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
)
from .exchange_historical_fetch_executor import (
    OddspapiExchangeHistoricalFetchExecutor,
)
from .exchange_outcome_selector import (
    ExchangeHistoricalSelection,
    OddspapiExchangeOutcomeSelector,
)
from .historical_odds_enricher import OddspapiHistoricalOddsEnricher
from .historical_payload_selector import (
    HistoricalPayloadSelectionContext,
)
from .mainline_outcome_extractor import OddspapiMainlineOutcomeExtractor
from .odds_fetcher import OddspapiOddsFetcher
from .settings import ODDSPAPI_PRE_START_SETTINGS

logger = logging.getLogger(__name__)


@dataclass
class OddspapiDebugResponse:
    """Raw response metadata retained independently for each endpoint call."""

    payload: dict
    endpoint: str
    bookmakers: list[str] = field(default_factory=list)
    is_exchange_historical: bool = False
    outcome_id: str | int | None = None


@dataclass
class OddspapiOddsAcquisitionResult:
    payload: dict | None = None
    debug_raw_payload: dict | None = None
    debug_endpoint: str | None = None
    debug_bookmakers: list[str] = field(default_factory=list)
    debug_responses: list[OddspapiDebugResponse] = field(default_factory=list)
    bookies_requested: int = 0
    bookmaker_slugs_requested: list[str] = field(default_factory=list)
    endpoint_missing: bool = False
    http_requests_attempted: int = 0
    exchange_historical_requests_attempted: int = 0
    exchange_historical_requests_failed: int = 0
    exchange_outcomes_selected: int = 0
    exchange_outcomes_skipped_budget: int = 0
    exchange_selection_diagnostics: dict[str, int] = field(default_factory=dict)
    mainline_outcomes_cached: int = 0
    as_of_quotes: list = field(default_factory=list)
    historical_raw_markets_seen: int = 0
    historical_raw_outcomes_seen: int = 0
    historical_preselected_markets: int = 0
    historical_preselected_outcomes: int = 0
    historical_markets_removed_unmapped: int = 0
    historical_outcomes_removed_unmapped: int = 0
    historical_markets_removed_non_mainline: int = 0
    historical_preselection_bypassed: bool = False
    historical_preselection_bypass_reason: str | None = None
    historical_selection_diagnostics: list[dict] = field(default_factory=list)


class OddspapiPreStartOddsAcquisitionService:
    """Acquire one fixture while keeping provider-specific branching isolated."""

    def __init__(
        self,
        fetcher: OddspapiOddsFetcher | None = None,
        mainline_cache_repository: type[OddspapiMainlineCacheRepository] = (
            OddspapiMainlineCacheRepository
        ),
    ):
        self.fetcher = fetcher or OddspapiOddsFetcher()
        self.mainline_cache_repository = mainline_cache_repository

    @staticmethod
    def _unique_bookmakers(*groups: list[str] | None) -> list[str]:
        unique: list[str] = []
        seen: set[str] = set()
        for group in groups:
            for value in group or []:
                slug = str(value).strip().lower()
                if slug and slug not in seen:
                    seen.add(slug)
                    unique.append(slug)
        return unique

    @staticmethod
    def _validate_bookmaker_groups(
        regular_bookmakers: list[str],
        exchange_bookmakers: list[str],
    ) -> None:
        overlap = set(regular_bookmakers).intersection(exchange_bookmakers)
        if overlap:
            raise ValueError(
                "Oddspapi bookmakers cannot be configured as both regular "
                f"and exchange: {', '.join(sorted(overlap))}"
            )

    @staticmethod
    def _should_enrich_opening_odds(
        minutes_until_start: int | float | None,
        exchange_historical_moments: list[int] | None,
    ) -> bool:
        if minutes_until_start is None:
            return False
        moments = set(
            ODDSPAPI_PRE_START_SETTINGS.resolved_opening_historical_moments(
                exchange_historical_moments
            )
        )
        try:
            return int(minutes_until_start) in moments
        except (TypeError, ValueError):
            return False

    def _fetch(
        self,
        fixture_id: str,
        *,
        bookmakers: list[str],
        endpoint: str,
        source_sport_id: str | int | None,
        outcome_id: int | None = None,
        minimum_initial_span_minutes: float = 0.0,
        require_active_quotes: bool = True,
        capture_raw_response: bool = False,
        as_of_targets: list[tuple[int, datetime, datetime]] | None = None,
        current_cutoff_utc: datetime | None = None,
        enable_significant_changes: bool = False,
        min_change_magnitude_pct: float = 20.0,
        min_history_hours: float = 24.0,
        flash_reversal_minutes: float = 3.0,
        min_price: float = 1.01,
        kickoff_utc: datetime | None = None,
        available_through_utc: datetime | None = None,
        selection_context: HistoricalPayloadSelectionContext | None = None,
    ) -> OddsFetchResult:
        return self.fetcher.fetch_odds(
            fixture_id,
            bookmakers=bookmakers,
            endpoint=endpoint,
            source_sport_id=source_sport_id,
            outcome_id=outcome_id,
            minimum_initial_span_minutes=minimum_initial_span_minutes,
            require_active_quotes=require_active_quotes,
            capture_raw_response=capture_raw_response,
            as_of_targets=as_of_targets,
            current_cutoff_utc=current_cutoff_utc,
            enable_significant_changes=enable_significant_changes,
            min_change_magnitude_pct=min_change_magnitude_pct,
            min_history_hours=min_history_hours,
            flash_reversal_minutes=flash_reversal_minutes,
            min_price=min_price,
            kickoff_utc=kickoff_utc,
            available_through_utc=available_through_utc,
            selection_context=selection_context,
        )

    @staticmethod
    def _record_selection_diagnostics(
        result: OddspapiOddsAcquisitionResult,
        fetch_result: OddsFetchResult | None,
    ) -> None:
        diag = getattr(fetch_result, "selection_diagnostics", None)
        if not isinstance(diag, dict):
            return
        result.historical_raw_markets_seen += int(diag.get("raw_markets_seen", 0) or 0)
        result.historical_raw_outcomes_seen += int(diag.get("raw_outcomes_seen", 0) or 0)
        result.historical_preselected_markets += int(diag.get("selected_markets", 0) or 0)
        result.historical_preselected_outcomes += int(diag.get("selected_outcomes", 0) or 0)
        result.historical_markets_removed_unmapped += int(
            diag.get("skipped_unmapped_markets", 0) or 0
        )
        result.historical_outcomes_removed_unmapped += int(
            diag.get("skipped_unmapped_outcomes", 0) or 0
        )
        result.historical_markets_removed_non_mainline += int(
            diag.get("skipped_non_mainline_markets", 0) or 0
        )
        if diag.get("bypassed"):
            result.historical_preselection_bypassed = True
            result.historical_preselection_bypass_reason = diag.get("bypass_reason")
        result.historical_selection_diagnostics.append(diag)

    def _save_historical_reference(
        self,
        event_id: int,
        fixture_id: str,
        source_sport_id: str | int | None,
        fetch_result: OddsFetchResult | None,
    ) -> None:
        """Persist the evaluated Historical Reference Lines before ingestion reads them."""
        diag = getattr(fetch_result, "selection_diagnostics", None)
        reference = diag.get("historical_reference") if isinstance(diag, dict) else None
        saver = getattr(self.mainline_cache_repository, "save_historical_reference_outcomes", None)
        if not reference or not reference.get("evaluated_families") or not callable(saver):
            return
        saver(
            event_id,
            fixture_id,
            None if source_sport_id is None else str(source_sport_id),
            reference["rows"],
            [tuple(family) for family in reference["evaluated_families"]],
        )
        reasons: dict[str, int] = {}
        for decision in reference.get("decisions") or ():
            reasons[decision["reason"]] = reasons.get(decision["reason"], 0) + 1
            if decision["reason"] == "alternative_line_selected":
                logger.info(
                    "Oddspapi historical reference event_id=%s bookmaker=%s market=%s "
                    "current=%s reference=%s first_valid_at=%s",
                    event_id,
                    decision["bookmakerSlug"],
                    decision["canonicalMarketKey"],
                    decision["currentMarketIds"],
                    decision["referenceMarketId"],
                    decision["referenceFirstValidAt"],
                )
        logger.info(
            "Oddspapi historical reference evaluated event_id=%s fixture_id=%s %s",
            event_id,
            fixture_id,
            reasons,
        )

    @staticmethod
    def _record_as_of_quotes(
        result: OddspapiOddsAcquisitionResult,
        fetch_result: OddsFetchResult | None,
    ) -> None:
        quotes = getattr(fetch_result, "as_of_quotes", None) or ()
        if quotes:
            result.as_of_quotes.extend(quotes)

    @staticmethod
    def _record_debug_response(
        result: OddspapiOddsAcquisitionResult,
        fetch_result: OddsFetchResult | None,
        *,
        endpoint: str,
        bookmakers: list[str],
        is_exchange_historical: bool = False,
        outcome_id: str | int | None = None,
    ) -> None:
        raw_payload = getattr(fetch_result, "raw_payload", None)
        if not isinstance(raw_payload, dict):
            return
        result.debug_responses.append(
            OddspapiDebugResponse(
                payload=raw_payload,
                endpoint=endpoint,
                bookmakers=list(bookmakers),
                is_exchange_historical=is_exchange_historical,
                outcome_id=outcome_id,
            )
        )

    def _selection_limit(
        self,
        *,
        exchange_max_outcomes_per_event: int,
        exchange_request_budget: int | None,
    ) -> int | None:
        selection_limit = (
            max(0, int(exchange_max_outcomes_per_event))
            if exchange_max_outcomes_per_event
            and int(exchange_max_outcomes_per_event) > 0
            else None
        )
        if exchange_request_budget is None:
            return selection_limit
        if selection_limit is None:
            return max(0, exchange_request_budget)
        return min(selection_limit, max(0, exchange_request_budget))

    def _apply_exchange_historical_result(
        self,
        fixture_id: str,
        selection: ExchangeHistoricalSelection,
        historical_result: OddsFetchResult | None,
        error: Exception | None,
        *,
        payload: dict | None,
        result: OddspapiOddsAcquisitionResult,
        merge_full_bookmakers: bool,
        select_latest_current: bool = False,
    ) -> dict | None:
        if error is not None:
            result.exchange_historical_requests_failed += 1
            logger.warning(
                "Oddspapi exchange historical request failed "
                "fixture_id=%s bookmaker=%s market_id=%s "
                "outcome_id=%s: %s",
                fixture_id,
                selection.bookmaker_slug,
                selection.source_market_id,
                selection.source_outcome_id,
                error,
            )
            return payload
        if historical_result is None or historical_result.endpoint_missing:
            result.exchange_historical_requests_failed += 1
            return payload
        self._record_debug_response(
            result,
            historical_result,
            endpoint=ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
            bookmakers=[selection.bookmaker_slug],
            is_exchange_historical=True,
            outcome_id=selection.source_outcome_id,
        )
        self._record_as_of_quotes(result, historical_result)
        if not historical_result.payload:
            return payload
        if merge_full_bookmakers:
            if select_latest_current:
                return OddspapiHistoricalOddsEnricher.merge_latest_current_odds(
                    payload,
                    historical_result.payload,
                )
            return OddspapiHistoricalOddsEnricher.merge_bookmaker_odds(
                payload,
                historical_result.payload,
            )
        return OddspapiHistoricalOddsEnricher.merge_initial_prices(
            payload or {},
            historical_result.payload,
        )

    def _fetch_exchange_historical_selections(
        self,
        fixture_id: str,
        *,
        selections: list[ExchangeHistoricalSelection],
        source_sport_id: str | int | None,
        minimum_initial_span_minutes: float,
        require_active_quotes: bool = True,
        payload: dict | None,
        result: OddspapiOddsAcquisitionResult,
        requested_bookmakers: set[str],
        merge_full_bookmakers: bool,
        select_latest_current: bool = False,
        fetch_executor: OddspapiExchangeHistoricalFetchExecutor | None = None,
        capture_raw_response: bool = False,
        as_of_targets: list[tuple[int, datetime, datetime]] | None = None,
        current_cutoff_utc: datetime | None = None,
        enable_significant_changes: bool = False,
        min_change_magnitude_pct: float = 20.0,
        min_history_hours: float = 24.0,
        flash_reversal_minutes: float = 3.0,
        min_price: float = 1.01,
        kickoff_utc: datetime | None = None,
        available_through_utc: datetime | None = None,
    ) -> dict | None:
        for selection in selections:
            requested_bookmakers.add(selection.bookmaker_slug)

        if fetch_executor is not None and len(selections) > 1:
            result.http_requests_attempted += len(selections)
            result.exchange_historical_requests_attempted += len(selections)
            outcomes = fetch_executor.fetch_all(
                fixture_id,
                selections=selections,
                source_sport_id=source_sport_id,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                capture_raw_response=capture_raw_response,
                as_of_targets=as_of_targets,
                current_cutoff_utc=current_cutoff_utc,
                enable_significant_changes=enable_significant_changes,
                min_change_magnitude_pct=min_change_magnitude_pct,
                min_history_hours=min_history_hours,
                flash_reversal_minutes=flash_reversal_minutes,
                min_price=min_price,
                kickoff_utc=kickoff_utc,
                available_through_utc=available_through_utc,
            )
            for outcome in outcomes:
                payload = self._apply_exchange_historical_result(
                    fixture_id,
                    outcome.selection,
                    outcome.result,
                    outcome.error,
                    payload=payload,
                    result=result,
                    merge_full_bookmakers=merge_full_bookmakers,
                    select_latest_current=select_latest_current,
                )
            return payload

        for selection in selections:
            result.http_requests_attempted += 1
            result.exchange_historical_requests_attempted += 1
            historical_result = None
            error = None
            try:
                historical_result = self._fetch(
                    fixture_id,
                    bookmakers=[selection.bookmaker_slug],
                    endpoint=ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
                    source_sport_id=source_sport_id,
                    outcome_id=int(selection.source_outcome_id),
                    minimum_initial_span_minutes=minimum_initial_span_minutes,
                    require_active_quotes=require_active_quotes,
                    capture_raw_response=capture_raw_response,
                    as_of_targets=as_of_targets,
                    current_cutoff_utc=current_cutoff_utc,
                    enable_significant_changes=enable_significant_changes,
                    min_change_magnitude_pct=min_change_magnitude_pct,
                    min_history_hours=min_history_hours,
                    flash_reversal_minutes=flash_reversal_minutes,
                    min_price=min_price,
                    kickoff_utc=kickoff_utc,
                    available_through_utc=available_through_utc,
                )
            except Exception as exc:
                error = exc
            payload = self._apply_exchange_historical_result(
                fixture_id,
                selection,
                historical_result,
                error,
                payload=payload,
                result=result,
                merge_full_bookmakers=merge_full_bookmakers,
                select_latest_current=select_latest_current,
            )
        return payload

    def _acquire_live(
        self,
        fixture_id: str,
        *,
        event_id: int,
        source_sport_id: str | int | None,
        enable_exchange_historical: bool,
        regular: list[str],
        exchange: list[str],
        market_mapping_index: MarketMappingIndex | None = None,
        allowed_market_keys: list[str] | None = None,
        allowed_market_groups: list[str] | None = None,
        allowed_market_periods: list[str] | None = None,
        persist_main_line_only: bool = False,
        mainline_fallback_bookmakers: list[str] | tuple[str, ...] | None = None,
        exchange_market_keys: list[str] | None = None,
        exchange_max_outcomes_per_event: int,
        exchange_request_budget: int | None,
        minimum_initial_span_minutes: float,
        require_active_quotes: bool = True,
        filter_post_kickoff_ticks: bool = True,
        debug_mode: bool,
        result: OddspapiOddsAcquisitionResult,
        requested_bookmakers: set[str],
        fetch_executor: OddspapiExchangeHistoricalFetchExecutor | None = None,
        starts_at: datetime | None = None,
        as_of_moments: list[int] | None = None,
        attach_as_of: bool = False,
        force_significant_changes: bool = False,
        available_through_utc: datetime | None = None,
    ) -> OddspapiOddsAcquisitionResult:
        # A forced significant-change acquisition primes ``result.payload`` with
        # the complete /odds response before entering this historical lane. Keep
        # that payload as the base so bookmakers that are not requested from
        # /historical-odds (notably exchange bookmakers) are not lost.
        payload: dict | None = (
            result.payload if isinstance(result.payload, dict) else None
        )
        historical_missing = False

        # Safety net: /historical-odds cannot be parsed without cached mainLine
        # outcome ids captured earlier from /odds.
        cached_event_ids = self.mainline_cache_repository.event_ids_with_cache(
            [event_id]
        )
        if event_id not in cached_event_ids:
            logger.info(
                "🚫 Oddspapi live historical skipped: empty mainline cache "
                "fixture_id=%s event_id=%s",
                fixture_id,
                event_id,
            )
            result.bookies_requested = len(requested_bookmakers)
            result.bookmaker_slugs_requested = sorted(requested_bookmakers)
            result.payload = None
            return result

        as_of_targets = OddspapiHistoricalOddsAsOf.targets_from_start(
            starts_at,
            as_of_moments or [],
        )
        kickoff_utc = OddspapiHistoricalOddsAsOf.start_time_as_utc(starts_at)
        enable_significant_changes = (
            force_significant_changes
            or ODDSPAPI_PRE_START_SETTINGS.significant_change_enabled
        )
        min_change_magnitude_pct = (
            ODDSPAPI_PRE_START_SETTINGS.significant_change_min_magnitude_pct
        )
        min_history_hours = (
            ODDSPAPI_PRE_START_SETTINGS.significant_change_min_history_hours
        )
        flash_reversal_minutes = (
            ODDSPAPI_PRE_START_SETTINGS.significant_change_flash_reversal_minutes
        )
        min_price = ODDSPAPI_PRE_START_SETTINGS.significant_change_min_price
        current_cutoff_utc = kickoff_utc if filter_post_kickoff_ticks else None
        save_odds_responses = getattr(
            Config, "ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES", False
        )
        capture_raw = debug_mode and not save_odds_responses
        capture_exchange_raw = bool(
            getattr(
                Config,
                "ENABLE_ODDSPAPI_SAVE_EXCHANGE_HISTORICAL_RESPONSES",
                False,
            )
        )
        if regular:
            requested_bookmakers.update(regular)
            result.http_requests_attempted += 1
            getter = getattr(
                self.mainline_cache_repository,
                "get_mainline_outcome_ids_by_bookmaker",
                None,
            )
            cached_mainline_by_bookie = (
                getter(event_id) if callable(getter) else {}
            )
            # Pre-match reconciliation only (forced T-5 and recovery; true live
            # polling is not forced): the Historical Reference Line is
            # evaluated on the raw /historical-odds payload.
            reference_context = {}
            keys_getter = getattr(
                self.mainline_cache_repository,
                "get_current_market_keys_by_bookmaker",
                None,
            )
            if force_significant_changes and kickoff_utc is not None and callable(keys_getter):
                boundary = available_through_utc or datetime.now(timezone.utc)
                reference_context = dict(
                    kickoff_utc=kickoff_utc,
                    reference_boundary_utc=min(boundary, kickoff_utc),
                    current_market_keys_by_bookmaker=keys_getter(event_id),
                    reference_min_history_minutes=minimum_initial_span_minutes,
                    reference_placeholder_max_price=(
                        ODDSPAPI_PRE_START_SETTINGS.line_placeholder_max_price
                    ),
                )
            selection_context = HistoricalPayloadSelectionContext(
                source_sport_id=source_sport_id,
                market_mapping_index=market_mapping_index,
                source="oddspapi",
                allowed_market_keys=allowed_market_keys,
                allowed_market_groups=allowed_market_groups,
                allowed_market_periods=allowed_market_periods,
                mainline_outcome_ids_by_bookmaker=cached_mainline_by_bookie,
                mainline_fallback_bookmakers=mainline_fallback_bookmakers,
                use_mainline_cache=True,
                persist_main_line_only=persist_main_line_only,
                **reference_context,
            )
            historical_result = self._fetch(
                fixture_id,
                bookmakers=regular,
                endpoint=ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
                source_sport_id=source_sport_id,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                capture_raw_response=capture_raw,
                as_of_targets=as_of_targets,
                current_cutoff_utc=current_cutoff_utc,
                enable_significant_changes=enable_significant_changes,
                min_change_magnitude_pct=min_change_magnitude_pct,
                min_history_hours=min_history_hours,
                flash_reversal_minutes=flash_reversal_minutes,
                min_price=min_price,
                kickoff_utc=kickoff_utc,
                available_through_utc=available_through_utc,
                selection_context=selection_context,
            )
            self._record_selection_diagnostics(result, historical_result)
            self._save_historical_reference(event_id, fixture_id, source_sport_id, historical_result)
            historical_missing = historical_result.endpoint_missing
            if payload:
                if available_through_utc is not None:
                    # A caller-supplied boundary requests a true historical
                    # view. Replace matching regular players with their
                    # bounded values while retaining bookmakers that were not
                    # part of this historical request (notably exchanges).
                    payload = OddspapiHistoricalOddsEnricher.merge_bookmaker_odds(
                        payload,
                        historical_result.payload,
                    )
                else:
                    # Both endpoints can contain a current observation. Make
                    # the provider-time decision here, before the adapter and
                    # repository, so the final payload has one newest current
                    # value per matching player.
                    payload = OddspapiHistoricalOddsEnricher.merge_latest_current_odds(
                        payload,
                        historical_result.payload,
                    )
                    payload = OddspapiHistoricalOddsEnricher.merge_initial_prices(
                        payload,
                        historical_result.payload,
                    )
            else:
                # Normal live acquisition has no current /odds base, so the
                # historical response remains the complete payload in that lane.
                payload = historical_result.payload
            result.debug_raw_payload = historical_result.raw_payload
            result.debug_endpoint = ODDSPAPI_HISTORICAL_ODDS_ENDPOINT
            result.debug_bookmakers = list(regular)
            self._record_debug_response(
                result,
                historical_result,
                endpoint=ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
                bookmakers=list(regular),
            )
            self._record_as_of_quotes(result, historical_result)

        if exchange and enable_exchange_historical:
            cached_rows = self.mainline_cache_repository.get_exchange_mainline_selections(
                event_id,
                exchange,
                allowed_market_keys=exchange_market_keys,
            )
            selections = [
                ExchangeHistoricalSelection(
                    bookmaker_slug=str(row.get("bookmaker_slug") or "").strip().lower(),
                    source_market_id=str(row.get("source_market_id") or ""),
                    source_outcome_id=str(row.get("source_outcome_id") or ""),
                    canonical_market_key=str(row.get("canonical_market_key") or ""),
                )
                for row in cached_rows
                if str(row.get("bookmaker_slug") or "").strip()
                and str(row.get("source_outcome_id") or "").strip()
            ]
            selection_limit = self._selection_limit(
                exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
                exchange_request_budget=exchange_request_budget,
            )
            if selection_limit is not None and len(selections) > selection_limit:
                result.exchange_outcomes_skipped_budget = (
                    len(selections) - selection_limit
                )
                selections = selections[:selection_limit]
            result.exchange_outcomes_selected = len(selections)
            result.exchange_selection_diagnostics = {
                "from_mainline_cache": len(selections),
                "truncated": result.exchange_outcomes_skipped_budget,
            }
            logger.info(
                "Oddspapi live exchange historical plan fixture_id=%s "
                "event_id=%s selected=%s diagnostics=%s",
                fixture_id,
                event_id,
                result.exchange_outcomes_selected,
                result.exchange_selection_diagnostics,
            )
            payload = self._fetch_exchange_historical_selections(
                fixture_id,
                selections=selections,
                source_sport_id=source_sport_id,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                payload=payload,
                result=result,
                requested_bookmakers=requested_bookmakers,
                merge_full_bookmakers=True,
                fetch_executor=fetch_executor,
                capture_raw_response=capture_exchange_raw,
                as_of_targets=as_of_targets,
                current_cutoff_utc=current_cutoff_utc,
                enable_significant_changes=enable_significant_changes,
                min_change_magnitude_pct=min_change_magnitude_pct,
                min_history_hours=min_history_hours,
                flash_reversal_minutes=flash_reversal_minutes,
                min_price=min_price,
                kickoff_utc=kickoff_utc,
                available_through_utc=available_through_utc,
                select_latest_current=available_through_utc is None,
            )

        if attach_as_of and result.as_of_quotes:
            payload = OddspapiHistoricalOddsAsOf.attach_to_normalized_payload(
                payload,
                result.as_of_quotes,
            )

        result.bookies_requested = len(requested_bookmakers)
        result.bookmaker_slugs_requested = sorted(requested_bookmakers)
        result.payload = payload
        result.endpoint_missing = historical_missing and payload is None
        return result

    def _acquire_forced_significant_change(
        self,
        fixture_id: str,
        *,
        event_id: int,
        source_sport_id: str | int | None,
        enable_exchange_historical: bool,
        regular: list[str],
        exchange: list[str],
        market_mapping_index: MarketMappingIndex,
        allowed_market_keys: list[str] | None = None,
        allowed_market_groups: list[str] | None = None,
        allowed_market_periods: list[str] | None = None,
        persist_main_line_only: bool = False,
        mainline_fallback_bookmakers: list[str] | tuple[str, ...] | None = None,
        exchange_market_keys: list[str] | None,
        exchange_main_line_only: bool,
        exchange_include_player_props: bool,
        exchange_max_outcomes_per_event: int,
        exchange_request_budget: int | None,
        minimum_initial_span_minutes: float,
        require_active_quotes: bool,
        filter_post_kickoff_ticks: bool,
        debug_mode: bool,
        fetch_executor: OddspapiExchangeHistoricalFetchExecutor | None,
        starts_at: datetime,
        as_of_moments: list[int] | None,
        attach_as_of: bool,
        available_through_utc: datetime | None,
        capture_moment: int | None,
    ) -> OddspapiOddsAcquisitionResult:
        """Prime the mainline cache, then run historical significant as-of."""
        logger.info(
            "Oddspapi forced significant-change acquisition priming current odds "
            "fixture_id=%s event_id=%s",
            fixture_id,
            event_id,
        )
        result = OddspapiOddsAcquisitionResult()
        requested_bookmakers: set[str] = set()
        self._acquire_pre_start(
            fixture_id,
            event_id=event_id,
            source_sport_id=source_sport_id,
            minutes_until_start=None,
            enable_exchange_historical=False,
            regular=regular,
            exchange=exchange,
            market_mapping_index=market_mapping_index,
            allowed_market_keys=allowed_market_keys,
            allowed_market_groups=allowed_market_groups,
            allowed_market_periods=allowed_market_periods,
            persist_main_line_only=persist_main_line_only,
            mainline_fallback_bookmakers=mainline_fallback_bookmakers,
            exchange_market_keys=exchange_market_keys,
            exchange_main_line_only=exchange_main_line_only,
            exchange_include_player_props=exchange_include_player_props,
            exchange_historical_moments=[],
            exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
            exchange_request_budget=exchange_request_budget,
            minimum_initial_span_minutes=minimum_initial_span_minutes,
            # A forced strategy explicitly primes /odds. The endpoint may still
            # answer 404, but the request must not be suppressed by has_odds.
            current_odds_available=True,
            require_active_quotes=require_active_quotes,
            debug_mode=debug_mode,
            result=result,
            requested_bookmakers=requested_bookmakers,
            fetch_executor=fetch_executor,
            capture_moment=capture_moment,
        )
        return self._acquire_live(
            fixture_id,
            event_id=event_id,
            source_sport_id=source_sport_id,
            enable_exchange_historical=enable_exchange_historical,
            regular=regular,
            exchange=exchange,
            market_mapping_index=market_mapping_index,
            allowed_market_keys=allowed_market_keys,
            allowed_market_groups=allowed_market_groups,
            allowed_market_periods=allowed_market_periods,
            persist_main_line_only=persist_main_line_only,
            mainline_fallback_bookmakers=mainline_fallback_bookmakers,
            exchange_market_keys=exchange_market_keys,
            exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
            exchange_request_budget=exchange_request_budget,
            minimum_initial_span_minutes=minimum_initial_span_minutes,
            require_active_quotes=require_active_quotes,
            filter_post_kickoff_ticks=filter_post_kickoff_ticks,
            debug_mode=debug_mode,
            result=result,
            requested_bookmakers=requested_bookmakers,
            fetch_executor=fetch_executor,
            starts_at=starts_at,
            as_of_moments=as_of_moments,
            attach_as_of=attach_as_of,
            force_significant_changes=True,
            available_through_utc=available_through_utc,
        )

    def _acquire_pre_start(
        self,
        fixture_id: str,
        *,
        event_id: int,
        source_sport_id: str | int | None,
        minutes_until_start: int | float | None,
        enable_exchange_historical: bool,
        regular: list[str],
        exchange: list[str],
        market_mapping_index: MarketMappingIndex,
        allowed_market_keys: list[str] | None = None,
        allowed_market_groups: list[str] | None = None,
        allowed_market_periods: list[str] | None = None,
        persist_main_line_only: bool = False,
        mainline_fallback_bookmakers: list[str] | tuple[str, ...] | None = None,
        exchange_market_keys: list[str] | None,
        exchange_main_line_only: bool,
        exchange_include_player_props: bool,
        exchange_historical_moments: list[int],
        exchange_max_outcomes_per_event: int,
        exchange_request_budget: int | None,
        minimum_initial_span_minutes: float,
        current_odds_available: bool | None,
        require_active_quotes: bool = True,
        debug_mode: bool,
        result: OddspapiOddsAcquisitionResult,
        requested_bookmakers: set[str],
        fetch_executor: OddspapiExchangeHistoricalFetchExecutor | None = None,
        available_through_utc: datetime | None = None,
        starts_at: datetime | None = None,
        capture_moment: int | None = None,
    ) -> OddspapiOddsAcquisitionResult:
        combined = self._unique_bookmakers(regular, exchange)
        current_payload: dict | None = None
        current_missing = False

        save_odds_responses = getattr(
            Config, "ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES", False
        )
        capture_current_raw = debug_mode or save_odds_responses

        if combined and current_odds_available is not False:
            requested_bookmakers.update(combined)
            result.http_requests_attempted += 1
            current_result = self._fetch(
                fixture_id,
                bookmakers=combined,
                endpoint=ODDSPAPI_CURRENT_ODDS_ENDPOINT,
                source_sport_id=source_sport_id,
                capture_raw_response=capture_current_raw,
            )
            current_missing = current_result.endpoint_missing
            current_payload = current_result.payload
            result.debug_raw_payload = current_result.raw_payload
            result.debug_endpoint = ODDSPAPI_CURRENT_ODDS_ENDPOINT
            result.debug_bookmakers = list(combined)
            self._record_debug_response(
                result,
                current_result,
                endpoint=ODDSPAPI_CURRENT_ODDS_ENDPOINT,
                bookmakers=list(combined),
            )

        payload = current_payload
        if current_payload:
            mainline_outcomes = OddspapiMainlineOutcomeExtractor.extract(
                current_payload,
                exchange_bookmakers=exchange,
                require_active_quotes=require_active_quotes,
                market_mapping_index=market_mapping_index,
                source_sport_id=source_sport_id,
            )
            if mainline_outcomes:
                result.mainline_outcomes_cached = (
                    self.mainline_cache_repository.save_mainline_outcomes(
                        event_id,
                        fixture_id,
                        (
                            str(source_sport_id)
                            if source_sport_id is not None
                            else None
                        ),
                        mainline_outcomes,
                        minutes_until_start=capture_moment,
                    )
                )

        if (
            self._should_enrich_opening_odds(
                minutes_until_start,
                exchange_historical_moments,
            )
            and regular
            and current_payload
        ):
            requested_bookmakers.update(regular)
            result.http_requests_attempted += 1
            getter = getattr(
                self.mainline_cache_repository,
                "get_mainline_outcome_ids_by_bookmaker",
                None,
            )
            cached_mainline_by_bookie = (
                getter(event_id) if (persist_main_line_only and callable(getter)) else {}
            )
            selection_context = HistoricalPayloadSelectionContext(
                source_sport_id=source_sport_id,
                market_mapping_index=market_mapping_index,
                source="oddspapi",
                allowed_market_keys=allowed_market_keys,
                allowed_market_groups=allowed_market_groups,
                allowed_market_periods=allowed_market_periods,
                mainline_outcome_ids_by_bookmaker=cached_mainline_by_bookie,
                mainline_fallback_bookmakers=mainline_fallback_bookmakers,
                use_mainline_cache=persist_main_line_only,
                persist_main_line_only=persist_main_line_only,
            )
            historical_result = self._fetch(
                fixture_id,
                bookmakers=regular,
                endpoint=ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
                source_sport_id=source_sport_id,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                kickoff_utc=starts_at,
                available_through_utc=available_through_utc,
                selection_context=selection_context,
            )
            self._record_selection_diagnostics(result, historical_result)
            if historical_result.payload:
                if available_through_utc is None:
                    # Even the classic opening-enrichment request can return
                    # a current observation. Reconcile it before persistence;
                    # the historical payload remains an opening donor as well.
                    payload = OddspapiHistoricalOddsEnricher.merge_latest_current_odds(
                        current_payload,
                        historical_result.payload,
                    )
                payload = OddspapiHistoricalOddsEnricher.merge_initial_prices(
                    payload,
                    historical_result.payload,
                )

        should_fetch_exchange_history = (
            bool(exchange)
            and enable_exchange_historical
            and current_payload is not None
            and minutes_until_start in set(exchange_historical_moments or [])
        )
        if should_fetch_exchange_history:
            selection_result = OddspapiExchangeOutcomeSelector.select(
                current_payload,
                exchange_bookmakers=exchange,
                market_mapping_index=market_mapping_index,
                allowed_market_keys=exchange_market_keys,
                main_line_only=exchange_main_line_only,
                include_player_props=exchange_include_player_props,
                max_outcomes=self._selection_limit(
                    exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
                    exchange_request_budget=exchange_request_budget,
                ),
                require_active_quotes=require_active_quotes,
            )
            result.exchange_outcomes_selected = len(selection_result.selections)
            result.exchange_selection_diagnostics = {
                "skipped_unmapped_markets": (
                    selection_result.skipped_unmapped_markets
                ),
                "skipped_unmapped_outcomes": (
                    selection_result.skipped_unmapped_outcomes
                ),
                "skipped_market_key": selection_result.skipped_market_key,
                "skipped_non_main_line": (
                    selection_result.skipped_non_main_line
                ),
                "skipped_player_props": (
                    selection_result.skipped_player_props
                ),
                "truncated": selection_result.truncated,
            }
            result.exchange_outcomes_skipped_budget = selection_result.truncated
            logger.info(
                "Oddspapi exchange historical plan fixture_id=%s "
                "minutes_until_start=%s selected=%s diagnostics=%s",
                fixture_id,
                minutes_until_start,
                result.exchange_outcomes_selected,
                result.exchange_selection_diagnostics,
            )
            payload = self._fetch_exchange_historical_selections(
                fixture_id,
                selections=selection_result.selections,
                source_sport_id=source_sport_id,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                payload=payload,
                result=result,
                requested_bookmakers=requested_bookmakers,
                merge_full_bookmakers=False,
                fetch_executor=fetch_executor,
                capture_raw_response=bool(
                    getattr(
                        Config,
                        "ENABLE_ODDSPAPI_SAVE_EXCHANGE_HISTORICAL_RESPONSES",
                        False,
                    )
                ),
                kickoff_utc=starts_at,
                available_through_utc=available_through_utc,
            )

        result.bookies_requested = len(requested_bookmakers)
        result.bookmaker_slugs_requested = sorted(requested_bookmakers)
        result.payload = payload
        result.endpoint_missing = current_missing
        return result

    def acquire(
        self,
        fixture_id: str,
        *,
        event_id: int,
        source_sport_id: str | int | None,
        minutes_until_start: int | float | None,
        is_live: bool,
        enable_exchange_historical: bool = True,
        regular_bookmakers: list[str] | None,
        exchange_bookmakers: list[str] | None,
        market_mapping_index: MarketMappingIndex,
        allowed_market_keys: list[str] | None = None,
        allowed_market_groups: list[str] | None = None,
        allowed_market_periods: list[str] | None = None,
        persist_main_line_only: bool = False,
        mainline_fallback_bookmakers: list[str] | tuple[str, ...] | None = None,
        exchange_market_keys: list[str] | None,
        exchange_main_line_only: bool,
        exchange_include_player_props: bool,
        exchange_historical_moments: list[int],
        exchange_max_outcomes_per_event: int,
        exchange_request_budget: int | None,
        minimum_initial_span_minutes: float,
        current_odds_available: bool | None,
        require_active_quotes: bool = True,
        filter_post_kickoff_ticks: bool = True,
        debug_mode: bool = False,
        exchange_fetch_executor: OddspapiExchangeHistoricalFetchExecutor | None = None,
        starts_at: datetime | None = None,
        as_of_moments: list[int] | None = None,
        attach_as_of: bool = False,
        force_significant_changes: bool = False,
        available_through_utc: datetime | None = None,
    ) -> OddspapiOddsAcquisitionResult:
        regular = self._unique_bookmakers(regular_bookmakers)
        exchange = self._unique_bookmakers(exchange_bookmakers)
        self._validate_bookmaker_groups(regular, exchange)
        result = OddspapiOddsAcquisitionResult()
        requested_bookmakers: set[str] = set()

        if force_significant_changes and not is_live and starts_at is not None:
            return self._acquire_forced_significant_change(
                fixture_id,
                event_id=event_id,
                source_sport_id=source_sport_id,
                enable_exchange_historical=enable_exchange_historical,
                regular=regular,
                exchange=exchange,
                market_mapping_index=market_mapping_index,
                allowed_market_keys=allowed_market_keys,
                allowed_market_groups=allowed_market_groups,
                allowed_market_periods=allowed_market_periods,
                persist_main_line_only=persist_main_line_only,
                mainline_fallback_bookmakers=mainline_fallback_bookmakers,
                exchange_market_keys=exchange_market_keys,
                exchange_main_line_only=exchange_main_line_only,
                exchange_include_player_props=exchange_include_player_props,
                exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
                exchange_request_budget=exchange_request_budget,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                filter_post_kickoff_ticks=filter_post_kickoff_ticks,
                debug_mode=debug_mode,
                fetch_executor=exchange_fetch_executor,
                starts_at=starts_at,
                as_of_moments=as_of_moments,
                attach_as_of=attach_as_of,
                available_through_utc=available_through_utc,
                capture_moment=minutes_until_start,
            )

        if is_live:
            return self._acquire_live(
                fixture_id,
                event_id=event_id,
                source_sport_id=source_sport_id,
                enable_exchange_historical=enable_exchange_historical,
                regular=regular,
                exchange=exchange,
                market_mapping_index=market_mapping_index,
                allowed_market_keys=allowed_market_keys,
                allowed_market_groups=allowed_market_groups,
                allowed_market_periods=allowed_market_periods,
                persist_main_line_only=persist_main_line_only,
                mainline_fallback_bookmakers=mainline_fallback_bookmakers,
                exchange_market_keys=exchange_market_keys,
                exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
                exchange_request_budget=exchange_request_budget,
                minimum_initial_span_minutes=minimum_initial_span_minutes,
                require_active_quotes=require_active_quotes,
                filter_post_kickoff_ticks=filter_post_kickoff_ticks,
                debug_mode=debug_mode,
                result=result,
                requested_bookmakers=requested_bookmakers,
                fetch_executor=exchange_fetch_executor,
                starts_at=starts_at,
                as_of_moments=as_of_moments,
                attach_as_of=attach_as_of,
                force_significant_changes=force_significant_changes,
                available_through_utc=available_through_utc,
            )

        return self._acquire_pre_start(
            fixture_id,
            event_id=event_id,
            source_sport_id=source_sport_id,
            minutes_until_start=minutes_until_start,
            enable_exchange_historical=enable_exchange_historical,
            regular=regular,
            exchange=exchange,
            market_mapping_index=market_mapping_index,
            allowed_market_keys=allowed_market_keys,
            allowed_market_groups=allowed_market_groups,
            allowed_market_periods=allowed_market_periods,
            persist_main_line_only=persist_main_line_only,
            mainline_fallback_bookmakers=mainline_fallback_bookmakers,
            exchange_market_keys=exchange_market_keys,
            exchange_main_line_only=exchange_main_line_only,
            exchange_include_player_props=exchange_include_player_props,
            exchange_historical_moments=exchange_historical_moments,
            exchange_max_outcomes_per_event=exchange_max_outcomes_per_event,
            exchange_request_budget=exchange_request_budget,
            minimum_initial_span_minutes=minimum_initial_span_minutes,
            current_odds_available=current_odds_available,
            require_active_quotes=require_active_quotes,
            debug_mode=debug_mode,
            result=result,
            requested_bookmakers=requested_bookmakers,
            fetch_executor=exchange_fetch_executor,
            available_through_utc=available_through_utc,
            starts_at=starts_at,
            capture_moment=minutes_until_start,
        )
