"""Recover Oddspapi pre-match odds for fixtures with a recorded result."""

from __future__ import annotations

import logging
from itertools import groupby

from sqlalchemy import and_, or_
from infrastructure.persistence.database import db_manager
from infrastructure.persistence.models import Event, EventSourceMapping, OddspapiMainlineOutcomeCache, Result
from infrastructure.persistence.repositories import MarketMappingRepository
from infrastructure.persistence.repositories.event_repository import EventRepository
from infrastructure.runtime.resource_budget import check_maintenance_capacity
from infrastructure.settings import Config
from modules.competition.tracked_competitions import tracked_competition_ids
from modules.jobs.pre_start_check_job.providers.oddspapi.event_selector import OddspapiPreStartCandidate
from modules.jobs.pre_start_check_job.providers.oddspapi.odds_batch_processor import OddspapiPreStartOddsBatchProcessor
from modules.jobs.pre_start_check_job.providers.oddspapi.settings import ODDSPAPI_PRE_START_SETTINGS
from shared.execution_context import WorkDeferred, check_execution_budget
from shared.temporal import local_day_bounds_utc

logger = logging.getLogger(__name__)


def recover_prematch_odds_for_finished_fixtures(target_date, critical_pending=None):
    recovery_start = Config.ODDSPAPI_HISTORY_RECOVERY_FROM_UTC
    if recovery_start is None:
        raise ValueError("Set ODDSPAPI_HISTORY_RECOVERY_FROM_UTC before recovering OddsPapi odds")
    day_start, day_end = local_day_bounds_utc(target_date, Config.TIMEZONE)
    mapping, cache = EventSourceMapping, OddspapiMainlineOutcomeCache
    with db_manager.get_session() as session:
        rows = (
            session.query(Event.id, mapping.source_event_id, Event.starts_at, mapping.source_sport_id, cache.bookmaker_slug)
            .select_from(Event)
            .join(Result, Result.event_id == Event.id)
            .join(mapping, and_(mapping.event_id == Event.id, mapping.source == "oddspapi"))
            .outerjoin(cache, and_(cache.event_id == Event.id, cache.fixture_id == mapping.source_event_id,
                                  cache.captured_at < Event.starts_at))
            .filter(Event.starts_at >= recovery_start, Event.starts_at < day_end,
                    or_(Event.starts_at >= day_start,
                        and_(Result.finished_at >= day_start, Result.finished_at < day_end)),
                    Event.competition_id.in_(tracked_competition_ids()))
            .distinct().order_by(Event.id, mapping.source_event_id).all()
        )
    recover_prematch_odds(rows, critical_pending)


def _debug_folder_fields(event_id):
    """Event fields the pre-start job gives its candidates, so debug responses land in the event folder."""
    event = EventRepository.get_event_by_id(event_id)
    try:
        data = EventRepository._build_event_data_with_legacy_fallback(event) if event else {}
    except ValueError:
        data = {}
    return dict(home_participant=data.get("home_team"), away_participant=data.get("away_team"),
                sport=data.get("sport"), competition_slug=data.get("competition_slug"))


def recover_prematch_odds(rows, critical_pending=None, *, debug_mode=False):
    """Replace pre-match odds with /historical-odds up to kickoff for rows of
    (event_id, fixture_id, starts_at, source_sport_id, bookmaker_slug) ordered by event and fixture.

    ``debug_mode`` lets the batch processor save the raw responses it retains."""
    if not rows:
        return
    regular = Config.ODDSPAPI_PRE_START_BOOKMAKERS or Config.ODDSPAPI_DEFAULT_BOOKMAKERS
    exchange = (Config.ODDSPAPI_PRE_START_EXCHANGE_BOOKMAKERS
                if Config.ENABLE_ODDSPAPI_EXCHANGE_HISTORICAL_REQUESTS else ())
    policy = ODDSPAPI_PRE_START_SETTINGS
    mappings = MarketMappingRepository.build_index(source="oddspapi", enabled_only=True)
    processor = OddspapiPreStartOddsBatchProcessor()
    remaining = policy.exchange_max_requests_per_run or None
    for (event_id, fixture_id, kickoff, sport), group in groupby(rows, key=lambda row: row[:4]):
        check_execution_budget()
        check_maintenance_capacity()
        if critical_pending is not None and critical_pending():
            raise WorkDeferred("OddsPapi history recovery is yielding to pre-start")
        cached = {row.bookmaker_slug for row in group}
        books = [slug for slug in regular or () if slug.lower() in cached]
        exchanges = [slug for slug in exchange or () if slug.lower() in cached]
        if not books and not exchanges:
            logger.info("OddsPapi history skipped fixture=%s reason=no_cache", fixture_id)
            continue
        summary = processor.process(
            [OddspapiPreStartCandidate(event_id, fixture_id, 0, source_sport_id=sport, starts_at=kickoff,
                                       **(_debug_folder_fields(event_id) if debug_mode else {}))],
            bookmakers=books, exchange_bookmakers=exchanges, market_mapping_index=mappings,
            exchange_market_keys=policy.exchange_market_keys,
            exchange_max_outcomes_per_event=policy.exchange_max_outcomes_per_event,
            exchange_max_requests_per_run=remaining or 0,
            enable_exchange_historical=remaining != 0,
            persist_main_line_only=True, require_active_quotes=policy.require_active_quotes,
            available_through_utc=kickoff, recovery=True, debug_mode=debug_mode,
        )
        if remaining is not None:
            remaining -= summary.exchange_historical_requests_attempted
        if any(result.skip_reason == "oddspapi_quota_exhausted" for result in summary.results):
            return
