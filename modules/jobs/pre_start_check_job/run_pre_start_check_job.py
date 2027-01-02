"""Top-level orchestration for the pre-start check job."""

from __future__ import annotations

import logging

from infrastructure.settings import Config
from infrastructure.runtime.view_refresh_exclusion import view_refresh_exclusion
from shared.execution_context import check_execution_budget, WorkDeferred
from shared.runtime_observability import observe_operation
from modules.standings.calculator import (
    standings_calculator,
)
from modules.jobs.pre_start_check_job.event_candidate_builder import (
    PreStartEventPlan,
    build_pre_start_event_candidates,
)
from modules.jobs.pre_start_check_job.in_game_checks import run_in_game_checks
from modules.jobs.pre_start_check_job.intraday_result_freshness import (
    process_intraday_result_freshness,
)
from modules.jobs.pre_start_check_job.key_moment_evaluation import (
    evaluate_pre_start_key_moments,
)
from modules.jobs.pre_start_check_job.moment_policy import regular_pre_start_moments
from modules.jobs.pre_start_check_job.odds_source_state import (
    PreStartOddsSourceStates,
    load_pre_start_odds_source_states,
)
from modules.jobs.pre_start_check_job.oddsportal_worker import (
    OddsPortalScrapeContext,
    start_oddsportal_scrape_for_events,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.constants import (
    RESTRICTED_CAPTURE_MINUTE,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.odds_phase import (
    run_oddspapi_pre_start_odds,
)
from modules.jobs.pre_start_check_job.providers.sofascore.odds_phase import (
    run_sofascore_pre_start_odds,
)
from modules.jobs.pre_start_check_job.providers.sofascore.tennis_observations import (
    attach_stored_observations,
    persist_snapshot_observations,
)
from modules.jobs.pre_start_check_job.timestamp_corrections import (
    check_recently_started_events_for_timestamp_corrections,
)
from modules.jobs.pre_start_check_job.timing import (
    minutes_since_start,
    minutes_until_start,
)
from modules.competition.tracked_competitions import tracked_competition_ids
from modules.sofascore import api_client
from shared.temporal import now_in_timezone

logger = logging.getLogger(__name__)


def _tracked_competition_ids() -> list[int] | None:
    if not Config.TRACKED_COMPETITIONS_ONLY:
        return None

    competition_ids = list(tracked_competition_ids())
    logger.info(
        "Pre-start check restricted to %s tracked competitions",
        len(competition_ids),
    )
    return competition_ids


def _split_recently_started_events(
    events: list[dict],
) -> tuple[list[dict], list[dict]]:
    timestamp_candidates: list[dict] = []
    result_freshness_candidates: list[dict] = []

    for event_data in events:
        try:
            minutes_ago = abs(minutes_since_start(event_data["starts_at"]))
        except Exception:
            logger.warning(
                "Could not compute minutes_ago for started event %s",
                event_data.get("id"),
            )
            continue

        target = (
            timestamp_candidates
            if minutes_ago <= 60
            else result_freshness_candidates
        )
        target.append(event_data)

    logger.info(
        "Started event split: timestamp_candidates=%s result_freshness_candidates=%s",
        len(timestamp_candidates),
        len(result_freshness_candidates),
    )
    return timestamp_candidates, result_freshness_candidates


def _maintain_recently_started_events(
    runtime,
    active_tracked_competition_ids: list[int] | None,
) -> None:
    """Maintain already-started events after critical upcoming-event work."""
    started_events = runtime.event_repo.get_events_started_recently(
        window_minutes=Config.INTRADAY_RESULT_FRESHNESS_WINDOW_MINUTES,
        competition_ids=active_tracked_competition_ids,
    )
    logger.info(
        "Found %s started events without results within the last %s minutes",
        len(started_events),
        Config.INTRADAY_RESULT_FRESHNESS_WINDOW_MINUTES,
    )
    timestamp_candidates, result_freshness_candidates = (
        _split_recently_started_events(started_events)
    )

    tracked_ids = active_tracked_competition_ids
    if tracked_ids is None and (Config.TIMESTAMP_CORRECTIONS_TRACKED_COMPETITIONS_ONLY
                                or Config.INTRADAY_RESULT_FRESHNESS_TRACKED_COMPETITIONS_ONLY):
        tracked_ids = set(tracked_competition_ids())

    if Config.TIMESTAMP_CORRECTIONS_TRACKED_COMPETITIONS_ONLY:
        include_all_tennis = getattr(
            Config, "TIMESTAMP_CORRECTIONS_INCLUDE_ALL_TENNIS", True
        )
        timestamp_candidates = [
            event
            for event in timestamp_candidates
            if event.get("competition_id") in tracked_ids
            or (
                include_all_tennis
                and (
                    event.get("sport")
                    or (event.get("event_data") or {}).get("sport")
                )
                in ["Tennis", "Tennis Doubles"]
            )
        ]

    logger.info(
        "⏱️ Starting recently-started timestamp corrections (%s candidates)",
        len(timestamp_candidates),
    )
    corrected_event_ids = check_recently_started_events_for_timestamp_corrections(
        timestamp_candidates
    )
    if corrected_event_ids:
        logger.info(
            "Corrected %s recently-started event timestamps",
            len(corrected_event_ids),
        )

    if Config.INTRADAY_RESULT_FRESHNESS_TRACKED_COMPETITIONS_ONLY:
        result_freshness_candidates = [
            event
            for event in result_freshness_candidates
            if event.get("competition_id") in tracked_ids
        ]

    logger.info(
        "🔄 Starting intraday result freshness (%s candidates)",
        len(result_freshness_candidates),
    )
    freshness_stats = process_intraday_result_freshness(
        result_freshness_candidates
    )
    logger.info("🔄✅ Intraday result freshness completed: %s", freshness_stats)


def _ingest_provider_odds(
    event_plan: PreStartEventPlan,
    source_states: PreStartOddsSourceStates,
    *,
    debug_mode: bool,
    tracked_competition_ids: set[int] | None = None,
    cooldown=None,
) -> None:
    """Execute independent provider phases using the same candidate plan."""
    active_count = sum(
        1 for c in event_plan.candidates if c.get("should_extract_odds")
    )
    logger.info(
        "💰 Starting provider odds ingestion (%s candidates)",
        active_count,
    )
    for phase, restrict_to_tracked in (
        (
            run_sofascore_pre_start_odds,
            Config.ODDS_EXTRACTION_SOFASCORE_TRACKED_COMPETITIONS_ONLY,
        ),
        (
            run_oddspapi_pre_start_odds,
            Config.ODDS_EXTRACTION_ODDSPAPI_TRACKED_COMPETITIONS_ONLY,
        ),
    ):
        check_execution_budget()
        phase_name = getattr(phase, "__name__", repr(phase))
        try:
            options = {'cooldown': cooldown} if phase is run_sofascore_pre_start_odds else {}
            with observe_operation(f'pre-start:{phase_name}'):
                phase(
                    event_plan.candidates,
                    source_states,
                    debug_mode=debug_mode,
                    tracked_competition_ids=(
                        tracked_competition_ids if restrict_to_tracked else None
                    ),
                    **options,
                )
        except WorkDeferred:
            raise
        except Exception:
            logger.exception("%s odds ingestion failed", phase_name)


def _load_upcoming_events(runtime, tracked_competition_ids) -> list[dict]:
    logger.info(
        "📋 Starting upcoming-event load (window=%s minutes)",
        Config.PRE_START_WINDOW_MINUTES,
    )
    upcoming_events = runtime.event_repo.get_events_starting_soon(
        Config.PRE_START_WINDOW_MINUTES,
        competition_ids=tracked_competition_ids,
    )
    logger.info(
        "Found %s events starting within %s minutes",
        len(upcoming_events),
        Config.PRE_START_WINDOW_MINUTES,
    )
    return upcoming_events


def _count_key_moment_events(
    upcoming_events: list[dict],
    timings: dict[int, int],
    key_moments,
) -> int:
    return sum(
        1
        for event in upcoming_events
        if timings.get(event["id"]) in key_moments
    )


def run_pre_start_odds_moments(
    runtime,
    upcoming_events: list[dict],
    timings: dict[int, int],
    *,
    key_moments,
    oddsportal_context: OddsPortalScrapeContext,
    debug_mode: bool = False,
    timestamp_correction_enabled: bool | None = None,
    evaluate_key_moments: bool = True,
    tracked_ids: set[int] | None = None,
) -> PreStartEventPlan:
    """Run candidate selection and provider ingestion, optionally evaluating downstream flows."""
    source_states = load_pre_start_odds_source_states(upcoming_events)

    global_ts_correction = (
        Config.ENABLE_TIMESTAMP_CORRECTION
        if timestamp_correction_enabled is None
        else timestamp_correction_enabled
    )

    restrict_timestamp_corrections = (
        global_ts_correction
        and Config.TIMESTAMP_CORRECTIONS_TRACKED_COMPETITIONS_ONLY
    )
    restrict_general_odds_extraction = (
        Config.ODDS_EXTRACTION_GENERAL_TRACKED_COMPETITIONS_ONLY
    )
    if tracked_ids is None:
        tracked_ids = set(tracked_competition_ids())
    include_all_tennis = getattr(
        Config, "TIMESTAMP_CORRECTIONS_INCLUDE_ALL_TENNIS", True
    )

    if restrict_timestamp_corrections:
        def _is_ts_candidate(e: dict) -> bool:
            if e.get("competition_id") in tracked_ids:
                return True
            if include_all_tennis:
                sport = e.get("sport") or (e.get("event_data") or {}).get("sport")
                if sport in ["Tennis", "Tennis Doubles"] and timings.get(e.get("id")) == 5:
                    return True
            return False

        ts_events = []
        no_ts_events = []
        for e in upcoming_events:
            if _is_ts_candidate(e):
                ts_events.append(e)
            else:
                no_ts_events.append(e)
    else:
        ts_events = upcoming_events
        no_ts_events = []

    general_odds_extraction_competition_ids = (
        tracked_ids if restrict_general_odds_extraction else None
    )

    if ts_events:
        logger.info(
            "⏱️ [TRACKED] START candidate build & timestamp verification (%s events)",
            len(ts_events),
        )
    event_plan = build_pre_start_event_candidates(
        runtime,
        ts_events,
        timings,
        source_states,
        key_moments=key_moments,
        timestamp_correction_enabled=global_ts_correction,
        fetch_alert_metadata=evaluate_key_moments,
        general_odds_extraction_competition_ids=general_odds_extraction_competition_ids,
    )
    if ts_events:
        logger.info(
            "⏱️ [TRACKED] END candidate build & timestamp verification (%s candidates)",
            len(event_plan.candidates),
        )

    if no_ts_events:
        logger.info(
            "🚫 [UNTRACKED] START candidate build (%s events, timestamp corrections bypassed)",
            len(no_ts_events),
        )
        plan_no_ts = build_pre_start_event_candidates(
            runtime,
            no_ts_events,
            timings,
            source_states,
            key_moments=key_moments,
            timestamp_correction_enabled=False,
            fetch_alert_metadata=False,
            general_odds_extraction_competition_ids=general_odds_extraction_competition_ids,
        )
        logger.info(
            "🚫 [UNTRACKED] END candidate build (%s candidates)",
            len(plan_no_ts.candidates),
        )
        event_plan.candidates.extend(plan_no_ts.candidates)
        event_plan.by_event_id.update(plan_no_ts.by_event_id)
        del plan_no_ts

    del ts_events, no_ts_events
    attach_stored_observations(event_plan.candidates)
    persist_snapshot_observations(event_plan.candidates)
    _ingest_provider_odds(
        event_plan,
        source_states,
        debug_mode=debug_mode,
        tracked_competition_ids=tracked_ids,
        cooldown=runtime.missing_odds,
    )
    del source_states
    logger.info(
        "Provider odds ingestion completed for %s candidates",
        sum(
            1
            for candidate in event_plan.candidates
            if candidate.get("should_extract_odds")
        ),
    )
    # These synchronous phases commit their quotes before returning. Alert
    # evaluation reads only the DB; its OddsPortal barrier waits for the async
    # worker's post-persistence completion signal.
    if evaluate_key_moments:
        try:
            evaluate_pre_start_key_moments(
                runtime,
                event_plan,
                oddsportal_context,
                debug_mode=debug_mode,
                tracked_ids=tracked_ids,
            )
        finally:
            # Only events with the same kickoff share a cached table; no later run asks for it again.
            standings_calculator.clear_cache()
    return event_plan


def _capture_oddspapi_outside_shared_moments(
    runtime,
    upcoming_events: list[dict],
    timings: dict[int, int],
    *,
    debug_mode: bool = False,
    tracked_ids: set[int] | None = None,
) -> None:
    """TEMPORARY: run only OddsPapi when its capture minute is not a shared moment.

    SofaScore odds, alerts, pillars and trajectory checkpoints keep the shared
    moments. Inactive once RESTRICTED_CAPTURE_MINUTE is back to 5.
    """
    if (
        not Config.ENABLE_ODDSPAPI_PRE_START_ODDS
        or RESTRICTED_CAPTURE_MINUTE in Config.PRE_START_ODDS_MOMENTS
    ):
        return
    events = [
        event for event in upcoming_events
        if timings.get(event["id"]) == RESTRICTED_CAPTURE_MINUTE
    ]
    if events and Config.ODDS_EXTRACTION_ODDSPAPI_TRACKED_COMPETITIONS_ONLY:
        if tracked_ids is None:
            tracked_ids = set(tracked_competition_ids())
        events = [event for event in events if event.get("competition_id") in tracked_ids]
    if not events:
        return
    try:
        source_states = load_pre_start_odds_source_states(events)
        event_plan = build_pre_start_event_candidates(
            runtime,
            events,
            timings,
            source_states,
            key_moments=(RESTRICTED_CAPTURE_MINUTE,),
            fetch_alert_metadata=False,
        )
        run_oddspapi_pre_start_odds(
            event_plan.candidates, source_states, debug_mode=debug_mode
        )
    except WorkDeferred:
        raise
    except Exception:
        logger.exception("Oddspapi capture at T-%s failed", RESTRICTED_CAPTURE_MINUTE)


@view_refresh_exclusion.pre_start()
def run_pre_start_check_job(runtime, global_debug_mode: bool = False, scheduled_at=None) -> None:
    """Capture upcoming events first; spend only remaining budget on intraday work.

    ``scheduled_at`` is the slot this run belongs to. Key moments are measured
    from it, so a run that starts late (for example after waiting for a view
    refresh) still serves the events of its slot."""
    logger.info(
        "🚀 PRE-START CHECK EXECUTED at %s",
        now_in_timezone(Config.TIMEZONE).strftime("%H:%M:%S %Z"),
    )
    previous_evidence_mode = getattr(
        api_client,
        "challenge_evidence_enabled",
        None,
    )
    api_client.set_challenge_evidence_enabled(global_debug_mode)
    logger.info(
        "SofaScore challenge evidence capture %s for pre-start check",
        "enabled" if global_debug_mode else "disabled",
    )

    try:
        tracked_competition_ids = _tracked_competition_ids()
        upcoming_events = _load_upcoming_events(
            runtime,
            tracked_competition_ids,
        )
        runtime.recently_rescheduled.cleanup()
        upcoming_events = [event for event in upcoming_events if event['id'] not in runtime.recently_rescheduled]
        timings = {
            event["id"]: minutes_until_start(event["starts_at"], now=scheduled_at)
            for event in upcoming_events
        }

        logger.info(
            "🌐 Starting OddsPortal scrape selection",
            extra={"oddsportal": True},
        )
        oddsportal_context: OddsPortalScrapeContext = (
            start_oddsportal_scrape_for_events(
                runtime,
                upcoming_events,
                timings,
                debug_mode=global_debug_mode,
            )
        )

        key_moments = regular_pre_start_moments()
        key_moment_count = _count_key_moment_events(
            upcoming_events,
            timings,
            key_moments,
        )
        logger.info(
            "🎯 Starting key-moment candidate build: %s/%s upcoming events "
            "at key minutes_until_start %s",
            key_moment_count,
            len(upcoming_events),
            key_moments,
        )

        tracked_ids = set(tracked_competition_ids) if tracked_competition_ids is not None else None
        # Before the shared moments: waiting for them could miss the provider's window.
        _capture_oddspapi_outside_shared_moments(
            runtime,
            upcoming_events,
            timings,
            debug_mode=global_debug_mode,
            tracked_ids=tracked_ids,
        )
        run_pre_start_odds_moments(
            runtime,
            upcoming_events,
            timings,
            key_moments=key_moments,
            oddsportal_context=oddsportal_context,
            debug_mode=global_debug_mode,
            tracked_ids=tracked_ids,
        )
        del upcoming_events, timings, oddsportal_context
        check_execution_budget()
        with observe_operation('pre-start:intraday'):
            _maintain_recently_started_events(runtime, tracked_competition_ids)
        check_execution_budget()
        with observe_operation('pre-start:in-game'):
            run_in_game_checks()
        logger.info("🛎️ Pre-start check phases completed")
    except WorkDeferred:
        raise
    except Exception:
        logger.exception("Pre-start check job failed")
        raise
    finally:
        if previous_evidence_mode is not None:
            api_client.set_challenge_evidence_enabled(previous_evidence_mode)


__all__ = ["run_pre_start_check_job", "run_pre_start_odds_moments"]
