"""Prepare and execute alert and pillar evaluation at pre-start key moments."""

from __future__ import annotations

from shared.execution_context import WorkDeferred, check_execution_budget

import logging

from infrastructure.persistence.repositories import (
    OddsTrajectoryLoadError,
    OddsTrajectoryPoint,
    OddsTrajectoryRepository,
)
from infrastructure.settings import Config
from modules.competition.tracked_competitions import is_tracked_competition, tracked_competition_ids
from modules.jobs.pre_start_check_job.alert_pipeline import (
    evaluate_and_dispatch_alerts_batch,
)
from modules.jobs.pre_start_check_job.event_candidate_builder import PreStartEventPlan
from modules.jobs.pre_start_check_job.oddsportal_worker import OddsPortalScrapeContext
from modules.jobs.pre_start_check_job.pillar_pipeline import (
    evaluate_and_calculate_pillars_batch,
)
from modules.jobs.pre_start_check_job.season_eligibility import meets_minimum_season_completion
from modules.pillars.context import EventContext, build_event_context
from modules.pillars.pillar_1_team_structure.competition_context_resolver import (
    resolve_p1_competition_context,
)
from modules.sofascore import api_client
from modules.sports.catalog import is_supported_sport_name
from shared.temporal import utc_now

logger = logging.getLogger(__name__)


def _refresh_tennis_event_information(candidate: dict) -> None:
    """Refresh a tennis event's stored row from its SofaScore page before evaluating it.

    The request is kept for that update (``update_event_information_from_response``); its
    snapshot is not read. A candidate that already fetched the page needs no request.
    """
    if candidate.get("metadata_snapshot") is not None:
        return
    if candidate.get("event_data", {}).get("sport") not in {"Tennis", "Tennis Doubles"}:
        return

    event_id = candidate["event_id"]
    source_id = candidate.get("sofascore_event_id")
    if source_id is None:
        logger.warning("No sofascore_event_id for event %s, skipping tennis event refresh", event_id)
        return
    try:
        api_client.get_event_results(
            source_id,
            update_time=False,
            return_snapshot=True,
            current_start_time=candidate.get("original_start_time"),
            minutes_until_start=candidate.get("minutes_until_start", 0),
        )
    except WorkDeferred:
        raise
    except Exception as exc:
        logger.warning("Failed to refresh tennis event %s: %s", event_id, exc)


def _load_trajectory_payloads(
    event_ids: set[int],
) -> dict[int, list[OddsTrajectoryPoint]]:
    """Load complete pillar histories while keeping persistence failures explicit."""
    try:
        trajectory_by_event_id = OddsTrajectoryRepository.get_pre_start_trajectory_map(
            event_ids=list(event_ids),
        )
    except OddsTrajectoryLoadError:
        logger.warning(
            "Pillar evaluation will continue without odds trajectory for "
            "%s event(s) after a persistence failure",
            len(event_ids),
        )
        return {}

    logger.info(
        "Loaded odds trajectory for %s/%s key-moment events",
        len(trajectory_by_event_id),
        len(event_ids),
    )
    return trajectory_by_event_id



def _build_evaluation_payloads(
    runtime,
    candidates: list[dict],
) -> list[EventContext]:
    """Build the eligible contexts shared by both pre-start pipelines."""
    # --- Phase 1: EventContext construction ---
    logger.info(
        "🧩 START EventContext construction "
        "(key_moment_events=%s)",
        len(candidates),
    )
    contexts: list[EventContext] = []
    evaluation_as_of = utc_now()
    skipped_unsupported_or_rescheduled = 0
    skipped_context_build = 0
    skipped_non_regular = 0
    skipped_early_season = 0

    season_progress = {}
    for candidate in candidates:
        check_execution_budget()
        event_id = candidate["event_id"]

        event_obj = runtime.event_repo.get_event_by_id(event_id)
        if (not event_obj or not is_supported_sport_name(event_obj.sport)
                or event_obj.id in runtime.recently_rescheduled):
            skipped_unsupported_or_rescheduled += 1
            continue
        if event_obj.round != "regular_season":
            skipped_non_regular += 1
            logger.info("🚫 Skipping event %s because round=%s", event_obj.id, event_obj.round)
            continue

        _refresh_tennis_event_information(candidate)
        event_context = build_event_context(
            event_obj=event_obj,
            minutes_until_start=candidate["minutes_until_start"],
            observations=candidate.get("observations"),
        )
        if event_context is None:
            skipped_context_build += 1
            logger.warning(
                "🚫 Skipping event %s because normalized EventContext could not be built",
                event_obj.id,
            )
            continue
        if Config.ENABLE_PRE_START_SEASON_COMPLETION_GATE:
            if event_context.competition.competitive_rules is None:
                event_context.competition = resolve_p1_competition_context(
                    event_context.to_identity(), event_context.competition,
                )
            if not meets_minimum_season_completion(event_context, evaluation_as_of, season_progress):
                skipped_early_season += 1
                continue
        contexts.append(event_context)

    logger.info(
        "🧩 END EventContext construction "
        "(contexts_built=%s skipped_unsupported_or_rescheduled=%s "
        "skipped_context_build=%s skipped_non_regular=%s skipped_early_season=%s)",
        len(contexts),
        skipped_unsupported_or_rescheduled,
        skipped_context_build,
        skipped_non_regular,
        skipped_early_season,
    )

    return contexts


def _select_pipeline_candidates(
    candidates: list[dict],
    key_moments: list[int],
    tracked_ids: set[int] | None,
) -> list[dict]:
    """Select key-moment candidates shared by alert and pillar pipelines."""
    selected = []
    skipped_count = 0
    for candidate in candidates:
        if candidate["minutes_until_start"] not in key_moments:
            continue
        if Config.FILTER_PIPELINES_BY_TRACKED_COMPETITIONS and not is_tracked_competition(
            candidate.get("event_data", {}).get("competition_id"), within=tracked_ids,
        ):
            skipped_count += 1
            continue
        selected.append(candidate)
    if skipped_count:
        logger.info(
            "🚫 Pipeline competition ID filter skipped %s/%s key-moment events",
            skipped_count,
            len(selected) + skipped_count,
        )
    return selected


def evaluate_pre_start_key_moments(
    runtime,
    event_plan: PreStartEventPlan,
    oddsportal_context: OddsPortalScrapeContext,
    *,
    debug_mode: bool = False,
    enable_alert_pipeline: bool | None = None,
    enable_pillar_pipeline: bool | None = None,
    enabled_pillars: dict[str, bool] | None = None,
    tracked_ids: set[int] | None = None,
) -> None:
    """Build shared evaluation payloads, then run enabled alert pipelines."""
    legacy_alerts_enabled = (
        Config.ENABLE_LEGACY_ALERT_PIPELINE
        if enable_alert_pipeline is None
        else enable_alert_pipeline
    )
    pillars_enabled = (
        Config.ENABLE_PILLAR_PIPELINE
        if enable_pillar_pipeline is None
        else enable_pillar_pipeline
    )

    if not (legacy_alerts_enabled or pillars_enabled):
        logger.debug("All pre-start evaluation pipelines are disabled")
        return

    key_moments = Config.PRE_START_ODDS_MOMENTS
    if tracked_ids is None and Config.FILTER_PIPELINES_BY_TRACKED_COMPETITIONS:
        tracked_ids = set(tracked_competition_ids())
    pipeline_candidates = _select_pipeline_candidates(
        event_plan.candidates,
        key_moments,
        tracked_ids,
    )
    if not pipeline_candidates:
        logger.debug(
            "No events eligible for alert or pillar evaluation at key moments"
        )
        return

    logger.info(
        "Evaluating %s events at key moments for alert and pillar pipelines",
        len(pipeline_candidates),
    )
    contexts = _build_evaluation_payloads(runtime, pipeline_candidates)
    del pipeline_candidates
    if not contexts:
        return

    if legacy_alerts_enabled:
        evaluate_and_dispatch_alerts_batch(
            contexts,
            key_moments,
            runtime.event_repo,
            op_event_states=oddsportal_context.event_states,
            op_event_ids=oddsportal_context.event_ids,
            debug_mode=debug_mode,
            tracked_ids=tracked_ids,
        )

    if pillars_enabled:
        pillar_contexts = contexts
        allowed_pillar_moments = Config.PILLAR_PIPELINE_EXECUTION_MOMENTS
        if allowed_pillar_moments:
            pillar_contexts = [
                context
                for context in contexts
                if getattr(context, "minutes_until_start", None) in allowed_pillar_moments
            ]
            skipped_moment_count = len(contexts) - len(pillar_contexts)
            if skipped_moment_count:
                logger.info(
                    "🚫 Pillar pipeline key-moment filter skipped %s/%s events (allowed moments: %s)",
                    skipped_moment_count,
                    len(contexts),
                    allowed_pillar_moments,
                )

        if pillar_contexts:
            del contexts
            validated_event_ids = {context.event_id for context in pillar_contexts}
            logger.info(
                "📈 Loading odds trajectory for %s validated pillar event(s)",
                len(validated_event_ids),
            )
            trajectory_payloads = _load_trajectory_payloads(
                validated_event_ids,
            )
            # The loaded rows are the exact snapshot set evaluated by the pillars.
            # Capture the boundary after loading so writes completed during the
            # query are not accidentally cut off at the nominal key moment.
            evaluate_and_calculate_pillars_batch(
                events_for_pillars=pillar_contexts,
                debug_mode=debug_mode,
                enabled_pillars=enabled_pillars,
                trajectories_by_event_id=trajectory_payloads,
                tracked_ids=tracked_ids,
            )


__all__ = [
    "evaluate_pre_start_key_moments",
]
