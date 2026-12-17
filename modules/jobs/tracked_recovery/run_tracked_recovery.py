"""Recover played events of tracked competitions that are missing or have no result."""

import logging

from infrastructure.persistence.repositories import EventSourceMappingRepository, ResultRepository
from infrastructure.settings import discovery as settings
from infrastructure.settings.discipline import DisciplineSettings
from infrastructure.settings.job_execution import JobExecutionSettings
from modules.jobs.discipline_collection_job.post_results import build_post_results_collector
from modules.jobs.discovery.admitted_events import persist_admitted_events
from modules.jobs.discovery.discard_review import release_outdated_discards
from modules.jobs.discovery.season_events import iter_season_events
from modules.jobs.discovery.season_selection import select_seasons
from modules.jobs.discovery.tracked_tournaments import run_per_tournament
from modules.jobs.results_collection_job.batch_processor import collect_batch
from modules.sofascore import api_client
from shared.batching import chunks

logger = logging.getLogger(__name__)

JOB_NAME = "tracked_recovery"


def _insert_missing(client, batch, filters, counts):
    ids = [str(admission.raw_event["id"]) for admission in batch]
    stored = EventSourceMappingRepository.get_event_ids_by_sofascore_ids(ids)
    missing = [admission for admission in batch if str(admission.raw_event["id"]) not in stored]
    if not missing:
        return
    missing_ids = [admission.raw_event["id"] for admission in missing]
    logger.info("%s missing played events source_event_ids=%s", JOB_NAME, missing_ids)
    counts["discards_released"] += release_outdated_discards(client, missing_ids)
    written = persist_admitted_events(client, missing, policy=filters, discovery_source=JOB_NAME)
    counts.update(
        missing=len(missing), inserted=written.inserted, failed=written.failed,
        blocked_by_discard_memory=written.blocked_by_discard_memory,
    )


def _collect_missing_results(batch, on_results_committed, counts):
    """Use the results flow, which rereads each event and owns scores, deletions and evidence."""
    pending = ResultRepository.pending_for_sofascore_ids(
        [admission.raw_event["id"] for admission in batch]
    )
    if not pending:
        return
    collected = collect_batch(pending, JOB_NAME, on_results_committed=on_results_committed)
    counts.update(
        results_updated=collected["updated"], results_deferred=collected["deferred"],
        deleted=collected["deleted"], failed=collected["failed"],
    )


def run_tracked_recovery_job(pages: int | None = None, *, client=api_client) -> dict:
    """``pages`` overrides the configured page count for this run only."""
    policy = settings.TRACKED_RECOVERY
    pages = policy.pages if pages is None else pages
    on_results_committed = build_post_results_collector(
        origin=JOB_NAME, enabled=DisciplineSettings().after_midnight_results_enabled,
    )

    def process(tournament, counts):
        events = iter_season_events(
            client, tournament, select_seasons(client, tournament.unique_tournament_id), "last",
            pages=pages, filters=policy.filters, statuses={"finished"}, counts=counts,
        )
        for batch in chunks(events, JobExecutionSettings().event_read_batch_size):
            _insert_missing(client, batch, policy.filters, counts)
            _collect_missing_results(batch, on_results_committed, counts)

    return run_per_tournament(JOB_NAME, process)
