"""Discover the nearest upcoming events of tracked competitions from their season feeds."""

from infrastructure.settings import discovery as settings
from infrastructure.settings.job_execution import JobExecutionSettings
from modules.jobs.discovery.admitted_events import persist_admitted_events
from modules.jobs.discovery.discard_review import release_outdated_discards
from modules.jobs.discovery.season_events import iter_season_events
from modules.jobs.discovery.season_selection import select_seasons
from modules.jobs.discovery.tracked_tournaments import run_per_tournament
from modules.sofascore import api_client
from shared.batching import chunks

JOB_NAME = "tracked_discovery"
UPCOMING_STATUSES = frozenset({"not_started", "in_progress"})


def run_tracked_discovery_job(pages: int | None = None, *, client=api_client) -> dict:
    """``pages`` overrides the configured page count for this run only."""
    policy = settings.TRACKED_DISCOVERY
    pages = policy.pages if pages is None else pages

    def process(tournament, counts):
        events = iter_season_events(
            client, tournament, select_seasons(client, tournament.unique_tournament_id), "next",
            pages=pages, filters=policy.filters, statuses=UPCOMING_STATUSES, counts=counts,
        )
        for batch in chunks(events, JobExecutionSettings().event_read_batch_size):
            counts["discards_released"] += release_outdated_discards(
                client, [admission.raw_event["id"] for admission in batch],
            )
            written = persist_admitted_events(
                client, batch, policy=policy.filters, discovery_source=JOB_NAME,
            )
            counts.update(
                inserted=written.inserted, updated=written.updated, failed=written.failed,
                blocked_by_discard_memory=written.blocked_by_discard_memory,
                filtered_before_write=written.filtered,
            )

    return run_per_tournament(JOB_NAME, process)
