"""Lift discards that the provider has since contradicted, such as a rescheduled event."""

import logging

from infrastructure.persistence.repositories import EventRepository
from modules.sofascore.event_details import fetch_authoritative_event_response
from modules.sofascore.results_parser import parse_event_result
from shared.execution_context import check_execution_budget

logger = logging.getLogger(__name__)

PLAYABLE_STATUSES = frozenset({"not_started", "in_progress", "finished"})


def release_outdated_discards(client, source_event_ids) -> int:
    """Confirm each blocked ID on its own endpoint, because list feeds can show a stale status."""
    confirmed = []
    for source_id in sorted(EventRepository.discarded_source_ids("sofascore", source_event_ids)):
        check_execution_budget()
        response = fetch_authoritative_event_response(client, int(source_id))
        if response and parse_event_result(response).kind in PLAYABLE_STATUSES:
            confirmed.append(source_id)
    released = EventRepository.release_discards("sofascore", confirmed)
    if released:
        logger.info("Discard memory released: source=sofascore source_event_ids=%s", confirmed)
    return released
