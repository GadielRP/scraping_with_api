"""Stream admitted events from the paginated season feeds, without persistence."""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable, Iterator
from typing import Literal

from infrastructure.network.json_document import document_entries
from infrastructure.settings.discovery import DiscoveryFilters
from modules.sofascore.exceptions import SofaScoreNotFoundException
from modules.sofascore.results_parser import parse_event_result

from .filters import SofascoreEventAdmission, admit_sofascore_event
from .tracked_tournaments import TrackedTournament


def _season_pages(client, unique_tournament_id, season_id, direction, pages) -> Iterator[dict]:
    """Up to ``pages`` pages. Only a 404 or ``hasNextPage`` ends a feed early; other errors propagate."""
    for page in range(pages):
        controls = {"hasNextPage": False}
        try:
            with client.open_season_events(unique_tournament_id, season_id, direction, page) as document:
                yield from document_entries(document, "events", controls=controls)
        except SofaScoreNotFoundException:
            return
        if not controls["hasNextPage"]:
            return


def iter_season_events(
    client, tournament: TrackedTournament, season_ids: Iterable[int], direction: Literal["next", "last"],
    *, pages: int, filters: DiscoveryFilters, statuses: Collection[str], counts: Counter,
) -> Iterator[SofascoreEventAdmission]:
    """Yield tracked events whose provider status is one of ``statuses``; count the rest by reason."""
    for season_id in season_ids:
        for raw in _season_pages(client, tournament.unique_tournament_id, season_id, direction, pages):
            counts["received"] += 1
            admission = admit_sofascore_event(raw, tournament.scope, policy=filters)
            if admission.rejection_reason:
                counts[f"filtered_{admission.rejection_reason}"] += 1
                continue
            status = parse_event_result({"event": raw}).kind
            if status not in statuses:
                counts[f"skipped_{status}"] += 1
                continue
            yield admission
