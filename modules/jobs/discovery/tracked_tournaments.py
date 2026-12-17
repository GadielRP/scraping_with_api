"""Provider tournaments behind the tracked competitions, visited one at a time."""

from __future__ import annotations

import logging
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import dataclass

from infrastructure.runtime.resource_budget import check_maintenance_capacity
from modules.competition.tracked_competitions import TRACKED_COMPETITION_IDENTITIES
from shared.execution_context import WorkDeferred, check_execution_budget

from .filters import SourceCompetitionIds

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class TrackedTournament:
    """One provider tournament and the tracked competitions that share its feeds."""

    unique_tournament_id: int
    scope: frozenset[SourceCompetitionIds]


def tracked_tournaments() -> list[TrackedTournament]:
    scopes = defaultdict(set)
    for identity in TRACKED_COMPETITION_IDENTITIES:
        if identity.source == "sofascore":
            scopes[identity.source_unique_tournament_id].add(
                SourceCompetitionIds(identity.source_tournament_id, identity.source_unique_tournament_id)
            )
    return [TrackedTournament(unique_id, frozenset(scope)) for unique_id, scope in sorted(scopes.items())]


def run_per_tournament(job_name: str, process: Callable[[TrackedTournament, Counter], None]) -> dict:
    """Run ``process`` for every tournament; one failure leaves only that tournament incomplete.

    Committed batches are kept. Later runs read the same pages again, so no progress is stored.
    """
    totals = Counter()
    incomplete = []
    for tournament in tracked_tournaments():
        check_execution_budget()
        check_maintenance_capacity()
        counts = Counter()
        failed = False
        try:
            process(tournament, counts)
        except WorkDeferred:
            raise
        except Exception:
            failed = True
            logger.exception("%s incomplete unique_tournament_id=%s", job_name, tournament.unique_tournament_id)
        if failed or counts["failed"]:
            incomplete.append(tournament.unique_tournament_id)
        totals.update(counts)
        logger.info("%s unique_tournament_id=%s counts=%s", job_name, tournament.unique_tournament_id, dict(counts))
    log = logger.warning if incomplete else logger.info
    log("%s summary counts=%s incomplete_tournaments=%s", job_name, dict(totals), incomplete)
    return {**totals, "incomplete_tournaments": incomplete}
