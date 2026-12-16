"""Synchronize edition draws after event persistence, outside standings calculations."""

import logging
from collections import Counter
from collections.abc import Callable

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.repositories.season_group_repository import GroupEdition, read_group_editions
from modules.competition.competition_group_memberships import validate_season_groups
from modules.competition.competition_profiles import COMPETITION_PROFILES, HISTORICAL_PROFILES, get_competition_profile
from modules.competition.rule_terms import GroupingMethod
from modules.sofascore.standings import extract_season_groups
from shared.execution_context import WorkDeferred

logger = logging.getLogger(__name__)

GROUP_COMPETITIONS = {
    (identity.source_unique_tournament_id, identity.source_tournament_id): identity
    for identity, profile in (*COMPETITION_PROFILES.items(), *((key[0], p) for key, p in HISTORICAL_PROFILES.items()))
    if identity.source == "sofascore" and profile.grouping_method == GroupingMethod.SEASON_GROUPS
}


def _publish_draw(edition: GroupEdition, tables: list[dict], *, apply: bool, replace: bool) -> None:
    groups = extract_season_groups(tables, edition.identity, edition.year)
    external = validate_season_groups(groups, get_competition_profile(edition.identity, edition.year), edition.year)
    with db_manager.SessionLocal.begin() as session:
        proposed = edition.resolve_participants(session, external)
        current = edition.memberships(session)
        changes = {team: (current.get(team), proposed.get(team))
                   for team in sorted(current.keys() | proposed.keys()) if current.get(team) != proposed.get(team)}
        logger.info("competition=%s tournament=%s season=%s year=%s counts=%s changes=%s",
                    edition.competition_id, edition.identity.source_tournament_id, edition.season_id, edition.year,
                    dict(Counter(proposed.values())), changes)
        if not apply or not changes:
            return
        if current and not replace:
            raise ValueError("Existing draw differs. Review the changes before an explicit replacement.")
        edition.publish(session, proposed, replace=bool(current))


def sync_season_groups(
    fetch_tables: Callable[[int, int], list[dict] | None], unique_tournament_id: int, season_id: int,
    *, apply: bool, pending_only: bool = False, tournament_id: int | None = None, replace: bool = False,
) -> bool:
    """Fetch once per provider season and commit each complete competition independently."""
    identities = tuple(identity for (family, tournament), identity in GROUP_COMPETITIONS.items()
                       if family == unique_tournament_id and (tournament_id is None or tournament_id == tournament))
    if not identities:
        if not pending_only:
            logger.error("No group competition configured for family=%s tournament=%s", unique_tournament_id, tournament_id)
        return pending_only
    with db_manager.SessionLocal() as session:
        editions = read_group_editions(session, identities, season_id, pending_only=pending_only)
    editions = [edition for edition in editions
                if get_competition_profile(edition.identity, edition.year).grouping_method == GroupingMethod.SEASON_GROUPS]
    if not editions:
        if not pending_only:
            logger.error("No configured regular-season events for family=%s season=%s", unique_tournament_id, season_id)
        return pending_only

    tables = fetch_tables(season_id, unique_tournament_id)
    if not isinstance(tables, list):
        logger.warning("No standings tables for family=%s season=%s", unique_tournament_id, season_id)
        return False
    success = True
    for edition in editions:
        try:
            _publish_draw(edition, tables, apply=apply, replace=replace)
        except ValueError as exc:
            logger.warning("Group sync skipped competition=%s season=%s: %s", edition.competition_id, season_id, exc)
            success = False
    return success


def sync_pending_groups(client, unique_tournament_id: int, season_id: int) -> None:
    """Draw availability must not invalidate already committed events."""
    try:
        sync_season_groups(client.get_standings_response, unique_tournament_id, season_id,
                           apply=True, pending_only=True)
    except WorkDeferred:
        raise
    except Exception:
        logger.exception("Group sync failed for family=%s season=%s", unique_tournament_id, season_id)
