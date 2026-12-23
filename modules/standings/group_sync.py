"""Synchronize edition draws after event persistence, outside standings calculations."""

import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import replace as with_fields
from datetime import timedelta
from itertools import chain

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.repositories.season_group_repository import GroupEdition, read_group_editions
from modules.competition import competition_ids
from modules.competition.competition_group_memberships import Membership, validate_season_groups
from modules.competition.competition_profiles import COMPETITION_PROFILES, HISTORICAL_PROFILES, get_competition_profile
from modules.competition.rule_terms import GroupingMethod
from modules.sofascore.standings import extract_season_groups
from shared.execution_context import WorkDeferred, check_execution_budget
from shared.temporal import utc_now

logger = logging.getLogger(__name__)

# Tracked discovery stores events months ahead, before the provider splits standings into groups.
PENDING_DRAW_LEAD_TIME = timedelta(days=14)

GROUP_COMPETITIONS = {
    (identity.source_unique_tournament_id, identity.source_tournament_id): identity
    for identity, profile in chain(
        COMPETITION_PROFILES.items(),
        ((identity, rules) for (identity, _), rules in HISTORICAL_PROFILES.items()),
    )
    if identity.source == "sofascore" and profile.grouping_method != GroupingMethod.LEAGUE_WIDE
}


def _publish_draw(session, edition: GroupEdition, external: dict[int, Membership], *, apply: bool, replace: bool) -> None:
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


def _sync_edition(
    edition: GroupEdition, tables: list[dict], fetch_tables: Callable[[int, int], list[dict] | None],
    *, apply: bool, replace: bool,
) -> None:
    profile = get_competition_profile(edition.identity, edition.year)
    draw = extract_season_groups(tables, edition.identity, edition.year)
    targets = [edition]
    if edition.identity == competition_ids.NBA:
        # NBA Cup games can count towards the regular table under a second season ID.
        # Only the regular standings contain conferences and divisions.
        with db_manager.SessionLocal() as session:
            others = edition.other_regular_seasons(session)
        for season_id in others:
            targets.append(with_fields(edition, season_id=season_id))
            if not draw.groups:
                regular = fetch_tables(season_id, edition.identity.source_unique_tournament_id)
                draw = extract_season_groups(regular or [], edition.identity, edition.year)
    external = validate_season_groups(draw, profile, edition.year)
    with db_manager.SessionLocal.begin() as session:
        for target in targets:
            _publish_draw(session, target, external, apply=apply, replace=replace)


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
                if get_competition_profile(edition.identity, edition.year).grouping_method != GroupingMethod.LEAGUE_WIDE]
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
            _sync_edition(edition, tables, fetch_tables, apply=apply, replace=replace)
        except ValueError as exc:
            logger.warning("Group sync skipped competition=%s season=%s: %s", edition.competition_id, season_id, exc)
            success = False
    return success


def sync_all_pending_groups(fetch_tables: Callable[[int, int], list[dict] | None], *, apply: bool) -> bool:
    """Retry unpublished draws of started or upcoming seasons after discovery, a migration or a restore."""
    with db_manager.SessionLocal() as session:
        editions = read_group_editions(session, tuple(GROUP_COMPETITIONS.values()), None, pending_only=True,
                                       starts_before=utc_now() + PENDING_DRAW_LEAD_TIME)
    pending = {(e.identity.source_unique_tournament_id, e.season_id) for e in editions
               if get_competition_profile(e.identity, e.year).grouping_method != GroupingMethod.LEAGUE_WIDE}
    logger.info("Pending provider seasons: %s", len(pending))
    success = True
    for family, season_id in sorted(pending):
        check_execution_budget()
        # A previous request may already have published a linked season (NBA Cup).
        if not _sync_pending_season(fetch_tables, family, season_id, apply=apply):
            success = False
    return success


def sync_pending_groups(client, unique_tournament_id: int, season_id: int) -> None:
    _sync_pending_season(client.get_standings_response, unique_tournament_id, season_id, apply=True)


def _sync_pending_season(fetch_tables, unique_tournament_id: int, season_id: int, *, apply: bool) -> bool:
    """Draw availability must not invalidate already committed events."""
    try:
        return sync_season_groups(fetch_tables, unique_tournament_id, season_id, apply=apply, pending_only=True)
    except WorkDeferred:
        raise
    except Exception:
        logger.exception("Group sync failed for family=%s season=%s", unique_tournament_id, season_id)
        return False
