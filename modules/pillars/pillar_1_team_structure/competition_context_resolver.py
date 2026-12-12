"""Bind current sporting rules to P1's existing competition context."""

import logging
from dataclasses import replace

from modules.competition.competition_profiles import get_competition_profile
from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.competitive_rules import CompetitionRules
from modules.pillars.context import CompetitionContext, EventIdentity

logger = logging.getLogger(__name__)


def _objective_summary(rules):
    return [
        {
            "type": rule.objective_type.value,
            "ranks": (rule.rank_selection.rank_start, rule.rank_selection.rank_end),
            "destination_competition_identity": (
                rule.qualification_destination.destination_competition_identity
                if rule.qualification_destination else None
            ),
            "destination_phase": (
                rule.qualification_destination.destination_phase
                if rule.qualification_destination else None
            ),
            "destination_round": (
                rule.qualification_destination.destination_round
                if rule.qualification_destination else None
            ),
            "qualification_path": (
                rule.qualification_destination.qualification_path
                if rule.qualification_destination else None
            ),
            "status": rule.status.value,
        }
        for rule in rules.objectives or ()
    ]


def bind_competition_rules(
    event_identity: EventIdentity,
    competition_context: CompetitionContext,
    rules: CompetitionRules | None,
) -> CompetitionContext:
    """Bind a profile and resolve, once, the format of the event's own regular-season edition.

    P1 evaluates regular-season events only, and a format published after kickoff is not known.
    Every P1 module reads the edition's size and length from ``regular_season_format``.
    """
    edition_format = rules.resolve_standings_format(
        event_identity.season_year, "regular_season", event_identity.starts_at,
    ) if rules is not None else None
    return replace(
        competition_context, competitive_rules=rules, regular_season_format=edition_format, berth_allocation=None,
    )


def resolve_p1_competition_context(
    event_identity: EventIdentity,
    competition_context: CompetitionContext,
) -> CompetitionContext:
    """Resolve current facts by provider identity, with no I/O or season-name parsing.

    competition_profiles.py is the only sporting configuration: unknown IDs have none.
    """
    identity = None
    if (competition_context.source and competition_context.source_unique_tournament_id is not None
            and competition_context.source_tournament_id is not None):
        identity = CompetitionIdentity(
            source=competition_context.source,
            source_unique_tournament_id=competition_context.source_unique_tournament_id,
            source_tournament_id=competition_context.source_tournament_id,
            competition_name=competition_context.display_name or competition_context.canonical_name,
        )
    if identity is None:
        logger.warning(
            "Competition profile lookup skipped: provider identity incomplete "
            "event_id=%s competition_id=%s source=%s unique_tournament_id=%s tournament_id=%s",
            event_identity.event_id,
            competition_context.competition_id,
            competition_context.source,
            competition_context.source_unique_tournament_id,
            competition_context.source_tournament_id,
        )
    rules = get_competition_profile(identity)
    bound = bind_competition_rules(event_identity, competition_context, rules)
    if rules is None:
        if identity is not None:
            logger.warning(
                "Competition profile not found event_id=%s identity=%s; "
                "competition-dependent calculations will have no profile",
                event_identity.event_id,
                identity,
            )
        return bound
    edition_format = bound.regular_season_format
    logger.info(
        "Competition profile selected event_id=%s identity=%s profile_name=%s "
        "reference_season=%s season_year=%s edition_format=%s/%s teams=%s regular_season_games=%s "
        "standings_policy=%s standings_criteria=%s/%s objectives=%s tournament_berths=%s",
        event_identity.event_id,
        identity,
        competition_context.canonical_name or competition_context.display_name,
        rules.reference_season,
        event_identity.season_year,
        edition_format.status,
        edition_format.reason or edition_format.source,
        edition_format.number_of_teams,
        edition_format.games_per_team,
        rules.standings.name,
        len(rules.standings.in_season_criteria),
        len(rules.standings.closing_projection_criteria),
        _objective_summary(rules),
        [
            {
                "competition_identity": rule.competition,
                "before_table_slot": rule.before_table_slot,
                "reallocate_to_table": rule.reallocate_to_table,
                "destination_competition_identity": rule.destination.destination_competition_identity,
                "destination_phase": rule.destination.destination_phase,
            }
            for rule in (rules.qualification_sources.tournament_berths if rules.qualification_sources else ())
        ],
    )
    return bound
