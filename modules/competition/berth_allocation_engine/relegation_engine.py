"""Standalone engine for league table relegation resolution."""

from __future__ import annotations


from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction
from typing import Protocol

from modules.competition.competitive_rules import CompetitionRules, RankSelection
from modules.competition.final_outcome import ParticipantIdentity
from modules.competition.rule_terms import (
    AggregationScope, ObjectiveType, RankingScope, RelegationIssue, AccessPath,
    RelegationResolution, RuleStatus, SelectionMethod,
)
from modules.competition.standings_rows import TableRow, table_rows


class StandingRow(Protocol):
    @property
    def participant(self) -> ParticipantIdentity: ...
    @property
    def points(self) -> float: ...
    @property
    def rank(self) -> int | None: ...


@dataclass(frozen=True, slots=True)
class RelegationOutcome:
    """The result of evaluating relegation rules against standings and averages."""
    participants: tuple[ParticipantIdentity, ...]
    resolution: RelegationResolution = RelegationResolution.RESOLVED
    issue: RelegationIssue | None = None


def division_retention_table_zones(
    profile: CompetitionRules, standings: Mapping[str, dict] | None,
) -> tuple[tuple[str, tuple[TableRow, ...]], ...]:
    """Return every configured global rank-range retention zone and its current occupants."""
    rows = table_rows(standings) or ()
    zones = []
    for rule in profile.objectives or ():
        selection = rule.rank_selection
        if (
            rule.objective_type != ObjectiveType.DIVISION_RETENTION
            or rule.status != RuleStatus.CONFIGURED
            or selection.selection_method != SelectionMethod.RANK_RANGE
            or selection.aggregation_scope != AggregationScope.TOURNAMENT
            or selection.ranking_scope != RankingScope.GLOBAL
            or selection.rank_start is None
            or selection.rank_end is None
        ):
            continue
        if rule.relegation_path == AccessPath.PLAYOFF:
            label = "PLAYOFF DE DESCENSO"
        elif rule.relegation_path == AccessPath.DIRECT:
            label = "DESCENSO DIRECTO"
        else:
            label = f"RETENCIÓN · {rule.relegation_path or 'SIN VÍA DEFINIDA'}"
        occupants = tuple(
            row for row in rows
            if row.rank is not None and selection.rank_start <= row.rank <= selection.rank_end
        )
        if occupants:
            zones.append((label, occupants))
    return tuple(zones)


def direct_relegation_table_rows(
    profile: CompetitionRules, standings: Mapping[str, dict] | None,
) -> tuple[TableRow, ...]:
    """Keep the direct-relegation view used by standings scripts and older callers."""
    return tuple(
        row
        for label, rows in division_retention_table_zones(profile, standings)
        if label == "DESCENSO DIRECTO"
        for row in rows
    )


def resolve_relegation(
    rules: Sequence[RankSelection],
    standings: Sequence[StandingRow],
    *,
    multiseason_averages: Mapping[ParticipantIdentity, Fraction] | None = None,
) -> RelegationOutcome:
    """Determine who would be relegated from the table as it stands, by points or multiseason average."""
    if not rules:
        return RelegationOutcome(participants=())

    remaining_points = {row.participant: row.points for row in standings}
    relegated: list[ParticipantIdentity] = []

    for rule in rules:
        if rule.selection_method == SelectionMethod.LOWEST_POINTS_AVERAGE:
            if multiseason_averages is None or not remaining_points.keys() <= multiseason_averages.keys():
                return RelegationOutcome(
                    participants=tuple(relegated),
                    resolution=RelegationResolution.UNRESOLVED,
                    issue=RelegationIssue.INCOMPLETE_MULTISEASON_RECORD,
                )
            scores = {club: multiseason_averages[club] for club in remaining_points}
            tie_reason = RelegationIssue.AVERAGE_RELEGATION_DECIDER_REQUIRED
        elif rule.selection_method == SelectionMethod.LOWEST_POINTS:
            scores = remaining_points
            tie_reason = RelegationIssue.RELEGATION_DECIDER_REQUIRED
        else:
            raise ValueError(f"Unsupported relegation selection method: {rule.selection_method}")

        count = rule.places
        if count is None or len(scores) < count:
            return RelegationOutcome(
                participants=tuple(relegated),
                resolution=RelegationResolution.UNRESOLVED,
                issue=RelegationIssue.INSUFFICIENT_RELEGATION_CANDIDATES,
            )

        ordered = sorted(scores, key=scores.__getitem__)
        # Check for tied score at cut-off boundary
        if len(ordered) > count and scores[ordered[count - 1]] == scores[ordered[count]]:
            return RelegationOutcome(
                participants=tuple(relegated),
                resolution=RelegationResolution.UNRESOLVED,
                issue=tie_reason,
            )

        selected = ordered[:count]
        relegated.extend(selected)
        for club in selected:
            del remaining_points[club]

    return RelegationOutcome(participants=tuple(relegated), resolution=RelegationResolution.RESOLVED)
