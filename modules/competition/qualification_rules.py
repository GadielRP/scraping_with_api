"""Turn a profile's objectives and tournament berths into engine rules.

Objectives define berths earned from the table. Sources add berths earned
elsewhere and can declare a shared table. Phase berths keep their selection rules.
"""

from modules.competition.berth_allocation_engine.models import QualificationRules, TableBerthRule
from modules.competition.competitive_rules import CompetitionRules, ObjectiveRule
from modules.competition.rule_terms import (
    AggregationScope, ObjectiveType, RankingScope, RuleStatus, SelectionMethod,
)


def _table_places(rule: ObjectiveRule) -> int:
    """Berths this objective takes from the table; 0 if it is not a table berth."""
    selection = rule.rank_selection
    if rule.objective_type != ObjectiveType.COMPETITION_QUALIFICATION or rule.status != RuleStatus.CONFIGURED:
        return 0
    if (selection.selection_method == SelectionMethod.RANK_RANGE
            and selection.aggregation_scope == AggregationScope.TOURNAMENT):
        if selection.ranking_scope == RankingScope.GLOBAL:
            return selection.rank_end - selection.rank_start + 1
        return selection.places or 0
    if (selection.selection_method == SelectionMethod.BEST_REMAINING
            and selection.ranking_scope == RankingScope.GLOBAL
            and selection.aggregation_scope in (AggregationScope.TOURNAMENT, AggregationScope.SEASON_AGGREGATE)):
        return selection.places or 0
    return 0


def build_qualification_rules(profile: CompetitionRules) -> QualificationRules | None:
    """Combine table objectives with optional sources outside the current table."""
    config = profile.qualification_sources
    objectives = profile.objectives or ()
    table_berths = tuple(
        TableBerthRule(rule.qualification_destination, places, rule.rank_selection)
        for rule in objectives if (places := _table_places(rule))
    )
    phase_methods = {SelectionMethod.RANK_RANGE}
    if profile.phase_division_grouping is not None:
        phase_methods.update((SelectionMethod.DIVISION_WINNERS, SelectionMethod.BEST_REMAINING))
    phase_berths = tuple(
        TableBerthRule(
            rule.qualification_destination,
            selection.rank_end - selection.rank_start + 1 if selection.selection_method == SelectionMethod.RANK_RANGE
            else selection.places,
            selection,
        )
        for rule in objectives
        if rule.objective_type == ObjectiveType.PHASE_QUALIFICATION and rule.status == RuleStatus.CONFIGURED
        and (selection := rule.rank_selection).selection_method in phase_methods
        and selection.aggregation_scope == AggregationScope.TOURNAMENT
    )
    tournament_berths = config.tournament_berths if config is not None else ()
    if not (table_berths or phase_berths or tournament_berths):
        return None
    return QualificationRules(
        destination_season_offset=config.destination_season_offset if config is not None else 1,
        tournament_berths=tournament_berths,
        early_resolution_tournaments=config.early_resolution_tournaments if config is not None else (),
        table_berths=table_berths,
        phase_berths=phase_berths,
    )
