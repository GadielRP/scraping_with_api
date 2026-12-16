"""Allocate phase berths from the same scoped standings for P1 and M5."""

from modules.competition.berth_allocation_engine.berth_allocation_engine import allocate_phase_berths
from modules.competition.rule_terms import GroupingMethod, RankingScope, SelectionMethod
from modules.competition.standings_rows import standing_identity, table_rows
from modules.standings.calculator import build_standings_snapshot


def allocate_phase_berths_from_standings(phase_rules, profile, identity, standings, match_records=None):
    if not phase_rules or not standings:
        return ()

    metadata = next(iter(standings.values()))
    policy = metadata.get("standings_policy", "in_season")
    completion = metadata.get("season_completion_ratio")

    def rank(rows, scope):
        return table_rows(build_standings_snapshot(
            rows, profile, match_records, ranking_scope=scope,
            standings_policy=policy, season_completion_ratio=completion,
        )) or ()

    methods = {rule.rank_selection.selection_method for rule in phase_rules}
    scopes = {rule.rank_selection.ranking_scope for rule in phase_rules}
    if SelectionMethod.DIVISION_WINNERS in methods:
        scopes.add(RankingScope.DIVISION)
    phase_tables = {
        scope: (table_rows(standings) or ())
        if scope == RankingScope.GLOBAL and profile.grouping_method == GroupingMethod.LEAGUE_WIDE
        else rank(standings, scope)
        for scope in scopes
    }
    rank_pool = None
    if methods & {SelectionMethod.DIVISION_WINNERS, SelectionMethod.BEST_REMAINING}:
        names = {standing_identity(row, name): name for name, row in standings.items()}

        def rank_pool(rows):
            return rank({names[row.participant]: standings[names[row.participant]] for row in rows}, RankingScope.GLOBAL)

    return allocate_phase_berths(
        phase_rules, phase_tables, identity, rank_pool=rank_pool, season_complete=completion == 1.0,
    )
