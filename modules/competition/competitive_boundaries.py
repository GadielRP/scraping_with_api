"""The sporting boundaries a team is fighting for, read from the berth allocation.

The berth engine already resolves who holds each place, whatever the route: table,
cup, a cup place passed down the table, the European Performance Spot, a phase,
division winners or wild cards. This adapter turns those berths, plus the
profile's retention objectives (relegation is not a berth), into ladders of
outcomes ordered from best to worst, and gives each team its neighbouring
boundaries on every ladder:

- DEFEND: the team holds the better outcome; the threat is the closest team of
  its population that holds neither that outcome nor a better one.
- CHASE: the team holds the worse outcome; the target is the closest holder of
  the next better outcome won through the table.

Each ladder is measured on the table that decides it: the event's own table,
the annual table shared by several tournaments (Argentina, Liga MX), or the
multiseason relegation average. ``gap`` is the points the side that must close
it needs to draw level if the other side adds nothing more; on a points table
that is the points difference. ``horizon`` is what that side can still add: the
rival's remaining games when defending, the team's own when chasing. Percentage
tables rank by wins once every team has played the same number of games, and
their rows carry wins as points, so one measure serves every competition.

A ladder whose table is missing or incomplete is left out and listed in
``unsupported`` with the reason; the other ladders are still measured.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from modules.competition.berth_allocation_engine.models import AllocatedBerth, BerthAllocation
from modules.competition.competition_group_memberships import get_team_group
from modules.competition.competitive_rules import CompetitionRules
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import (
    AccessPath, AggregationScope, BerthIssue, BerthType, GroupingMethod, ObjectiveType, RankingScope,
    RuleStatus, SelectionMethod,
)
from modules.competition.standings_rows import standing_group, standing_identity

DEFEND = "DEFEND"
CHASE = "CHASE"
TOURNAMENT_TABLE = "tournament"
ANNUAL_TABLE = "annual"
AVERAGE_TABLE = "multiseason_average"
_GROUP_SCOPES = (RankingScope.GROUP, RankingScope.CONFERENCE, RankingScope.DIVISION, RankingScope.LEAGUE)


@dataclass(frozen=True, slots=True)
class Boundary:
    """One boundary of a team, measured against its closest rival on the ladder's table."""

    objective_type: ObjectiveType
    side: str
    outcome: str
    rival: str
    gap: float
    horizon: float
    relegation_path: AccessPath | None = None
    table: str = TOURNAMENT_TABLE
    # The rival's standing on that table: its points, or its average.
    cutoff: float | None = None


@dataclass(frozen=True, slots=True)
class TeamBoundaries:
    boundaries: tuple[Boundary, ...] = ()
    unsupported: tuple[str, ...] = ()
    issue: str | None = None


@dataclass(frozen=True, slots=True)
class _Table:
    """What each club has on the table a ladder is measured on, and the games it has left."""

    name: str
    points: Mapping[str, float]
    remaining: Mapping[str, float]
    maximum_per_game: float
    # Set for an average: the games behind the points, so clubs are compared per game.
    played: Mapping[str, float] | None = None

    def value(self, club: str) -> float:
        return self.points[club] if self.played is None else self.points[club] / self.played[club]

    def gap(self, closer: str, other: str) -> float:
        """Points ``closer`` needs to draw level with ``other`` if ``other`` adds nothing more."""
        if self.played is None:
            return self.points[other] - self.points[closer]
        final_average = self.points[other] / (self.played[other] + self.remaining[other])
        return final_average * (self.played[closer] + self.remaining[closer]) - self.points[closer]

    def horizon(self, club: str) -> float:
        return self.maximum_per_game * self.remaining[club]


@dataclass(frozen=True, slots=True)
class _Ladder:
    """Outcomes from best to worst; ``holders[i]`` hold outcome i, ``table_holders[i]`` won it through the table."""

    objective_type: ObjectiveType
    outcomes: tuple[str, ...]
    holders: tuple[frozenset[str], ...]
    table_holders: tuple[frozenset[str], ...]
    population: frozenset[str]
    table: _Table
    paths: tuple[AccessPath | None, ...] = ()


def _number(value) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _groups(name: str, row: Mapping, rules: CompetitionRules) -> frozenset[str]:
    groups = {standing_group(row, scope) for scope in _GROUP_SCOPES}
    if rules.phase_division_grouping is not None:
        division = get_team_group(name, rules.phase_division_grouping)
        groups.add(division.casefold() if division else None)
    return frozenset(group for group in groups if group)


def _destination_label(berth: AllocatedBerth) -> str:
    destination = berth.destination
    identity = destination.destination_competition_identity
    name = identity.competition_name if identity is not None else None
    parts = (name, destination.destination_phase, destination.destination_round)
    return " · ".join(str(part) for part in parts if part)


def _won_through_table(berth: AllocatedBerth) -> bool:
    return berth.berth_type != BerthType.TOURNAMENT or berth.issue == BerthIssue.TOURNAMENT_WINNER_ALREADY_QUALIFIED


def _annual_table(rules, allocation, remaining, names, maximum):
    """The table shared by several tournaments, keyed by the event's club names, or why it is unusable."""
    sources = rules.qualification_sources
    shared = sources.shared_table if sources is not None else None
    if shared is None or allocation is None or not allocation.table:
        return "MISSING_ANNUAL_TABLE"
    total = sum(source.games_per_team or 0 for source in shared.sources)
    points, left = {}, {}
    for row in allocation.table:
        name = names[row.participant]
        points[name], left[name] = float(row.points), float(max(total - row.games_played, 0))
    # Every club must carry the earlier tournaments in full: what is left of the year is what is left here.
    if any(left.get(name) != games for name, games in remaining.items()):
        return "INCOMPLETE_ANNUAL_TABLE"
    return _Table(ANNUAL_TABLE, points, left, maximum)


def _average_table(allocation, annual, names):
    """The multiseason relegation average, or why it is unusable."""
    if isinstance(annual, str):
        return annual
    records = allocation.multiseason_records
    if not records:
        return "MISSING_MULTISEASON_RECORD"
    points = {names.get(record.participant): record.points for record in records}
    played = {names.get(record.participant): float(record.games_played) for record in records}
    if None in points or points.keys() != annual.points.keys():
        return "INCOMPLETE_MULTISEASON_RECORD"
    return _Table(AVERAGE_TABLE, points, annual.remaining, annual.maximum_per_game, played)


def _berth_ladder(berths, objective_type, team_groups, names_by_identity, groups_by_team, table):
    """The ladder seen from the team's population, or the issue that leaves it undetermined.

    Holders come from every berth, so a club placed through another division still
    holds its outcome. Only the berths of the team's population can be chased.
    """
    relevant = [berth for berth in berths
                if berth.ranking_group is None or berth.ranking_group.casefold() in team_groups]
    if not relevant:
        # The profile declares these berths, but none was allocated to the team's table.
        return None, f"MISSING_{objective_type}_BERTHS"
    for berth in relevant:
        if berth.participant is None and _won_through_table(berth):
            return None, str(berth.issue or BerthIssue.RANKING_UNRESOLVED)
    outcomes, holders, table_holders = [], {}, {}
    for berth in berths:
        label = _destination_label(berth)
        if label not in holders:
            outcomes.append(label)
            holders[label], table_holders[label] = set(), set()
        name = names_by_identity.get(berth.participant)
        if name is not None:
            holders[label].add(name)
            if berth in relevant and _won_through_table(berth):
                table_holders[label].add(name)
    berth_groups = {berth.ranking_group.casefold() for berth in relevant if berth.ranking_group is not None}
    whole_table = any(berth.ranking_group is None for berth in relevant)
    population = frozenset(
        name for name, groups in groups_by_team.items() if whole_table or groups & berth_groups
    )
    return _Ladder(
        objective_type, tuple(outcomes),
        tuple(frozenset(holders[label]) for label in outcomes),
        tuple(frozenset(table_holders[label]) for label in outcomes),
        population, table,
    ), None


def _retention_ladders(rules: CompetitionRules, ranks, tournament: _Table, annual, average):
    """Safe or relegated on every configured relegation rule, each on the table that decides it.

    Rules that pick the lowest clubs run in order, and each leaves out the clubs a
    previous one already relegates, as the berth engine does.
    """
    tables = {
        (SelectionMethod.LOWEST_POINTS, AggregationScope.SEASON_AGGREGATE): annual,
        (SelectionMethod.LOWEST_POINTS_AVERAGE, AggregationScope.MULTISEASON_RECORD): average,
    }
    ladders, unsupported, zones = [], [], []
    excluded: set[str] = set()
    blocked = None
    for rule in rules.objectives or ():
        if rule.objective_type != ObjectiveType.DIVISION_RETENTION or rule.status != RuleStatus.CONFIGURED:
            continue
        selection = rule.rank_selection
        key = f"retention:{selection.selection_method}:{selection.aggregation_scope}"
        if (selection.selection_method == SelectionMethod.RANK_RANGE
                and selection.aggregation_scope == AggregationScope.TOURNAMENT
                and selection.ranking_scope == RankingScope.GLOBAL):
            zones.append((selection.rank_start, selection.rank_end, rule.relegation_path))
            continue
        table = tables.get((selection.selection_method, selection.aggregation_scope))
        if table is None:
            unsupported.append(key)
            continue
        # A later rule depends on who an earlier one relegates.
        blocked = blocked or (table if isinstance(table, str) else None)
        if blocked:
            unsupported.append(f"{key}:{blocked}")
            continue
        population = frozenset(name for name in table.points if name not in excluded)
        relegated = frozenset(sorted(population, key=lambda name: (table.value(name), name))[:selection.places or 0])
        excluded |= relegated
        holders = (population - relegated, relegated)
        method = selection.selection_method
        ladders.append(_Ladder(
            ObjectiveType.DIVISION_RETENTION,
            (f"SAFE_{method}", f"RELEGATION_{rule.relegation_path}_{method}"),
            holders, holders, population, table, paths=(None, rule.relegation_path),
        ))
    if zones:
        zones.sort()
        if rules.grouping_method != GroupingMethod.LEAGUE_WIDE:
            unsupported.append("retention:grouped_table")
        else:
            outcomes = ["SAFE", *(f"RELEGATION_{path}_{start}-{end}" for start, end, path in zones)]
            holders = [set() for _ in outcomes]
            for name, rank in ranks.items():
                if rank is None:
                    continue
                index = next((i + 1 for i, (start, end, _) in enumerate(zones) if start <= rank <= end), 0)
                holders[index].add(name)
            frozen = tuple(frozenset(group) for group in holders)
            ladders.append(_Ladder(
                ObjectiveType.DIVISION_RETENTION, tuple(outcomes), frozen, frozen, frozenset(ranks), tournament,
                paths=(None, *(path for _, _, path in zones)),
            ))
    return ladders, unsupported


def _closest(team, rivals, gap_of, horizon_of):
    """The rival that needs the smallest share of its horizon; a closed horizon is decided."""
    def share(rival):
        horizon = horizon_of(rival)
        return max(gap_of(rival), 0.0) / horizon if horizon > 0 else float("inf")
    candidates = [rival for rival in rivals if rival != team]
    return min(candidates, key=lambda rival: (share(rival), gap_of(rival), rival), default=None)


def _ladder_boundaries(team, ladder: _Ladder) -> list[Boundary]:
    table = ladder.table
    # A club outside the ladder, such as one an earlier relegation rule already takes down, has no boundary on it.
    if team not in table.points or team not in ladder.population:
        return []
    held = next((i for i, group in enumerate(ladder.holders) if team in group), None)
    boundaries = []
    # Defend what was won through the table: a tournament winner keeps its place whatever the table says.
    if held is not None and team in ladder.table_holders[held]:
        safe = set().union(*ladder.holders[:held + 1])
        rivals = [name for name in ladder.population if name not in safe and name in table.points]
        rival = _closest(team, rivals, lambda r: table.gap(r, team), table.horizon)
        if rival is not None:
            path = ladder.paths[held + 1] if ladder.paths and held + 1 < len(ladder.paths) else None
            boundaries.append(Boundary(
                ladder.objective_type, DEFEND, ladder.outcomes[held], rival,
                table.gap(rival, team), table.horizon(rival), path, table.name, table.value(rival),
            ))
    better = range((held if held is not None else len(ladder.outcomes)) - 1, -1, -1)
    target = next((i for i in better if ladder.table_holders[i]), None)
    if target is not None:
        holders = [name for name in ladder.table_holders[target] if name in table.points]
        rival = _closest(team, holders, lambda r: table.gap(team, r), lambda r: table.horizon(team))
        if rival is not None:
            path = ladder.paths[held] if ladder.paths and held is not None else None
            boundaries.append(Boundary(
                ladder.objective_type, CHASE, ladder.outcomes[target], rival,
                table.gap(team, rival), table.horizon(team), path, table.name, table.value(rival),
            ))
    return boundaries


def team_boundaries(
    team_name: str,
    standings: Mapping[str, Mapping],
    rules: CompetitionRules,
    berth_allocation: BerthAllocation | None,
    *,
    games_per_team: int,
) -> TeamBoundaries:
    """Every boundary of ``team_name`` on the competition's ladders, or why one is undetermined."""
    rows = {name: row for name, row in standings.items()
            if isinstance(row, Mapping) and _number(row.get("points")) is not None
            and _number(row.get("games_played")) is not None}
    if team_name not in rows:
        return TeamBoundaries(issue="MISSING_TEAM_STANDING")
    if any(rule.status == RuleStatus.PENDING for rule in rules.objectives or ()):
        # A boundary still being configured cannot be left out silently.
        return TeamBoundaries(issue="UNRESOLVED_OBJECTIVE_BOUNDARY")
    maximum = rules.scoring.maximum_per_game
    remaining = {name: max(games_per_team - _number(row["games_played"]), 0) for name, row in rows.items()}
    tournament = _Table(TOURNAMENT_TABLE, {name: _number(row["points"]) for name, row in rows.items()},
                        remaining, maximum)
    groups_by_team = {name: _groups(name, row, rules) for name, row in rows.items()}
    names_by_identity = {standing_identity(row, name): name for name, row in rows.items()}
    # Clubs of a foreign table keep the event's names; a club absent from the event keeps its own.
    foreign_names = {
        **{row.participant: row.name for row in (berth_allocation.table if berth_allocation is not None else None) or ()},
        **names_by_identity,
    }
    annual = _annual_table(rules, berth_allocation, remaining, foreign_names, maximum)
    average = _average_table(berth_allocation, annual, foreign_names)

    ladders, unsupported = [], []
    declared = build_qualification_rules(rules)
    expects_external = declared is not None and bool(declared.table_berths or declared.tournament_berths)
    expects_phase = declared is not None and bool(declared.phase_berths)
    if berth_allocation is None:
        if expects_external or expects_phase:
            return TeamBoundaries(issue="MISSING_BERTH_ALLOCATION")
    else:
        if standing_identity(rows[team_name], team_name) is None:
            return TeamBoundaries(issue="MISSING_PARTICIPANT_IDENTITY")
        external = [b for b in berth_allocation.berths if b.berth_type != BerthType.PHASE]
        phase = [b for b in berth_allocation.berths if b.berth_type == BerthType.PHASE]
        external_table, external_groups = tournament, groups_by_team
        if berth_allocation.table is not None or any(
            rule.objective_type == ObjectiveType.COMPETITION_QUALIFICATION
            and rule.rank_selection.aggregation_scope != AggregationScope.TOURNAMENT
            for rule in rules.objectives or ()
        ):
            # Ranked by a table that spans other tournaments, not by these standings.
            if isinstance(annual, str):
                unsupported.append(f"external:season_aggregate:{annual}")
                external, expects_external = [], False
            else:
                external_table = annual
                external_groups = {name: frozenset() for name in annual.points}
        for berths, objective_type, expected, table, groups in (
            (external, ObjectiveType.COMPETITION_QUALIFICATION, expects_external, external_table, external_groups),
            (phase, ObjectiveType.PHASE_QUALIFICATION, expects_phase, tournament, groups_by_team),
        ):
            if not berths and not expected:
                continue
            ladder, issue = _berth_ladder(
                berths, objective_type, groups.get(team_name, frozenset()), names_by_identity, groups, table,
            )
            if issue is not None:
                return TeamBoundaries(unsupported=tuple(unsupported), issue=issue)
            ladders.append(ladder)

    # A tie keeps its order without a rank; the order still places the club in or out of a zone.
    ranks = {name: next((row[key] for key in ("rank", "ranking_order") if isinstance(row.get(key), int)), None)
             for name, row in rows.items()}
    retention, retention_unsupported = _retention_ladders(rules, ranks, tournament, annual, average)
    ladders.extend(retention)
    unsupported.extend(retention_unsupported)

    boundaries = [boundary for ladder in ladders for boundary in _ladder_boundaries(team_name, ladder)]
    return TeamBoundaries(tuple(boundaries), tuple(unsupported))


__all__ = ["Boundary", "CHASE", "DEFEND", "TeamBoundaries", "team_boundaries"]
