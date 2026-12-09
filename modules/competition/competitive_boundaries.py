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

Distances are in the profile's scoring points. ``horizon`` is what the side that
must close the gap can still add: the rival's remaining games when defending,
the team's own when chasing. Percentage tables rank by wins once every team has
played the same number of games, and their rows carry wins as points, so one
measure serves every competition.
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
_GROUP_SCOPES = (RankingScope.GROUP, RankingScope.CONFERENCE, RankingScope.DIVISION, RankingScope.LEAGUE)


@dataclass(frozen=True, slots=True)
class Boundary:
    """One boundary of a team, measured against its closest rival."""

    objective_type: ObjectiveType
    side: str
    outcome: str
    rival: str
    gap: float
    horizon: float
    relegation_path: AccessPath | None = None


@dataclass(frozen=True, slots=True)
class TeamBoundaries:
    boundaries: tuple[Boundary, ...] = ()
    unsupported: tuple[str, ...] = ()
    issue: str | None = None


@dataclass(frozen=True, slots=True)
class _Ladder:
    """Outcomes from best to worst; ``holders[i]`` hold outcome i, ``table_holders[i]`` won it through the table."""

    objective_type: ObjectiveType
    outcomes: tuple[str, ...]
    holders: tuple[frozenset[str], ...]
    table_holders: tuple[frozenset[str], ...]
    population: frozenset[str]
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


def _berth_ladder(berths, objective_type, team_groups, names_by_identity, groups_by_team):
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
        population,
    ), None


def _retention_ladder(rules: CompetitionRules, ranks: Mapping[str, int | None]):
    """Safe, then each configured relegation zone of the global table from best to worst."""
    zones, unsupported = [], []
    for rule in rules.objectives or ():
        if rule.objective_type != ObjectiveType.DIVISION_RETENTION or rule.status != RuleStatus.CONFIGURED:
            continue
        selection = rule.rank_selection
        if (selection.selection_method != SelectionMethod.RANK_RANGE
                or selection.aggregation_scope != AggregationScope.TOURNAMENT
                or selection.ranking_scope != RankingScope.GLOBAL):
            unsupported.append(f"retention:{selection.selection_method}:{selection.aggregation_scope}")
            continue
        zones.append((selection.rank_start, selection.rank_end, rule.relegation_path))
    if not zones:
        return None, tuple(unsupported)
    zones.sort()
    if rules.grouping_method != GroupingMethod.LEAGUE_WIDE:
        return None, (*unsupported, "retention:grouped_table")
    outcomes = ["SAFE", *(f"RELEGATION_{path}_{start}-{end}" for start, end, path in zones)]
    holders = [set() for _ in outcomes]
    for name, rank in ranks.items():
        if rank is None:
            continue
        index = next((i + 1 for i, (start, end, _) in enumerate(zones) if start <= rank <= end), 0)
        holders[index].add(name)
    frozen = tuple(frozenset(group) for group in holders)
    return _Ladder(
        ObjectiveType.DIVISION_RETENTION, tuple(outcomes), frozen, frozen, frozenset(ranks),
        paths=(None, *(path for _, _, path in zones)),
    ), tuple(unsupported)


def _closest(team, rivals, gap_of, horizon_of):
    """The rival that needs the smallest share of its horizon; a closed horizon is decided."""
    def share(rival):
        horizon = horizon_of(rival)
        return max(gap_of(rival), 0.0) / horizon if horizon > 0 else float("inf")
    candidates = [rival for rival in rivals if rival != team]
    return min(candidates, key=lambda rival: (share(rival), gap_of(rival), rival), default=None)


def _ladder_boundaries(team, ladder: _Ladder, points, horizon) -> list[Boundary]:
    held = next((i for i, group in enumerate(ladder.holders) if team in group), None)
    boundaries = []
    # Defend what was won through the table: a tournament winner keeps its place whatever the table says.
    if held is not None and team in ladder.table_holders[held]:
        safe = set().union(*ladder.holders[:held + 1])
        rivals = [name for name in ladder.population if name not in safe]
        rival = _closest(team, rivals, lambda r: points[team] - points[r], lambda r: horizon[r])
        if rival is not None:
            path = ladder.paths[held + 1] if ladder.paths and held + 1 < len(ladder.paths) else None
            boundaries.append(Boundary(
                ladder.objective_type, DEFEND, ladder.outcomes[held], rival,
                points[team] - points[rival], horizon[rival], path,
            ))
    better = range((held if held is not None else len(ladder.outcomes)) - 1, -1, -1)
    target = next((i for i in better if ladder.table_holders[i]), None)
    if target is not None:
        rival = _closest(team, ladder.table_holders[target],
                         lambda r: points[r] - points[team], lambda r: horizon[team])
        if rival is not None:
            path = ladder.paths[held] if ladder.paths and held is not None else None
            boundaries.append(Boundary(
                ladder.objective_type, CHASE, ladder.outcomes[target], rival,
                points[rival] - points[team], horizon[team], path,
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
    points = {name: _number(row["points"]) for name, row in rows.items()}
    horizon = {name: maximum * max(games_per_team - _number(row["games_played"]), 0) for name, row in rows.items()}
    groups_by_team = {name: _groups(name, row, rules) for name, row in rows.items()}

    ladders, unsupported = [], []
    declared = build_qualification_rules(rules)
    expects_external = declared is not None and bool(declared.table_berths or declared.tournament_berths)
    expects_phase = declared is not None and bool(declared.phase_berths)
    if berth_allocation is None:
        if expects_external or expects_phase:
            return TeamBoundaries(issue="MISSING_BERTH_ALLOCATION")
    else:
        names_by_identity = {standing_identity(row, name): name for name, row in rows.items()}
        if standing_identity(rows[team_name], team_name) is None:
            return TeamBoundaries(issue="MISSING_PARTICIPANT_IDENTITY")
        external = [b for b in berth_allocation.berths if b.berth_type != BerthType.PHASE]
        phase = [b for b in berth_allocation.berths if b.berth_type == BerthType.PHASE]
        annual = any(rule.objective_type == ObjectiveType.COMPETITION_QUALIFICATION
                     and rule.rank_selection.aggregation_scope != AggregationScope.TOURNAMENT
                     for rule in rules.objectives or ())
        if berth_allocation.table is not None or annual:
            # Ranked by a table that spans other tournaments, not by these standings.
            unsupported.append("external:season_aggregate")
            external, expects_external = [], False
        for berths, objective_type, expected in (
            (external, ObjectiveType.COMPETITION_QUALIFICATION, expects_external),
            (phase, ObjectiveType.PHASE_QUALIFICATION, expects_phase),
        ):
            if not berths and not expected:
                continue
            ladder, issue = _berth_ladder(
                berths, objective_type, groups_by_team[team_name], names_by_identity, groups_by_team,
            )
            if issue is not None:
                return TeamBoundaries(unsupported=tuple(unsupported), issue=issue)
            if ladder is not None:
                ladders.append(ladder)

    # A tie keeps its order without a rank; the order still places the club in or out of a zone.
    ranks = {name: next((row[key] for key in ("rank", "ranking_order") if isinstance(row.get(key), int)), None)
             for name, row in rows.items()}
    retention, retention_unsupported = _retention_ladder(rules, ranks)
    unsupported.extend(retention_unsupported)
    if retention is not None:
        ladders.append(retention)

    boundaries = [boundary for ladder in ladders for boundary in _ladder_boundaries(team_name, ladder, points, horizon)]
    return TeamBoundaries(tuple(boundaries), tuple(unsupported))


__all__ = ["Boundary", "CHASE", "DEFEND", "TeamBoundaries", "team_boundaries"]
