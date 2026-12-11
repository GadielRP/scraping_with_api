"""The sporting boundaries a team is fighting for, read from the berth allocation.

The berth engine already resolves who holds each place, whatever the route: table,
cup, a cup place passed down the table, the European Performance Spot, a phase,
division winners or wild cards. This adapter turns those berths, plus the
profile's retention objectives (relegation is not a berth), into ladders of
outcomes ordered from best to worst, and gives each team its neighbouring
boundaries on every ladder:

- DEFEND: the team holds the better outcome; the threat is the closest team of
  its population that holds neither that outcome nor a better one, and the
  worse outcome is the next lower outcome available through its table (or no berth).
  With Wild Card fallback, the same allocator checks whether a challenger
  passing the team would actually change its destination.
- CHASE: the team holds the worse outcome (or no berth); the target is the
  closest holder of the next better outcome won through the table.

Every boundary carries both outcomes, typed: a ``QualificationDestination`` or a
``SportingOutcome`` (no berth, retained, relegation playoff, direct relegation).
Destinations are compared by identity, phase, round and path, never by name.

Each ladder is measured on the table that decides it: the event's own table,
the annual table shared by several tournaments (Argentina, Liga MX), or the
multiseason relegation average. ``gap`` is the points the side that must close
it needs to draw level if the other side adds nothing more; on a points table
that is the points difference. ``horizon`` is what that side can still add: the
rival's remaining games when defending, the team's own when chasing. Percentage
tables rank by wins once every team has played the same number of games, and
their rows carry wins as points, so one measure serves every competition.

A ladder whose table is missing or incomplete is left out and listed in
``unsupported`` with the reason; the other ladders are still measured. Who is
relegated by the lowest annual points or average comes from the berth engine's
``resolve_relegation``; a tie at its cut leaves the boundary undetermined.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from fractions import Fraction
from functools import cache
from math import ceil, floor

from modules.competition.berth_allocation_engine.models import (
    AllocatedBerth, BerthAllocation, QualificationDestination,
)
from modules.competition.berth_allocation_engine.phase_standings import allocate_phase_berths_from_standings
from modules.competition.berth_allocation_engine.relegation_engine import resolve_relegation
from modules.competition.competition_group_memberships import get_team_group
from modules.competition.competitive_rules import CompetitionRules
from modules.competition.qualification_rules import build_qualification_rules
from modules.competition.rule_terms import (
    AccessPath, AggregationScope, BerthIssue, BerthType, GroupingMethod, ObjectiveType, RankingScope,
    RelegationIssue, RuleStatus, SelectionMethod, SportingOutcome, StandingsMetric,
)
from modules.competition.standings_rows import standing_group, standing_identity, standing_measures

DEFEND = "DEFEND"
CHASE = "CHASE"
TOURNAMENT_TABLE = "tournament"
UNRESOLVED_WILD_CARD_FALLBACK = "UNRESOLVED_WILD_CARD_FALLBACK"
ANNUAL_TABLE = "annual"
AVERAGE_TABLE = "multiseason_average"
_GROUP_SCOPES = (RankingScope.GROUP, RankingScope.CONFERENCE, RankingScope.DIVISION, RankingScope.LEAGUE)
_DECIDER_ISSUES = (RelegationIssue.RELEGATION_DECIDER_REQUIRED, RelegationIssue.AVERAGE_RELEGATION_DECIDER_REQUIRED)

Outcome = QualificationDestination | SportingOutcome


def outcome_label(outcome: Outcome) -> str:
    """A readable name for an outcome; never used to tell outcomes apart."""
    if not isinstance(outcome, QualificationDestination):
        return str(outcome)
    identity = outcome.destination_competition_identity
    parts = (identity.competition_name if identity is not None else None,
             outcome.destination_phase, outcome.destination_round, outcome.play_in_entry)
    return " · ".join(str(part) for part in parts if part)


@dataclass(frozen=True, slots=True)
class Boundary:
    """One boundary of a team: the two outcomes it separates and the closest rival on the ladder's table."""

    objective_type: ObjectiveType
    side: str
    better_outcome: Outcome
    # A reachable Wild Card scenario can leave the alternative outcome unresolved.
    worse_outcome: Outcome | None
    rival: str
    gap: float
    horizon: float
    table: str = TOURNAMENT_TABLE
    # The rival's standing on that table: its points, or its average.
    cutoff: float | None = None

    @property
    def outcome(self) -> str:
        """The place defended or chased, for reading."""
        return outcome_label(self.better_outcome)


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
    outcomes: tuple[Outcome, ...]
    holders: tuple[frozenset[str], ...]
    table_holders: tuple[frozenset[str], ...]
    population: frozenset[str]
    table: _Table

    def held(self, club: str) -> int | None:
        return next((i for i, group in enumerate(self.holders) if club in group), None)


def _groups(name: str, row: Mapping, rules: CompetitionRules) -> frozenset[str]:
    groups = {standing_group(row, scope) for scope in _GROUP_SCOPES}
    if rules.phase_division_grouping is not None:
        division = get_team_group(name, rules.phase_division_grouping)
        groups.add(division.casefold() if division else None)
    return frozenset(group for group in groups if group)


def _won_through_table(berth: AllocatedBerth) -> bool:
    return berth.berth_type != BerthType.TOURNAMENT or berth.issue == BerthIssue.TOURNAMENT_WINNER_ALREADY_QUALIFIED


def _relegation_outcome(path: AccessPath | None) -> SportingOutcome:
    return SportingOutcome.RELEGATION_PLAYOFF if path == AccessPath.PLAYOFF else SportingOutcome.DIRECT_RELEGATION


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
    holders: dict[QualificationDestination, set[str]] = {}
    table_holders: dict[QualificationDestination, set[str]] = {}
    for berth in berths:
        holders.setdefault(berth.destination, set())
        table_holders.setdefault(berth.destination, set())
        name = names_by_identity.get(berth.participant)
        if name is not None:
            holders[berth.destination].add(name)
            if berth in relevant and _won_through_table(berth):
                table_holders[berth.destination].add(name)
    berth_groups = {berth.ranking_group.casefold() for berth in relevant if berth.ranking_group is not None}
    whole_table = any(berth.ranking_group is None for berth in relevant)
    population = frozenset(
        name for name, groups in groups_by_team.items() if whole_table or groups & berth_groups
    )
    outcomes = tuple(holders)
    return _Ladder(
        objective_type, outcomes,
        tuple(frozenset(holders[outcome]) for outcome in outcomes),
        tuple(frozenset(table_holders[outcome]) for outcome in outcomes),
        population, table,
    ), None


def _rank_zone_ladder(zones, ranks, tournament):
    """Retained, then each configured relegation zone of the global table from best to worst."""
    holders: dict[Outcome, set[str]] = {SportingOutcome.DIVISION_RETAINED: set()}
    for _, _, path in sorted(zones):
        holders.setdefault(_relegation_outcome(path), set())
    for name, rank in ranks.items():
        if rank is None:
            continue
        zone = next(((path,) for start, end, path in sorted(zones) if start <= rank <= end), None)
        holders[SportingOutcome.DIVISION_RETAINED if zone is None else _relegation_outcome(zone[0])].add(name)
    outcomes = tuple(holders)
    frozen = tuple(frozenset(holders[outcome]) for outcome in outcomes)
    return _Ladder(ObjectiveType.DIVISION_RETENTION, outcomes, frozen, frozen, frozenset(ranks), tournament)


def _lowest_ladders(lowest, allocation, annual, average, names):
    """One ladder per rule that relegates the lowest clubs, as the berth engine selects them.

    Returns the ladders, the rules left out with their reason, and the issue of a
    tie at a cut, which leaves the boundary undetermined.
    """
    if isinstance(annual, str):
        return [], [f"{key}:{annual}" for _, key in lowest], None
    tables = {SelectionMethod.LOWEST_POINTS: annual, SelectionMethod.LOWEST_POINTS_AVERAGE: average}
    averages = None if isinstance(average, str) else {
        record.participant: record.average for record in allocation.multiseason_records
    }
    outcome = resolve_relegation(
        [rule.rank_selection for rule, _ in lowest], allocation.table, multiseason_averages=averages,
    )
    relegated = list(outcome.participants)
    ladders, unsupported, excluded = [], [], set()
    for index, (rule, key) in enumerate(lowest):
        places = rule.rank_selection.places or 0
        table = tables[rule.rank_selection.selection_method]
        if len(relegated) < places:
            if outcome.issue in _DECIDER_ISSUES:
                return ladders, unsupported, str(outcome.issue)
            # Missing data: this rule and those that depend on it are left out.
            reason = table if isinstance(table, str) else str(outcome.issue)
            unsupported.extend(f"{later}:{reason}" for _, later in lowest[index:])
            break
        chosen = frozenset(names[participant] for participant in relegated[:places])
        relegated = relegated[places:]
        population = frozenset(name for name in table.points if name not in excluded)
        excluded |= chosen
        holders = (population - chosen, chosen)
        ladders.append(_Ladder(
            ObjectiveType.DIVISION_RETENTION,
            (SportingOutcome.DIVISION_RETAINED, _relegation_outcome(rule.relegation_path)),
            holders, holders, population, table,
        ))
    return ladders, unsupported, None


_LOWEST_RULES = {
    (SelectionMethod.LOWEST_POINTS, AggregationScope.SEASON_AGGREGATE),
    (SelectionMethod.LOWEST_POINTS_AVERAGE, AggregationScope.MULTISEASON_RECORD),
}


def _retention_ladders(rules, allocation, ranks, tournament, annual, average, names):
    """Every configured relegation rule on the table that decides it."""
    zones, lowest, unsupported = [], [], []
    for rule in rules.objectives or ():
        if rule.objective_type != ObjectiveType.DIVISION_RETENTION or rule.status != RuleStatus.CONFIGURED:
            continue
        selection = rule.rank_selection
        key = f"retention:{selection.selection_method}:{selection.aggregation_scope}"
        if (selection.selection_method == SelectionMethod.RANK_RANGE
                and selection.aggregation_scope == AggregationScope.TOURNAMENT
                and selection.ranking_scope == RankingScope.GLOBAL):
            zones.append((selection.rank_start, selection.rank_end, rule.relegation_path))
        elif (selection.selection_method, selection.aggregation_scope) in _LOWEST_RULES:
            lowest.append((rule, key))
        else:
            unsupported.append(key)
    ladders, issue = [], None
    if lowest:
        ladders, left_out, issue = _lowest_ladders(lowest, allocation, annual, average, names)
        unsupported.extend(left_out)
    if zones:
        if rules.grouping_method != GroupingMethod.LEAGUE_WIDE:
            unsupported.append("retention:grouped_table")
        else:
            ladders.append(_rank_zone_ladder(zones, ranks, tournament))
    return ladders, unsupported, issue


def _closest(team, rivals, gap_of, horizon_of):
    """The rival that needs the smallest share of its horizon; a closed horizon is decided."""
    def share(rival):
        horizon = horizon_of(rival)
        return max(gap_of(rival), 0.0) / horizon if horizon > 0 else float("inf")
    candidates = [rival for rival in rivals if rival != team]
    return min(candidates, key=lambda rival: (share(rival), gap_of(rival), rival), default=None)


def _promotion_to_pass(challenger, defender, maximum, remaining, metric):
    """First strict pass in the primary metric, changing only the challenging club."""
    points, played = challenger.points, challenger.games_played
    if metric == StandingsMetric.WIN_PERCENTAGE:
        defender_games = defender.games_played
        if not played or not defender_games:
            return None
        target = Fraction(str(defender.points)) / defender_games
        if Fraction(str(points)) / played > target:
            return None
        for wins in range(1, remaining + 1):
            projected = Fraction(str(points + wins * maximum)) / (played + wins)
            if projected > target:
                return wins * maximum, wins
        return None

    gap = defender.points - points
    if gap < 0:
        return None
    gain = floor(gap) + 1
    games = ceil(gain / maximum)
    return (gain, games) if games <= remaining else None


def _ladder_boundaries(team, ladder: _Ladder, phase_after=None) -> list[Boundary]:
    table = ladder.table
    # A club outside the ladder, such as one an earlier relegation rule already takes down, has no boundary on it.
    if team not in table.points or team not in ladder.population:
        return []
    held = ladder.held(team)
    boundaries = []
    # Defend what was won through the table: a tournament winner keeps its place whatever the table says.
    if held is not None and team in ladder.table_holders[held]:
        safe = set().union(*ladder.holders[:held + 1])
        rivals = [name for name in ladder.population if name not in safe and name in table.points]
        def gap(rival):
            return table.gap(rival, team)

        next_results = ladder.outcomes[held + 1:]
        if phase_after is None:
            # For a simple ladder, the alternative is the next place in the team's table.
            lower = range(held + 1, len(ladder.outcomes))
            worse = next((ladder.outcomes[i] for i in lower if ladder.table_holders[i]), SportingOutcome.NO_BERTH)
            threats = {worse: rivals}
        else:
            threats = {}
            for rival in rivals:
                worse = phase_after(team, rival, ladder.outcomes[held])
                if worse is None and table.horizon(rival) <= max(gap(rival), 0.0):
                    continue
                if worse is None or worse == SportingOutcome.NO_BERTH or worse in next_results:
                    threats.setdefault(worse, []).append(rival)
        for worse, challengers in threats.items():
            rival = _closest(team, challengers, gap, table.horizon)
            if rival is None:
                continue
            boundaries.append(Boundary(
                ladder.objective_type, DEFEND, ladder.outcomes[held], worse, rival,
                gap(rival), table.horizon(rival), table.name, table.value(rival),
            ))
    better = range((held if held is not None else len(ladder.outcomes)) - 1, -1, -1)
    target = next((i for i in better if ladder.table_holders[i]), None)
    if target is not None:
        holders = [name for name in ladder.table_holders[target] if name in table.points]
        rival = _closest(team, holders, lambda r: table.gap(team, r), lambda r: table.horizon(team))
        if rival is not None:
            worse = ladder.outcomes[held] if held is not None else SportingOutcome.NO_BERTH
            boundaries.append(Boundary(
                ladder.objective_type, CHASE, ladder.outcomes[target], worse, rival,
                table.gap(team, rival), table.horizon(team), table.name, table.value(rival),
            ))
    return boundaries


def fixture_boundaries(
    team_names: Iterable[str],
    standings: Mapping[str, Mapping],
    rules: CompetitionRules,
    berth_allocation: BerthAllocation | None,
    *,
    games_per_team: int,
    match_records=None,
) -> dict[str, TeamBoundaries]:
    """The boundaries of every named team, preparing the shared tables and ladders once."""
    team_names = tuple(team_names)
    measures = {name: standing_measures(row) for name, row in standings.items()}
    rows = {name: row for name, row in standings.items() if measures[name] is not None}
    result = {name: TeamBoundaries(issue="MISSING_TEAM_STANDING") for name in team_names if name not in rows}
    if any(rule.status == RuleStatus.PENDING for rule in rules.objectives or ()):
        # A boundary still being configured cannot be left out silently.
        result.update({name: TeamBoundaries(issue="UNRESOLVED_OBJECTIVE_BOUNDARY")
                       for name in team_names if name not in result})
    teams = [name for name in team_names if name not in result]
    if not teams:
        return result

    maximum = rules.scoring.maximum_per_game
    remaining = {name: float(max(games_per_team - measures[name].games_played, 0)) for name in rows}
    tournament = _Table(TOURNAMENT_TABLE, {name: measures[name].points for name in rows}, remaining, maximum)
    groups_by_team = {name: _groups(name, row, rules) for name, row in rows.items()}
    identities = {name: standing_identity(row, name) for name, row in rows.items()}
    names_by_identity = {identity: name for name, identity in identities.items()}
    # Clubs of a foreign table keep the event's names; a club absent from the event keeps its own.
    foreign_names = {
        **{row.participant: row.name for row in (berth_allocation.table if berth_allocation is not None else None) or ()},
        **names_by_identity,
    }
    annual = _annual_table(rules, berth_allocation, remaining, foreign_names, maximum)
    average = _average_table(berth_allocation, annual, foreign_names)
    ranks = {name: measures[name].rank for name in rows}
    retention, unsupported, retention_issue = _retention_ladders(
        rules, berth_allocation, ranks, tournament, annual, average, foreign_names,
    )

    declared = build_qualification_rules(rules)
    expects_external = declared is not None and bool(declared.table_berths or declared.tournament_berths)
    expects_phase = declared is not None and bool(declared.phase_berths)
    berth_sets = []
    external_unsupported = []
    phase_after = None
    if berth_allocation is not None:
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
                external_unsupported.append(f"external:season_aggregate:{annual}")
                external, expects_external = [], False
            else:
                external_table = annual
                external_groups = {name: frozenset() for name in annual.points}
        berth_sets = [
            (external, ObjectiveType.COMPETITION_QUALIFICATION, expects_external, external_table, external_groups),
            (phase, ObjectiveType.PHASE_QUALIFICATION, expects_phase, tournament, groups_by_team),
        ]
        if rules.protect_wild_card_fallback and phase and expects_phase:
            identity = phase[0].source
            metric = rules.standings.primary_metric

            @cache
            def reallocate_phase(rival, gain, games):
                measure = measures[rival]
                points, played = measure.points + gain, measure.games_played + games
                updated = dict(rows[rival], points=points, games_played=played)
                if metric == StandingsMetric.WIN_PERCENTAGE:
                    updated.update(wins=int(points / maximum), pct=points / maximum / played)
                return allocate_phase_berths_from_standings(
                    declared.phase_berths, rules, identity, {**rows, rival: updated}, match_records,
                )

            def phase_after(team, rival, current):
                promotion = _promotion_to_pass(
                    measures[rival], measures[team], maximum, int(remaining[rival]), metric,
                )
                if promotion is None:
                    return current
                scenario = reallocate_phase(rival, *promotion)
                participant = identities[team]
                for berth in scenario:
                    if berth.participant == participant:
                        return berth.destination
                # A missing or pending slot in this population does not establish elimination.
                groups = groups_by_team[team]
                relevant = [b for b in scenario if b.ranking_group is None or b.ranking_group.casefold() in groups]
                expected = sum(b.ranking_group is None or b.ranking_group.casefold() in groups for b in phase)
                if expected and len(relevant) == expected and all(b.participant is not None for b in relevant):
                    return SportingOutcome.NO_BERTH
                return None
    unsupported = (*external_unsupported, *unsupported)

    for team in teams:
        if berth_allocation is None:
            if expects_external or expects_phase:
                result[team] = TeamBoundaries(issue="MISSING_BERTH_ALLOCATION")
                continue
        elif identities[team] is None:
            result[team] = TeamBoundaries(issue="MISSING_PARTICIPANT_IDENTITY")
            continue
        ladders, issue = [], None
        for berths, objective_type, expected, table, groups in berth_sets:
            if not berths and not expected:
                continue
            ladder, issue = _berth_ladder(
                berths, objective_type, groups.get(team, frozenset()), names_by_identity, groups, table,
            )
            if issue is not None:
                break
            ladders.append(ladder)
        issue = issue or retention_issue
        if issue is not None:
            result[team] = TeamBoundaries(unsupported=tuple(external_unsupported), issue=issue)
            continue
        boundaries = [
            boundary for ladder in (*ladders, *retention)
            for boundary in _ladder_boundaries(
                team, ladder, phase_after if ladder.objective_type == ObjectiveType.PHASE_QUALIFICATION else None,
            )
        ]
        team_unsupported = unsupported
        if any(boundary.worse_outcome is None for boundary in boundaries):
            team_unsupported = (*unsupported, f"phase:{UNRESOLVED_WILD_CARD_FALLBACK}")
        result[team] = TeamBoundaries(tuple(boundaries), team_unsupported)
    return result


def team_boundaries(
    team_name: str,
    standings: Mapping[str, Mapping],
    rules: CompetitionRules,
    berth_allocation: BerthAllocation | None,
    *,
    games_per_team: int,
    match_records=None,
) -> TeamBoundaries:
    """Every boundary of ``team_name`` on the competition's ladders, or why one is undetermined."""
    return fixture_boundaries(
        (team_name,), standings, rules, berth_allocation, games_per_team=games_per_team, match_records=match_records,
    )[team_name]


__all__ = [
    "Boundary", "CHASE", "DEFEND", "Outcome", "TeamBoundaries", "fixture_boundaries", "outcome_label",
    "team_boundaries",
]
