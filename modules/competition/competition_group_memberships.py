"""Validate the complete participant draw before any memberships are published."""

from dataclasses import dataclass, field
from string import ascii_uppercase

from .competitive_rules import CompetitionRules
from .rule_terms import GroupingMethod, RankingScope, SelectionMethod


@dataclass(frozen=True)
class Membership:
    group: str
    division: str | None = None


@dataclass
class SeasonGroups:
    groups: dict[str, list[int]] = field(default_factory=dict)
    divisions: dict[str, list[int]] = field(default_factory=dict)


def _index(tables: dict[str, list[int]], size: int | None) -> dict[int, str]:
    index = {}
    for name, teams in tables.items():
        if not teams or (size and len(teams) != size):
            raise ValueError(f"Invalid size for {name}: {len(teams)}")
        for team in teams:
            if team in index:
                raise ValueError(f"Duplicate participant {team} in {index[team]} and {name}")
            index[team] = name
    return index


def _parent_size(draw: SeasonGroups, profile: CompetitionRules, year: int, total: int | None) -> int | None:
    """An older edition may have known conference sizes but no configured schedule length."""
    selections = [rule.rank_selection for rule in profile.objectives or ()]
    if profile.grouping_method == GroupingMethod.SEASON_GROUPS:
        sizes = {s.group_size for s in selections if s.ranking_scope == RankingScope.GROUP and s.group_size}
        if not total or len(sizes) != 1:
            raise ValueError(f"Missing group format for {year}")
        size = sizes.pop()
        expected = {f"Group {letter}" for letter in ascii_uppercase[:total // size]}
        if draw.groups.keys() != expected:
            raise ValueError(f"Expected {sorted(expected)} for {year}, received {sorted(draw.groups)}")
        return size

    if len(draw.groups) != 2:
        raise ValueError(f"Expected two conferences or leagues for {year}")
    if profile.grouping_method == GroupingMethod.DIVISION:
        # Unequal conferences. The division sizes are specified by the qualification rules.
        return None
    if total:
        return total // len(draw.groups)
    for selection in selections:
        if selection.ranking_scope in (RankingScope.CONFERENCE, RankingScope.LEAGUE) and selection.group_size:
            return selection.group_size
        if selection.selection_method == SelectionMethod.DIVISION_WINNERS:
            return selection.places * profile.division_size
    raise ValueError(f"Missing conference size for {year}")


def validate_season_groups(
    draw: SeasonGroups, profile: CompetitionRules, year: int,
) -> dict[int, Membership]:
    """Both levels must cover the same roster, with one parent per division."""
    total = profile.resolve_standings_format(year, "regular_season").number_of_teams
    size = _parent_size(draw, profile, year, total)
    groups = _index(draw.groups, size)
    if total and len(groups) != total:
        raise ValueError(f"Expected {total} participants for {year}, received {len(groups)}")
    if profile.grouping_method == GroupingMethod.DIVISION:
        selections = (rule.rank_selection for rule in profile.objectives or ())
        quotas = {s.ranking_group: s.group_size for s in selections if s.ranking_scope == RankingScope.DIVISION}
        if {name: len(teams) for name, teams in draw.divisions.items()} != quotas:
            raise ValueError(f"Divisions do not match the configured sizes for {year}: {quotas}")
    elif not profile.division_size:
        if draw.divisions:
            raise ValueError(f"Unexpected divisions for {year}")
        return {team: Membership(group) for team, group in groups.items()}

    divisions = _index(draw.divisions, profile.division_size)
    if groups.keys() != divisions.keys():
        raise ValueError("Division and parent rosters differ")
    for name, teams in draw.divisions.items():
        parents = {groups[team] for team in teams}
        if len(parents) != 1:
            raise ValueError(f"Division {name} spans multiple groups")
    return {team: Membership(group, divisions[team]) for team, group in groups.items()}
