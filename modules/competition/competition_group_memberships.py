"""Validate the complete participant draw before any memberships are published."""

from dataclasses import dataclass, field

from .competitive_rules import CompetitionRules


@dataclass(frozen=True)
class Membership:
    group: str
    division: str | None = None


@dataclass
class SeasonGroups:
    groups: dict[str, list[int]] = field(default_factory=dict)
    divisions: dict[str, list[int]] = field(default_factory=dict)


def _index(tables: dict[str, list[int]], sizes: int | tuple[tuple[str, int], ...]) -> dict[int, str]:
    expected = dict.fromkeys(tables, sizes) if isinstance(sizes, int) else dict(sizes)
    actual = {name: len(teams) for name, teams in tables.items()}
    if actual != expected:
        raise ValueError(f"Expected group sizes {expected}, received {actual}")
    index = {}
    for name, teams in tables.items():
        for team in teams:
            if team in index:
                raise ValueError(f"Duplicate participant {team} in {index[team]} and {name}")
            index[team] = name
    return index


def validate_season_groups(
    draw: SeasonGroups, profile: CompetitionRules, year: int,
) -> dict[int, Membership]:
    """Both levels must cover the same roster, with one parent per division."""
    structure = profile.group_structure
    if structure is None:
        raise ValueError(f"Unexpected groups for {year}")
    groups = _index(draw.groups, structure.group_sizes)
    total = profile.resolve_standings_format(year, "regular_season").number_of_teams
    if total and len(groups) != total:
        raise ValueError(f"Expected {total} participants for {year}, received {len(groups)}")
    divisions = _index(draw.divisions, structure.division_sizes)
    if not profile.has_divisions:
        return {team: Membership(group) for team, group in groups.items()}

    if groups.keys() != divisions.keys():
        raise ValueError("Division and parent rosters differ")
    for name, teams in draw.divisions.items():
        parents = {groups[team] for team in teams}
        if len(parents) != 1:
            raise ValueError(f"Division {name} spans multiple groups")
    return {team: Membership(group, divisions[team]) for team, group in groups.items()}
