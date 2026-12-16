"""Team memberships in each competition's conferences, divisions, leagues and groups."""

from __future__ import annotations

from string import ascii_uppercase
from typing import TYPE_CHECKING

from modules.competition.rule_terms import GroupingMethod, RankingScope

if TYPE_CHECKING:
    from modules.competition.competitive_rules import CompetitionRules

NBA_EASTERN_CONFERENCE = {
    "Atlanta Hawks",
    "Boston Celtics",
    "Brooklyn Nets",
    "Charlotte Hornets",
    "Chicago Bulls",
    "Cleveland Cavaliers",
    "Detroit Pistons",
    "Indiana Pacers",
    "Miami Heat",
    "Milwaukee Bucks",
    "New York Knicks",
    "Orlando Magic",
    "Philadelphia 76ers",
    "Toronto Raptors",
    "Washington Wizards",
}

NBA_WESTERN_CONFERENCE = {
    "Dallas Mavericks",
    "Denver Nuggets",
    "Golden State Warriors",
    "Houston Rockets",
    "Los Angeles Clippers",
    "Los Angeles Lakers",
    "Memphis Grizzlies",
    "Minnesota Timberwolves",
    "New Orleans Pelicans",
    "Oklahoma City Thunder",
    "Phoenix Suns",
    "Portland Trail Blazers",
    "Sacramento Kings",
    "San Antonio Spurs",
    "Utah Jazz",
}

NFL_AFC = {
    "Baltimore Ravens",
    "Buffalo Bills",
    "Cincinnati Bengals",
    "Cleveland Browns",
    "Denver Broncos",
    "Houston Texans",
    "Indianapolis Colts",
    "Jacksonville Jaguars",
    "Kansas City Chiefs",
    "Las Vegas Raiders",
    "Los Angeles Chargers",
    "Miami Dolphins",
    "New England Patriots",
    "New York Jets",
    "Pittsburgh Steelers",
    "Tennessee Titans",
}

NFL_NFC = {
    "Arizona Cardinals",
    "Atlanta Falcons",
    "Carolina Panthers",
    "Chicago Bears",
    "Dallas Cowboys",
    "Detroit Lions",
    "Green Bay Packers",
    "Los Angeles Rams",
    "Minnesota Vikings",
    "New Orleans Saints",
    "New York Giants",
    "Philadelphia Eagles",
    "San Francisco 49ers",
    "Seattle Seahawks",
    "Tampa Bay Buccaneers",
    "Washington Commanders",
}

MLB_AMERICAN_LEAGUE = {
    "Baltimore Orioles",
    "Boston Red Sox",
    "Chicago White Sox",
    "Cleveland Guardians",
    "Detroit Tigers",
    "Houston Astros",
    "Kansas City Royals",
    "Los Angeles Angels",
    "Minnesota Twins",
    "New York Yankees",
    "Athletics",
    "Oakland Athletics",
    "Seattle Mariners",
    "Tampa Bay Rays",
    "Texas Rangers",
    "Toronto Blue Jays",
}

MLB_NATIONAL_LEAGUE = {
    "Arizona Diamondbacks",
    "Atlanta Braves",
    "Chicago Cubs",
    "Cincinnati Reds",
    "Colorado Rockies",
    "Los Angeles Dodgers",
    "Miami Marlins",
    "Milwaukee Brewers",
    "New York Mets",
    "Philadelphia Phillies",
    "Pittsburgh Pirates",
    "San Diego Padres",
    "San Francisco Giants",
    "St. Louis Cardinals",
    "Washington Nationals",
}

NHL_EASTERN_CONFERENCE = {
    "Boston Bruins",
    "Buffalo Sabres",
    "Carolina Hurricanes",
    "Columbus Blue Jackets",
    "Detroit Red Wings",
    "Florida Panthers",
    "Montréal Canadiens",
    "New Jersey Devils",
    "New York Islanders",
    "New York Rangers",
    "Ottawa Senators",
    "Philadelphia Flyers",
    "Pittsburgh Penguins",
    "Tampa Bay Lightning",
    "Toronto Maple Leafs",
    "Washington Capitals",
}

NHL_WESTERN_CONFERENCE = {
    "Anaheim Ducks",
    "Calgary Flames",
    "Chicago Blackhawks",
    "Colorado Avalanche",
    "Dallas Stars",
    "Edmonton Oilers",
    "Los Angeles Kings",
    "Minnesota Wild",
    "Nashville Predators",
    "San Jose Sharks",
    "Seattle Kraken",
    "St. Louis Blues",
    "Utah Mammoth",
    "Vancouver Canucks",
    "Vegas Golden Knights",
    "Winnipeg Jets",
}


# Current memberships verified against the league publications linked in
# docs/competition/standings-audit.md. Names match the stored event identities.
_STATIC_GROUPS = {
    GroupingMethod.NBA_CONFERENCE: {"Eastern": NBA_EASTERN_CONFERENCE, "Western": NBA_WESTERN_CONFERENCE},
    GroupingMethod.NFL_CONFERENCE: {"AFC": NFL_AFC, "NFC": NFL_NFC},
    GroupingMethod.MLB_LEAGUE: {"AL": MLB_AMERICAN_LEAGUE, "NL": MLB_NATIONAL_LEAGUE},
    GroupingMethod.NHL_CONFERENCE: {"Eastern": NHL_EASTERN_CONFERENCE, "Western": NHL_WESTERN_CONFERENCE},
    GroupingMethod.NBA_DIVISION: {
        "Atlantic": ("Boston Celtics", "Brooklyn Nets", "New York Knicks", "Philadelphia 76ers", "Toronto Raptors"),
        "Central": ("Chicago Bulls", "Cleveland Cavaliers", "Detroit Pistons", "Indiana Pacers", "Milwaukee Bucks"),
        "Southeast": ("Atlanta Hawks", "Charlotte Hornets", "Miami Heat", "Orlando Magic", "Washington Wizards"),
        "Northwest": ("Denver Nuggets", "Minnesota Timberwolves", "Oklahoma City Thunder", "Portland Trail Blazers", "Utah Jazz"),
        "Pacific": ("Golden State Warriors", "Los Angeles Clippers", "LA Clippers", "Los Angeles Lakers", "Phoenix Suns", "Sacramento Kings"),
        "Southwest": ("Dallas Mavericks", "Houston Rockets", "Memphis Grizzlies", "New Orleans Pelicans", "San Antonio Spurs"),
    },
    GroupingMethod.MLB_DIVISION: {
        "AL East": ("Baltimore Orioles", "Boston Red Sox", "New York Yankees", "Tampa Bay Rays", "Toronto Blue Jays"),
        "AL Central": ("Chicago White Sox", "Cleveland Guardians", "Detroit Tigers", "Kansas City Royals", "Minnesota Twins"),
        "AL West": ("Houston Astros", "Los Angeles Angels", "Athletics", "Oakland Athletics", "Seattle Mariners", "Texas Rangers"),
        "NL East": ("Atlanta Braves", "Miami Marlins", "New York Mets", "Philadelphia Phillies", "Washington Nationals"),
        "NL Central": ("Chicago Cubs", "Cincinnati Reds", "Milwaukee Brewers", "Pittsburgh Pirates", "St. Louis Cardinals"),
        "NL West": ("Arizona Diamondbacks", "Colorado Rockies", "Los Angeles Dodgers", "San Diego Padres", "San Francisco Giants"),
    },
    GroupingMethod.NFL_DIVISION: {
        "AFC East": ("Buffalo Bills", "Miami Dolphins", "New England Patriots", "New York Jets"),
        "AFC North": ("Baltimore Ravens", "Cincinnati Bengals", "Cleveland Browns", "Pittsburgh Steelers"),
        "AFC South": ("Houston Texans", "Indianapolis Colts", "Jacksonville Jaguars", "Tennessee Titans"),
        "AFC West": ("Denver Broncos", "Kansas City Chiefs", "Las Vegas Raiders", "Los Angeles Chargers"),
        "NFC East": ("Dallas Cowboys", "New York Giants", "Philadelphia Eagles", "Washington Commanders"),
        "NFC North": ("Chicago Bears", "Detroit Lions", "Green Bay Packers", "Minnesota Vikings"),
        "NFC South": ("Atlanta Falcons", "Carolina Panthers", "New Orleans Saints", "Tampa Bay Buccaneers"),
        "NFC West": ("Arizona Cardinals", "Los Angeles Rams", "San Francisco 49ers", "Seattle Seahawks"),
    },
    GroupingMethod.NHL_DIVISION: {
        "Atlantic": (
            "Boston Bruins", "Buffalo Sabres", "Detroit Red Wings", "Florida Panthers", "Montréal Canadiens",
            "Ottawa Senators", "Tampa Bay Lightning", "Toronto Maple Leafs",
        ),
        "Metropolitan": (
            "Carolina Hurricanes", "Columbus Blue Jackets", "New Jersey Devils", "New York Islanders",
            "New York Rangers", "Philadelphia Flyers", "Pittsburgh Penguins", "Washington Capitals",
        ),
        "Central": (
            "Chicago Blackhawks", "Colorado Avalanche", "Dallas Stars", "Minnesota Wild",
            "Nashville Predators", "St. Louis Blues", "Utah Mammoth", "Winnipeg Jets",
        ),
        "Pacific": (
            "Anaheim Ducks", "Calgary Flames", "Edmonton Oilers", "Los Angeles Kings",
            "San Jose Sharks", "Seattle Kraken", "Vancouver Canucks", "Vegas Golden Knights",
        ),
    },
    GroupingMethod.MLS_CONFERENCE: {
        "Eastern": (
            "Atlanta United", "Charlotte FC", "Chicago Fire", "Columbus Crew", "DC United",
            "FC Cincinnati", "Inter Miami CF", "CF Montréal", "Nashville SC",
            "New England Revolution", "New York City FC", "New York Red Bulls",
            "Orlando City SC", "Philadelphia Union", "Toronto FC",
        ),
        "Western": (
            "Austin FC", "Colorado Rapids", "FC Dallas", "Houston Dynamo", "LA Galaxy",
            "Los Angeles FC", "Minnesota United", "Portland Timbers", "Real Salt Lake",
            "San Diego FC", "San Jose Earthquakes", "Seattle Sounders FC",
            "Sporting Kansas City", "St.Louis City", "Vancouver Whitecaps",
        ),
    },
    GroupingMethod.AHL_DIVISION: {
        "Atlantic": (
            "Charlotte Checkers", "Hartford Wolf Pack", "Hershey Bears",
            "Lehigh Valley Phantoms", "Providence Bruins", "Springfield Thunderbirds",
            "Wilkes Barre-Scranton Penguins", "Wilkes-Barre/Scranton Penguins",
        ),
        "North": (
            "Belleville Senators", "Cleveland Monsters", "Hamilton Hammers", "Laval Rocket",
            "Rochester Americans", "Syracuse Crunch", "Toronto Marlies", "Utica Comets",
        ),
        "Central": (
            "Chicago Wolves", "Grand Rapids Griffins", "Iowa Wild", "Manitoba Moose",
            "Milwaukee Admirals", "Rockford IceHogs", "Texas Stars",
        ),
        "Pacific": (
            "Abbotsford Canucks", "Bakersfield Condors", "Calgary Wranglers",
            "Coachella Valley Firebirds", "Colorado Eagles", "Henderson Silver Knights",
            "Ontario Reign", "San Diego Gulls", "San Jose Barracuda", "Tucson Roadrunners",
        ),
    },
}
AHL_CONFERENCE_BY_DIVISION = {
    "Atlantic": "Eastern", "North": "Eastern", "Central": "Western", "Pacific": "Western",
}
_STATIC_GROUP_INDEX = {
    method: {team.casefold(): group for group, teams in groups.items() for team in teams}
    for method, groups in _STATIC_GROUPS.items()
}


def validate_season_groups(
    groups: list[tuple[str, list[int]]], profile: CompetitionRules, year: int,
) -> dict[int, str]:
    """Validate a whole draw before indexing it. Repeated teams or tables are ambiguous."""
    sizes = {rule.rank_selection.group_size for rule in profile.objectives or ()
             if rule.rank_selection.ranking_scope == RankingScope.GROUP and rule.rank_selection.group_size}
    total = profile.resolve_standings_format(year, "regular_season").number_of_teams
    if len(sizes) != 1 or not total:
        raise ValueError(f"Missing group format for {year}")
    size = sizes.pop()
    expected = [f"Group {letter}" for letter in ascii_uppercase[:total // size]]
    names = sorted(name for name, _ in groups)
    if len(expected) * size != total or names != expected:
        raise ValueError(f"Expected {expected} for {year}, received {names}")
    memberships = {}
    for name, teams in groups:
        if len(teams) != size:
            raise ValueError(f"{name} requires {size} teams, received {len(teams)}")
        for team_id in teams:
            if team_id in memberships:
                raise ValueError(f"Duplicate participant {team_id} in {memberships[team_id]} and {name}")
            memberships[team_id] = name
    return memberships


def get_team_group(team_name: str, grouping_method: GroupingMethod) -> str | None:
    """Resolve a static conference, division or league. Seasonal groups come from match records."""

    index = _STATIC_GROUP_INDEX.get(grouping_method)
    return index.get(team_name.casefold()) if index else None
