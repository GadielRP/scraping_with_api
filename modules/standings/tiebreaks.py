"""Branching tiebreak procedures which cannot be represented by one sort key.

All inputs come from the already loaded regular-season matches. No repositories,
network calls, qualification projections or invented last-resort ordering.
"""


from collections import defaultdict
from datetime import datetime, timezone
from fractions import Fraction
from functools import partial

from modules.competition.rule_terms import RankingIssue, RankingMetric
from modules.competition.standings_policies import MLB_SECOND_HALF_START


class TieBreakRecords:
    """One indexed view of the match records used by the three procedures."""

    def __init__(self, matches, scoring, rows):
        self.groups = {team: row.get("league") or row.get("conference") or row.get("group")
                       for team, row in rows.items()}
        self.divisions = {team: row.get("division") for team, row in rows.items()}
        self.games = defaultdict(list)
        self.starts_at = defaultdict(list)
        for match in matches:
            home, away = match["home_team"], match["away_team"]
            hs, aws = match["home_score"], match["away_score"]
            winner = match.get("winner") or ("1" if hs > aws else "2" if aws > hs else "X")
            overtime = match.get("result_subtype") in {"OT", "SO"}
            win = scoring.overtime_win if overtime else scoring.regulation_win
            loss = scoring.overtime_loss if overtime else scoring.loss
            maximum = Fraction(str(scoring.maximum_per_game))
            home_win = Fraction(str(scoring.draw if winner == "X" else win if winner == "1" else loss)) / maximum
            away_win = Fraction(str(scoring.draw if winner == "X" else win if winner == "2" else loss)) / maximum
            self.games[home].append((away, home_win, hs, aws))
            self.games[away].append((home, away_win, aws, hs))
            for side, team in (("home", home), ("away", away)):
                if team not in rows:
                    self.groups[team] = match.get(f"{side}_group")
                    self.divisions[team] = match.get(f"{side}_division")
                self.starts_at[team].append(match.get("startTimestamp"))

    def against(self, team, opponents=None):
        return [game for game in self.games[team] if opponents is None or game[0] in opponents]

    def percentage(self, team, opponents=None):
        games = self.against(team, opponents)
        return sum((game[1] for game in games), Fraction(0)) / len(games) if games else Fraction(0)

    def group_members(self, group):
        return {team for team, value in self.groups.items() if value == group}

    def division_members(self, division):
        return {team for team, value in self.divisions.items() if value == division}

    def net_points(self, team, opponents=None):
        return sum(scored - allowed for _, _, scored, allowed in self.against(team, opponents))


OFFICIAL_TIEBREAK_UNRESOLVED = RankingIssue.OFFICIAL_TIEBREAK_UNRESOLVED


def _resolve(names, criteria_factory, exhausted=OFFICIAL_TIEBREAK_UNRESOLVED):
    """Reapply the procedure to remaining tied clubs after a partial split.

    ``exhausted`` is the reason when every criterion leaves clubs level; ``None``
    leaves a legitimate tie, as in a table that has not reached the closing steps.
    """
    if len(names) == 1:
        return [(names, None)]
    for compare in criteria_factory(names):
        values, reason = compare()
        if reason:
            return [(names, reason)]
        buckets = defaultdict(list)
        for name in names:
            buckets[values[name]].append(name)
        if len(buckets) > 1:
            return [cluster for value in sorted(buckets, reverse=True)
                    for cluster in _resolve(buckets[value], criteria_factory, exhausted)]
    return [(names, exhausted)]


def _comparison(names, measure):
    def compare():
        values = {team: measure(team) for team in names}
        return values, None
    return compare


def _unavailable(reason):
    return lambda: ({}, reason)


def nba_tiebreak(names, records, *, closing=True):
    """NBA two-/multi-team orders, including division winners and eligible teams.

    In season the same procedure uses the current records (division leaders and the
    10 best records per conference); clubs level after every step share the place,
    while at the close they wait for the official drawing.
    """
    exhausted = OFFICIAL_TIEBREAK_UNRESOLVED if closing else None

    group = records.groups.get
    division = records.divisions.get

    def eligible(conference):
        members = records.group_members(conference)
        percentages = sorted((records.percentage(team) for team in members), reverse=True)
        cutoff = percentages[min(9, len(percentages) - 1)] if percentages else Fraction(0)
        return {team for team in members if records.percentage(team) >= cutoff}

    def division_winner(team):
        members = records.division_members(division(team))
        best = max((records.percentage(name) for name in members), default=Fraction(0))
        leaders = [name for name in members if records.percentage(name) == best]
        if team not in leaders:
            return 0
        resolved = _resolve(leaders, lambda tied: criteria(tied, choosing_division=True), exhausted)
        first, reason = resolved[0]
        # In season, clubs level for the division lead after every step all count as leaders.
        return None if reason or (closing and len(first) > 1) else int(team in first)

    def criteria(tied, choosing_division=False):
        h2h = _comparison(tied, lambda team: records.percentage(team, tied))
        if any(not group(team) or not division(team) for team in tied):
            return ([h2h] if len(tied) == 2 else []) + [_unavailable(RankingIssue.MISSING_NBA_GROUP_MEMBERSHIP)]

        def leaders():
            values = {team: division_winner(team) for team in tied}
            return values, "UNRESOLVED_NBA_DIVISION_WINNER" if None in values.values() else None

        sequence = []
        if len(tied) == 2:
            sequence.append(h2h)
        if not choosing_division:
            sequence.append(leaders)
        if len(tied) > 2:
            sequence.append(h2h)
        if len({division(team) for team in tied}) == 1:
            sequence.append(_comparison(tied, lambda team: records.percentage(team, records.division_members(division(team)))))
        sequence.extend((
            _comparison(tied, lambda team: records.percentage(team, records.group_members(group(team)))),
            _comparison(tied, lambda team: records.percentage(team, eligible(group(team)))),
        ))
        if len(tied) == 2:
            def opposite_conference(team):
                others = {name for name in records.groups.values() if name and name != group(team)}
                opponents = {opponent for other in others for opponent in eligible(other)}
                return records.percentage(team, opponents)

            sequence.append(_comparison(tied, opposite_conference))
        sequence.append(_comparison(tied, records.net_points))
        return sequence

    return _resolve(list(names), criteria, exhausted)


def _mlb_second_half(tied, records):
    """Compare intraleague results after the break, then add games in reverse order."""
    games = {}
    for team in tied:
        league = records.groups.get(team)
        games[team] = [
            (timestamp, opponent, result)
            for (opponent, result, _, _), timestamp in zip(records.games[team], records.starts_at[team], strict=True)
            if records.groups.get(opponent) == league
        ]
    timestamps = [timestamp for visits in games.values() for timestamp, _, _ in visits]
    if not timestamps or None in timestamps:
        yield {}, RankingIssue.MISSING_ALL_STAR_BREAK_BOUNDARY
        return
    years = {datetime.fromtimestamp(timestamp, timezone.utc).year for timestamp in timestamps}
    boundary = MLB_SECOND_HALF_START.get(next(iter(years))) if len(years) == 1 else None
    if boundary is None:
        yield {}, RankingIssue.MISSING_ALL_STAR_BREAK_BOUNDARY
        return
    cutoff = datetime.combine(boundary, datetime.min.time(), tzinfo=timezone.utc).timestamp()
    totals, counts, before = {}, {}, {}
    for team, visits in games.items():
        after = [result for timestamp, _, result in visits if timestamp >= cutoff]
        totals[team], counts[team] = sum(after, Fraction(0)), len(after)
        before[team] = [result for timestamp, opponent, result in sorted(visits)
                        if timestamp < cutoff and (len(tied) == 2 or opponent not in tied)]
    while all(counts.values()):
        yield {team: totals[team] / counts[team] for team in tied}, None
        if not all(before.values()):
            return
        for team in tied:
            totals[team] += before[team].pop()
            counts[team] += 1


def mlb_tiebreak(names, records, *, closing=True):
    """Two-/three-/four-club orders; the All-Star-break step belongs to the closing projection."""
    def criteria(tied):
        if len(tied) > 4:
            yield _unavailable(RankingIssue.UNIMPLEMENTED_MLB_FIVE_PLUS_TEAM_PROCEDURE)
            return
        if any(not records.divisions.get(team) or not records.groups.get(team) for team in tied):
            yield _comparison(tied, lambda team: records.percentage(team, tied))
            yield _unavailable(RankingIssue.MISSING_MLB_GROUP_MEMBERSHIP)
            return
        def beats_each(team):
            return int(all(records.against(team, {opponent}) and records.percentage(team, {opponent}) > Fraction(1, 2)
                           for opponent in tied if opponent != team))

        if len(tied) > 2:
            yield _comparison(tied, beats_each)
        yield from (
            _comparison(tied, lambda team: records.percentage(team, tied)),
            _comparison(tied, lambda team: records.percentage(team, records.division_members(records.divisions.get(team)))),
            _comparison(tied, lambda team: records.percentage(team, records.group_members(records.groups.get(team)))),
        )
        if closing:
            for result in _mlb_second_half(tied, records):
                yield lambda result=result: result
    exhausted = OFFICIAL_TIEBREAK_UNRESOLVED if closing else None
    remaining, ranked = list(names), []
    while remaining:
        first, reason = _resolve(remaining, criteria, exhausted)[0]
        if reason or len(first) != 1:
            return ranked + [(remaining, reason or exhausted)]
        ranked.append((list(first), None))
        remaining.remove(first[0])
    return ranked


def nfl_tiebreak(names, records, *, closing=True):
    """Division and wild-card procedures; advance one club, then restart.

    In season every step runs on the current records, as in the published standings;
    a tie still level after net points is shared, since net touchdowns are not stored.
    """
    exhausted = OFFICIAL_TIEBREAK_UNRESOLVED if closing else None
    division = records.divisions.get
    conference = records.groups.get

    def opponent_strength(team, victories_only):
        opponents = [opponent for opponent, win, _, _ in records.games[team]
                     if not victories_only or win == 1]
        games = [game for opponent in opponents for game in records.games[opponent]]
        return sum((game[1] for game in games), Fraction(0)) / len(games) if games else Fraction(0)

    def combined_rank(team, same_conference):
        members = records.group_members(conference(team)) if same_conference else set(records.games)
        scored = {name: sum(game[2] for game in records.games[name]) for name in members}
        allowed = {name: sum(game[3] for game in records.games[name]) for name in members}
        return -(2 + sum(value > scored[team] for value in scored.values())
                 + sum(value < allowed[team] for value in allowed.values()))

    def criteria(tied):
        if any(not division(team) or not conference(team) for team in tied):
            return [_unavailable(RankingIssue.MISSING_NFL_GROUP_MEMBERSHIP)]
        same_division = len({division(team) for team in tied}) == 1
        common = set.intersection(*(set(game[0] for game in records.games[team]) for team in tied))
        common_metric = _comparison(tied, lambda team: records.percentage(team, common))
        conf_metric = _comparison(tied, lambda team: records.percentage(team, records.group_members(conference(team))))
        def sweep(team):
            against = {opponent: records.against(team, {opponent}) for opponent in tied if opponent != team}
            if all(games and all(game[1] == 1 for game in games) for games in against.values()):
                return 1
            if all(games and all(game[1] == 0 for game in games) for games in against.values()):
                return -1
            return 0

        sequence = [_comparison(tied, sweep if not same_division and len(tied) > 2
                                else lambda team: records.percentage(team, tied))]
        if same_division:
            sequence.extend((
                _comparison(tied, lambda team: records.percentage(team, records.division_members(division(team)))),
                common_metric, conf_metric,
            ))
        else:
            sequence.append(conf_metric)
            if all(len(records.against(team, common)) >= 4 for team in tied):
                sequence.append(common_metric)
        sequence.extend((
            _comparison(tied, lambda team: opponent_strength(team, True)),
            _comparison(tied, lambda team: opponent_strength(team, False)),
            _comparison(tied, lambda team: combined_rank(team, True)),
            _comparison(tied, lambda team: combined_rank(team, False)),
            _comparison(tied, lambda team: records.net_points(team, common if same_division else records.group_members(conference(team)))),
            _comparison(tied, records.net_points),
        ))
        if closing:
            sequence.append(_unavailable(RankingIssue.MISSING_NET_TOUCHDOWNS))
        return sequence

    def one_at_a_time(tied):
        remaining, ranked = list(tied), []
        while remaining:
            first, reason = _resolve(remaining, criteria, exhausted)[0]
            if reason or len(first) != 1:
                return ranked + [(remaining, reason or exhausted)]
            ranked.append((list(first), None))
            remaining.remove(first[0])
        return ranked

    if any(not division(team) for team in names):
        return [(list(names), RankingIssue.MISSING_NFL_GROUP_MEMBERSHIP)]
    by_division = defaultdict(list)
    for team in names:
        by_division[division(team)].append(team)
    if len(by_division) == 1:
        return one_at_a_time(names)
    # Keep the original division seeding for later wild-card selections. Only
    # its highest remaining club can enter a cross-division comparison.
    queues = {group: one_at_a_time(teams) for group, teams in by_division.items()}
    ranked = []
    while queues:
        candidates = []
        for queue in queues.values():
            first, reason = queue[0]
            if reason or len(first) != 1:
                remaining = [team for q in queues.values() for teams, _ in q for team in teams]
                return ranked + [(remaining, reason or ("UNRESOLVED_NFL_DIVISION_SEED" if closing else None))]
            candidates.extend(first)
        first, reason = _resolve(candidates, criteria, exhausted)[0]
        if reason or len(first) != 1:
            remaining = [team for q in queues.values() for teams, _ in q for team in teams]
            return ranked + [(remaining, reason or exhausted)]
        ranked.append((list(first), None))
        group = division(first[0])
        queues[group].pop(0)
        if not queues[group]:
            del queues[group]
    return ranked


COMPLEX_TIEBREAKS = {
    RankingMetric.NBA_TIEBREAK: nba_tiebreak,
    RankingMetric.NBA_IN_SEASON_TIEBREAK: partial(nba_tiebreak, closing=False),
    RankingMetric.MLB_TIEBREAK: mlb_tiebreak,
    RankingMetric.MLB_IN_SEASON_TIEBREAK: partial(mlb_tiebreak, closing=False),
    RankingMetric.NFL_TIEBREAK: nfl_tiebreak,
    RankingMetric.NFL_IN_SEASON_TIEBREAK: partial(nfl_tiebreak, closing=False),
}
