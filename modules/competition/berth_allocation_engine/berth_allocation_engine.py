"""Universal Berth Allocation Engine.

Pure domain engine that allocates tournament and table berths dynamically in sporting cascade order.
Independent of whether standings come from a single league, conferences, or multi-tournament aggregates.
"""

from __future__ import annotations


from collections import defaultdict
from collections.abc import Mapping, Sequence, Set
from dataclasses import replace
from itertools import product
from typing import Protocol

from modules.competition import competition_ids
from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.berth_allocation_engine.models import (
    AllocatedBerth,
    BerthAllocation,
    BerthResolution,
    QualificationRules,
    TableBerthRule,
    TournamentBerthRule,
)
from modules.competition.final_outcome import TournamentFinalEvidence, ParticipantIdentity
from modules.competition.rule_terms import (
    BerthIssue,
    BerthType,
    CompetitionRound,
    Finalist,
    RankingIssue,
    RankingScope,
    SelectionMethod,
    TournamentFinalStatus,
)
from modules.competition.standings_rows import TableRow


class StandingRow(Protocol):
    @property
    def participant(self) -> ParticipantIdentity: ...
    @property
    def rank(self) -> int | None: ...
    @property
    def ranking_reason(self) -> RankingIssue | BerthIssue | None: ...


def allocate_phase_berths(rules, standings_by_scope, profile_identity, *, rank_pool=None, season_complete=False):
    """Assign phase berths from rank ranges or from divisional and remaining pools."""
    berths = []
    division_leaders = {
        row.participant for row in standings_by_scope.get(RankingScope.DIVISION, ()) if row.rank == 1
    }
    # Clubs already given a phase berth, by any rule or scope: the remaining pools skip them.
    taken = set()
    seed_counts = defaultdict(int)
    pending_winners = set()
    for rule in rules:
        selection = rule.rank_selection
        method = selection.selection_method
        seeded = method != SelectionMethod.RANK_RANGE
        groups = defaultdict(list)
        for row in standings_by_scope.get(selection.ranking_scope, ()):
            if selection.ranking_scope == RankingScope.GLOBAL:
                groups[None].append(row)
            elif row.ranking_group and (
                selection.ranking_group is None or row.ranking_group == selection.ranking_group.strip().casefold()
            ):
                groups[row.ranking_group].append(row)
        destination = rule.destination
        if destination.destination_competition_identity is None:
            destination = replace(destination, destination_competition_identity=profile_identity)
        group_tables = sorted(groups.items(), key=lambda item: item[0] or "") if seeded else groups.items()
        for group, rows in group_tables:
            if selection.group_size is not None and len(rows) != selection.group_size:
                continue
            key = (selection.ranking_scope, group)
            original_ranks = {row.participant: row.rank for row in rows}
            ranked = rows
            if method == SelectionMethod.DIVISION_WINNERS:
                candidates = [row for row in rows if row.participant in division_leaders]
                if len(candidates) == rule.places:
                    taken.update(row.participant for row in candidates)
                    ranked = rank_pool(candidates) if rank_pool else ()
                else:
                    pending_winners.add(key)
                    ranked = ()
            elif method == SelectionMethod.BEST_REMAINING:
                candidates = [row for row in rows if row.participant not in taken]
                ranked = rank_pool(candidates) if rank_pool and key not in pending_winners else ()
            offset = seed_counts[key] if method == SelectionMethod.BEST_REMAINING else 0
            ranks = range(selection.rank_start or 1, (selection.rank_end or rule.places) + 1)
            for rank in ranks:
                row = ranked[rank - 1] if rank <= len(ranked) else None
                club = row.participant if row is not None and row.rank == rank else None
                issue = None if club is not None else (
                    row.ranking_reason or BerthIssue.RANKING_UNRESOLVED if row is not None
                    else BerthIssue.INSUFFICIENT_ELIGIBLE_PARTICIPANTS
                )
                if club is not None:
                    taken.add(club)
                table_rank = original_ranks[club] if seeded and club is not None else None
                berths.append(AllocatedBerth(
                    destination=destination, source=profile_identity, participant=club,
                    berth_type=BerthType.PHASE,
                    table_rank=table_rank if seeded else rank,
                    resolution=(BerthResolution.UNRESOLVED if club is None else BerthResolution.CONFIRMED
                                if season_complete else BerthResolution.PROJECTED),
                    issue=issue, seed=rank + offset if seeded else None, ranking_group=group,
                ))
            if seeded:
                seed_counts[key] = max(seed_counts[key], offset + ranks[-1])
    return tuple(berths)


def _resolve_tournament_candidate(
    rule: TournamentBerthRule,
    evidence: TournamentFinalEvidence | None,
    ranks: Mapping[ParticipantIdentity, int | None],
    eligible: Set[ParticipantIdentity],
    held: Set[ParticipantIdentity],
    eliminated: Mapping[str, tuple[ParticipantIdentity, ...]],
    membership_complete: bool,
) -> tuple[ParticipantIdentity | None, BerthIssue | TournamentFinalStatus | None]:
    if evidence is None:
        return None, TournamentFinalStatus.FINAL_ABSENT
    if evidence.status != TournamentFinalStatus.DECIDED:
        return None, evidence.status
    if evidence.winner is None:
        return None, BerthIssue.INCOMPLETE_CUP_EVIDENCE

    for finalist in rule.finalists:
        club = evidence.winner if finalist == Finalist.WINNER else evidence.loser
        if club is None:
            return None, BerthIssue.INCOMPLETE_CUP_EVIDENCE
        if club in held:
            continue  # a club holds one berth only: try the next finalist, then the replacement rounds
        if club in eligible or (club not in ranks and rule.open_to_outsiders):
            return club, None
        if club not in ranks and not membership_complete and not rule.multi_league:
            return None, BerthIssue.FINALIST_ELIGIBILITY_UNKNOWN

    for round_name, expected_matches in rule.replacement_rounds:
        losers = eliminated.get(round_name, ())
        if len(set(losers)) != expected_matches:
            return None, BerthIssue.INCOMPLETE_CUP_BRACKET
        candidates = set(losers) & eligible
        if len(candidates) == 1:
            return next(iter(candidates)), None
        if candidates:
            positions = {ranks.get(club) for club in candidates}
            if None in positions or len(positions) != len(candidates):
                return None, BerthIssue.CUP_REPLACEMENT_ANNUAL_TIEBREAK_PENDING
            return min(candidates, key=ranks.__getitem__), None

    return None, None


def allocate_berths(
    rules: QualificationRules,
    standings: Sequence[StandingRow],
    *,
    season_year: int,
    profile_identity: CompetitionIdentity,
    tournament_evidence: Sequence[TournamentFinalEvidence] = (),
    scoped_standings: Mapping[RankingScope, Sequence[TableRow]] | None = None,
    bracket_eliminations: Mapping[CompetitionIdentity, Mapping[str, tuple[ParticipantIdentity, ...]]] | None = None,
    excluded_participants: Set[ParticipantIdentity] = frozenset(),
    next_season_roster: Set[ParticipantIdentity] | None = None,
    eligibility_unconfirmed: bool = False,
    table_membership_complete: bool = False,
) -> BerthAllocation:
    """Allocate berths and resolve assignments shared by all enabled final outcomes."""

    def run(evidence):
        return _allocate_berths(
            rules, standings, season_year=season_year, profile_identity=profile_identity,
            tournament_evidence=evidence, scoped_standings=scoped_standings,
            bracket_eliminations=bracket_eliminations, excluded_participants=excluded_participants,
            next_season_roster=next_season_roster, eligibility_unconfirmed=eligibility_unconfirmed,
            table_membership_complete=table_membership_complete,
        )

    baseline = run(tournament_evidence)
    finals = {
        final.competition: final
        for final in tournament_evidence
        if final.season_year == season_year
        and final.competition in rules.early_resolution_tournaments
        and final.status in (TournamentFinalStatus.FINAL_FUTURE, TournamentFinalStatus.FINAL_UNFINISHED)
        and final.finalists_known_at is not None
        and final.home is not None and final.away is not None and final.home != final.away
    }
    if not finals:
        return baseline

    scenarios = []
    for winners in product(*((final.home, final.away) for final in finals.values())):
        assumed = {
            competition: replace(finals[competition], status=TournamentFinalStatus.DECIDED, winner=winner)
            for competition, winner in zip(finals, winners, strict=True)
        }
        scenarios.append(run(tuple(
            assumed.get(final.competition, final) if final.season_year == season_year else final
            for final in tournament_evidence
        )).berths)
    return replace(baseline, berths=_merge_final_scenarios(
        baseline.berths, _clear_contested_rounds(scenarios), finals,
    ))


def _clear_contested_rounds(scenarios):
    """Drop the entry round of clubs whose berth is the same in every scenario except for it."""
    entries = [
        {(berth.participant, replace(berth.destination, destination_round=None), berth.source):
         berth.destination.destination_round for berth in scenario if berth.participant is not None}
        for scenario in scenarios
    ]
    contested = {
        key for key in set(entries[0]).intersection(*entries[1:])
        if len({scenario[key] for scenario in entries}) > 1
    }

    def clear(berth):
        destination = replace(berth.destination, destination_round=None)
        if (berth.participant, destination, berth.source) in contested:
            return replace(berth, destination=destination)
        return berth

    return [tuple(clear(berth) for berth in scenario) for scenario in scenarios]


def _assignment(berth: AllocatedBerth):
    return berth.participant, berth.destination, berth.source


def _merge_final_scenarios(baseline, scenarios, finals):
    """Keep common assignments and preserve viable table projections for contested slots."""
    assignments = [
        {_assignment(berth): berth for berth in scenario if berth.participant is not None}
        for scenario in scenarios
    ]
    # Several table slots can lead to the same phase. A club can keep that
    # assignment even if it moves between those slots across scenarios.
    stable = set(assignments[0]).intersection(*assignments[1:])
    held = {participant for participant, _, _ in stable}
    berths = []
    for index, (original, first_outcome) in enumerate(zip(baseline, scenarios[0], strict=True)):
        assignment = _assignment(first_outcome)
        if assignment in stable:
            options = [scenario[assignment] for scenario in assignments]
            berth = next((option for option in options if option.resolution is BerthResolution.PROJECTED), options[0])
            final_evidence = finals.get(berth.source)
            issue = berth.issue
            if any(option.issue != issue for option in options):
                issue = (BerthIssue.EARLIER_BERTH_PENDING
                         if any(option.issue == BerthIssue.EARLIER_BERTH_PENDING for option in options) else None)
            if final_evidence is not None and issue == BerthIssue.TOURNAMENT_WINNER_ALREADY_QUALIFIED:
                issue = None
            berths.append(replace(
                berth, issue=issue, tournament_final_evidence=final_evidence or berth.tournament_final_evidence,
            ))
        elif original.participant is None:
            berths.append(original)
        elif original.participant not in held and any(
            _assignment(scenario[index]) == _assignment(original) for scenario in scenarios
        ):
            berths.append(replace(original, resolution=BerthResolution.PROJECTED, issue=BerthIssue.EARLIER_BERTH_PENDING))
        else:
            berths.append(replace(original, participant=None, table_rank=None,
                                  resolution=BerthResolution.UNRESOLVED, issue=BerthIssue.EARLIER_BERTH_PENDING))
    return tuple(berths)


def _allocate_berths(
    rules: QualificationRules,
    standings: Sequence[StandingRow],
    *,
    season_year: int,
    profile_identity: CompetitionIdentity,
    tournament_evidence: Sequence[TournamentFinalEvidence],
    scoped_standings: Mapping[RankingScope, Sequence[TableRow]] | None,
    bracket_eliminations: Mapping[str, tuple[ParticipantIdentity, ...]] | None,
    excluded_participants: Set[ParticipantIdentity],
    next_season_roster: Set[ParticipantIdentity] | None,
    eligibility_unconfirmed: bool,
    table_membership_complete: bool,
) -> BerthAllocation:
    """Allocate sporting qualification berths in priority order.

    Tournament and table berths are interleaved by ``QualificationRules.ordered_berths``.
    A tournament berth goes to its eligible winner; when none can take it, it is
    reassigned to the table if configured. A table berth goes to the best-ranked
    club that holds no berth yet; a shared or unresolved position leaves the berths
    that depend on it pending. Table berths always follow the current table, so they
    stay PROJECTED; a decided tournament berth is CONFIRMED unless an earlier berth
    is pending or the club's eligibility is unconfirmed.
    """
    ranks = {row.participant: row.rank for row in standings}
    roster_complete = next_season_roster is not None
    available: set[ParticipantIdentity] = (
        set(next_season_roster)
        if roster_complete
        else set(ranks).difference(excluded_participants)
    )

    evidence_by_comp = {
        item.competition: item
        for item in tournament_evidence
        if item.season_year == season_year
    }
    liga_mx_finals = tuple(evidence_by_comp.get(identity) for identity in (
        competition_ids.LIGA_MX_APERTURA_PLAYOFFS, competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS,
    )) if profile_identity in (competition_ids.LIGA_MX_APERTURA, competition_ids.LIGA_MX_CLAUSURA) else ()
    liga_mx_finalists = {
        club for final in liga_mx_finals if final and final.status == TournamentFinalStatus.DECIDED
        for club in (final.winner, final.loser) if club is not None
    }
    concacaf_bye_holder = None
    champions = {final.winner for final in liga_mx_finals
                 if final and final.status == TournamentFinalStatus.DECIDED and final.winner is not None}
    if liga_mx_finals and all(final and final.status == TournamentFinalStatus.DECIDED
                             and final.winner in champions for final in liga_mx_finals):
        if len(champions) == 1:
            concacaf_bye_holder = next(iter(champions))
        elif all(ranks.get(club) is not None for club in champions):
            concacaf_bye_holder = min(champions, key=ranks.__getitem__)

    berths: list[AllocatedBerth] = []
    held: set[ParticipantIdentity] = set()
    earlier_berth_pending = False
    ranked_candidates = iter(row for row in standings
                             if row.participant in available and row.participant not in liga_mx_finalists)
    scoped_candidates = {}
    for table_rule in rules.table_berths:
        selection = table_rule.rank_selection
        if selection is None or selection.ranking_scope == RankingScope.GLOBAL:
            continue
        scoped_candidates[table_rule] = tuple(
            row for row in (scoped_standings or {}).get(selection.ranking_scope, ())
            if selection.rank_start <= row.ranking_order <= selection.rank_end
            and (selection.ranking_group is None
                 or row.ranking_group == selection.ranking_group.strip().casefold())
        )
    table_pending_issue = None

    def record_berth(destination, club, *, source, berth_type, resolution, issue=None, final_evidence=None, scoped_row=None):
        if club is not None:
            available.discard(club)
            held.add(club)
        if issue is None and resolution is BerthResolution.PROJECTED and earlier_berth_pending:
            issue = BerthIssue.EARLIER_BERTH_PENDING
        berths.append(AllocatedBerth(
            destination=destination,
            participant=club,
            source=source,
            berth_type=berth_type,
            resolution=resolution,
            issue=issue,
            table_rank=scoped_row.rank if scoped_row is not None else ranks.get(club),
            tournament_final_evidence=final_evidence,
            ranking_group=scoped_row.ranking_group if scoped_row is not None else None,
        ))

    def award_from_table(destination, *, source, berth_type, table_rule=None, issue=None, final_evidence=None):
        """Select by the rule's scope, then pass duplicate berths to the overall table."""
        nonlocal table_pending_issue
        if table_pending_issue is None:
            selection = table_rule.rank_selection if table_rule is not None else None
            if (selection is not None and selection.ranking_scope != RankingScope.GLOBAL
                    and selection.ranking_scope not in (scoped_standings or {})):
                table_pending_issue = RankingIssue.MISSING_GROUP_MEMBERSHIP
            else:
                scoped_row = next((candidate for candidate in scoped_candidates.get(table_rule, ())
                                   if candidate.participant in available
                                   and candidate.participant not in liga_mx_finalists), None)
                row = scoped_row if scoped_row is not None else next(ranked_candidates, None)
                if row is None:
                    table_pending_issue = BerthIssue.INSUFFICIENT_ELIGIBLE_PARTICIPANTS
                elif row.rank is None:
                    table_pending_issue = row.ranking_reason or BerthIssue.RANKING_UNRESOLVED
                else:
                    record_berth(destination, row.participant, source=source, berth_type=berth_type, issue=issue, final_evidence=final_evidence,
                                 resolution=BerthResolution.PROJECTED, scoped_row=scoped_row)
                    return
        record_berth(destination, None, source=source, berth_type=berth_type, resolution=BerthResolution.UNRESOLVED,
                     issue=table_pending_issue, final_evidence=final_evidence)

    for destination, rule in rules.ordered_berths:
        if isinstance(rule, TableBerthRule):
            award_from_table(destination, source=profile_identity, berth_type=BerthType.TABLE, table_rule=rule)
            continue
        evidence = evidence_by_comp.get(rule.competition)
        # An absent final adds nothing beyond the berth's issue.
        final_evidence = evidence if evidence is not None and evidence.status != TournamentFinalStatus.FINAL_ABSENT else None
        club, issue = _resolve_tournament_candidate(
            rule,
            evidence,
            ranks,
            available,
            held,
            (bracket_eliminations or {}).get(rule.competition, {}),
            roster_complete or table_membership_complete,
        )
        if club is not None:
            if liga_mx_finals and destination.destination_round is None and concacaf_bye_holder is not None:
                destination = replace(destination, destination_round=(
                    CompetitionRound.ROUND_OF_16 if club == concacaf_bye_holder else CompetitionRound.ROUND_OF_32
                ))
            resolution = BerthResolution.PROJECTED if (eligibility_unconfirmed or earlier_berth_pending) else BerthResolution.CONFIRMED
            if liga_mx_finals:
                resolution = BerthResolution.PROJECTED
        elif issue is not None:
            resolution = BerthResolution.UNRESOLVED
            earlier_berth_pending = True
        elif rule.reallocate_to_table:
            if liga_mx_finals:
                destination = replace(destination, destination_round=CompetitionRound.ROUND_OF_32)
            award_from_table(destination, source=rule.competition, berth_type=BerthType.TOURNAMENT, final_evidence=final_evidence,
                             issue=BerthIssue.TOURNAMENT_WINNER_ALREADY_QUALIFIED)
            continue
        elif rule.replacement_rounds:
            resolution, issue = BerthResolution.UNRESOLVED, BerthIssue.NO_ELIGIBLE_CUP_PARTICIPANT
            earlier_berth_pending = True
        else:
            resolution, issue = BerthResolution.UNAWARDED, BerthIssue.WINNER_NOT_AVAILABLE
        record_berth(destination, club, source=rule.competition, berth_type=BerthType.TOURNAMENT, resolution=resolution,
                     issue=issue, final_evidence=final_evidence)

    return BerthAllocation(
        destination_season_year=season_year + rules.destination_season_offset,
        berths=tuple(berths),
    )
