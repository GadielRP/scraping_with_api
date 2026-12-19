"""Universal domain models for competition berths and qualification."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from modules.competition.competition_identity import CompetitionIdentity
from modules.competition.final_outcome import ParticipantIdentity, TournamentFinalEvidence
from modules.competition.rule_terms import (
    AccessPath, BerthIssue, BerthResolution, BerthType, CompetitionRound, DestinationPhase,
    Finalist, PlayInEntry, RankingIssue, TournamentFinalStatus,
)

if TYPE_CHECKING:
    from modules.competition.competitive_rules import RankSelection
    from modules.competition.season_aggregate import MultiseasonRecord, SeasonStanding


@dataclass(frozen=True, slots=True)
class QualificationDestination:
    """The competition phase reached and the route used to reach it."""
    destination_competition_identity: CompetitionIdentity | None = None
    destination_phase: DestinationPhase | None = None
    destination_round: CompetitionRound | None = None
    qualification_path: AccessPath | None = None
    play_in_entry: PlayInEntry | None = None

    def __post_init__(self) -> None:
        identity = self.destination_competition_identity
        if isinstance(identity, dict):
            identity = CompetitionIdentity(**identity)
            object.__setattr__(self, "destination_competition_identity", identity)
        if identity is not None and not isinstance(identity, CompetitionIdentity):
            raise ValueError("destination_competition_identity requires a provider identity")
        if self.destination_phase is not None:
            object.__setattr__(self, "destination_phase", DestinationPhase(self.destination_phase))
        if self.destination_round is not None:
            object.__setattr__(self, "destination_round", CompetitionRound(self.destination_round))
            if self.destination_phase is None:
                raise ValueError("destination_round requires destination_phase")
        if self.qualification_path is not None:
            object.__setattr__(self, "qualification_path", AccessPath(self.qualification_path))
        if self.play_in_entry is not None:
            if self.destination_phase not in (None, DestinationPhase.PLAY_IN):
                raise ValueError("play_in_entry requires a play-in destination")
            object.__setattr__(self, "play_in_entry", PlayInEntry(self.play_in_entry))


@dataclass(frozen=True, slots=True)
class TournamentBerthRule:
    """A berth awarded through a knockout tournament or playoff final.

    ``before_table_slot`` is the 1-based position in the table-berth sequence
    that this berth precedes: table berths from that position onward are
    allocated after it. ``None`` places it after every table berth.
    ``reallocate_to_table`` hands the berth to the best remaining table club
    when no eligible club wins it. ``open_to_outsiders`` lets a winner outside
    the table (for example from a lower division) keep the berth.
    ``multi_league`` marks a tournament open to other leagues' clubs: a winner
    outside the table belongs elsewhere, so the berth is left unawarded without
    waiting for the table to close.
    """
    destination: QualificationDestination
    competition: CompetitionIdentity
    finalists: tuple[Finalist, ...] = (Finalist.WINNER,)
    replacement_rounds: tuple[tuple[CompetitionRound, int], ...] = ()
    reallocate_to_table: bool = False
    before_table_slot: int | None = 1
    open_to_outsiders: bool = False
    multi_league: bool = False
    sources: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class TableBerthRule:
    """Table berths retaining the objective's ranking scope and selection criteria."""
    destination: QualificationDestination
    places: int
    rank_selection: RankSelection | None = None


@dataclass(frozen=True, slots=True)
class QualificationRules:
    """Declarative specification of qualification allocations for a competition."""
    destination_season_offset: int = 1
    tournament_berths: tuple[TournamentBerthRule, ...] = ()
    table_berths: tuple[TableBerthRule, ...] = ()
    early_resolution_tournaments: tuple[CompetitionIdentity, ...] = ()
    phase_berths: tuple[TableBerthRule, ...] = ()

    @property
    def ordered_berths(self) -> tuple[tuple[QualificationDestination, TournamentBerthRule | TableBerthRule], ...]:
        """Every berth and its source rule in allocation order."""
        table = [rule for rule in self.table_berths for _ in range(rule.places)]
        ordered = []
        for position in range(1, len(table) + 2):
            ordered.extend(
                (rule.destination, rule) for rule in self.tournament_berths
                if (rule.before_table_slot is not None and min(rule.before_table_slot, len(table) + 1) == position)
            )
            if position <= len(table):
                table_rule = table[position - 1]
                ordered.append((table_rule.destination, table_rule))
        ordered.extend(
            (rule.destination, rule) for rule in self.tournament_berths
            if rule.before_table_slot is None
        )
        return tuple(ordered)


@dataclass(frozen=True, slots=True)
class AllocatedBerth:
    """A resolved berth: the plaza (``destination``) and the club that holds it.

    ``source`` identifies the profile for table berths and the awarding tournament
    for tournament berths, including those reassigned through the standings.
    ``issue`` is None for a plain assignment and names the complication
    otherwise (unresolved evidence,
    unawarded, reassigned to the table, or waiting on an earlier berth).
    ``table_rank`` is the holder's position in the table, None if pending or
    outside the table. ``tournament_final_evidence`` records the available
    evidence about the source tournament's final.
    """
    participant: ParticipantIdentity | None
    destination: QualificationDestination
    source: CompetitionIdentity
    resolution: BerthResolution
    issue: BerthIssue | TournamentFinalStatus | RankingIssue | None = None
    table_rank: int | None = None
    tournament_final_evidence: TournamentFinalEvidence | None = None
    berth_type: BerthType = field(kw_only=True)
    seed: int | None = None
    ranking_group: str | None = None


@dataclass(frozen=True, slots=True)
class BerthAllocation:
    """The resolved qualification berths, in priority order, with the evidence behind them.

    ``table`` is the ranking table shared by several tournaments when the clubs
    are ranked by one (Argentina's annual table); None otherwise.
    ``multiseason_records`` holds the points and games behind a relegation
    average when the profile declares one and the record is complete.
    In a mixed allocation, the destination year refers to external berths.
    Phase berths refer to the current edition.
    """
    destination_season_year: int
    berths: tuple[AllocatedBerth, ...]
    table: tuple[SeasonStanding, ...] | None = None
    multiseason_records: tuple[MultiseasonRecord, ...] | None = None

    @property
    def berths_by_source(self) -> dict[CompetitionIdentity, AllocatedBerth]:
        """First berth in allocation order for each source. See ``berths`` for every route."""
        by_source = {}
        for berth in self.berths:
            if berth.berth_type is BerthType.TOURNAMENT:
                by_source.setdefault(berth.source, berth)
        return by_source

