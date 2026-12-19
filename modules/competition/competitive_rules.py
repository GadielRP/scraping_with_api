"""Sporting facts, independent of tracking and pressure models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from .competition_identity import CompetitionIdentity
from modules.competition.berth_allocation_engine.models import (
    QualificationDestination,
    TournamentBerthRule,
)
from .rule_terms import (
    AggregationScope,
    CompetitionRound,
    CompetitiveValueCategory,
    FairPlayMetric,
    Finalist,
    IncompleteMeetingsAction,
    RankingIssue,
    RankingMetric,
    RestartSequence,
    GroupingMethod,
    ObjectiveType,
    AccessPath,
    RankingScope,
    RuleStatus,
    SelectionMethod,
    StandingsMetric,
)


# Standings and scoring dataclasses


@dataclass(frozen=True, slots=True)
class RankSelection:
    """How a standings table selects teams for an objective."""

    rank_start: int | None = None
    rank_end: int | None = None
    reference_rank: int | None = None
    selection_method: SelectionMethod = SelectionMethod.RANK_RANGE
    ranking_scope: RankingScope = RankingScope.GLOBAL
    aggregation_scope: AggregationScope = AggregationScope.TOURNAMENT
    places: int | None = None
    group_size: int | None = None
    ranking_group: str | None = None
    seasons: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "selection_method", SelectionMethod(self.selection_method))
        object.__setattr__(self, "ranking_scope", RankingScope(self.ranking_scope))
        object.__setattr__(self, "aggregation_scope", AggregationScope(self.aggregation_scope))
        if (self.rank_start is None) != (self.rank_end is None):
            raise ValueError("rank_start and rank_end must be specified together")
        if self.rank_start is not None and not (1 <= self.rank_start <= self.rank_end):
            raise ValueError("invalid objective rank range")
        if self.reference_rank is not None and self.reference_rank < 1:
            raise ValueError("reference_rank must be positive")
        if self.places is not None and self.places < 1:
            raise ValueError("places must be positive")
        if self.group_size is not None and self.group_size < 1:
            raise ValueError("group_size must be positive")
        if self.seasons is not None and self.seasons < 1:
            raise ValueError("seasons must be positive")


@dataclass(frozen=True, slots=True)
class ObjectiveRule:
    """A league objective with independent table selection and destination."""

    objective_type: ObjectiveType
    rank_selection: RankSelection = RankSelection()
    qualification_destination: QualificationDestination | None = None
    relegation_path: AccessPath | None = None
    status: RuleStatus = RuleStatus.CONFIGURED
    note: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "objective_type", ObjectiveType(self.objective_type))
        object.__setattr__(self, "status", RuleStatus(self.status))
        if isinstance(self.rank_selection, dict):
            object.__setattr__(self, "rank_selection", RankSelection(**self.rank_selection))
        if not isinstance(self.rank_selection, RankSelection):
            raise ValueError("rank_selection requires RankSelection")
        if isinstance(self.qualification_destination, dict):
            destination_fields = dict(self.qualification_destination)
            legacy_name = destination_fields.pop("destination_competition_name", None)
            identity = destination_fields.get("destination_competition_identity")
            if isinstance(identity, dict) and legacy_name is not None:
                destination_fields["destination_competition_identity"] = {"competition_name": legacy_name, **identity}
            object.__setattr__(self, "qualification_destination", QualificationDestination(**destination_fields))
        destination = self.qualification_destination
        if destination is not None and not isinstance(destination, QualificationDestination):
            raise ValueError("qualification_destination requires QualificationDestination")
        path = destination.qualification_path if destination is not None else None
        if path is None and self.objective_type != ObjectiveType.DIVISION_RETENTION and self.status != RuleStatus.PENDING:
            raise ValueError("only pending objectives may have an unknown qualification path")
        if self.objective_type == ObjectiveType.COMPETITION_QUALIFICATION:
            if destination is None:
                raise ValueError("competition qualification requires qualification_destination")
            if destination.destination_competition_identity is None and self.status != RuleStatus.PENDING:
                raise ValueError("configured competition qualification requires destination_competition_identity")
            if self.status != RuleStatus.PENDING and destination.destination_competition_identity.competition_name is None:
                raise ValueError("configured competition qualification requires a destination competition name")
            if destination.destination_phase is None and self.status != RuleStatus.PENDING:
                raise ValueError("configured competition qualification requires destination_phase")
            if self.relegation_path is not None:
                raise ValueError("competition qualification cannot have a relegation path")
        elif self.objective_type == ObjectiveType.PHASE_QUALIFICATION:
            if destination is None or destination.destination_phase is None:
                raise ValueError("phase qualification requires destination_phase")
            if path is not None and path != AccessPath.DIRECT:
                raise ValueError("phase qualification must use the direct path to its destination")
            if self.relegation_path is not None:
                raise ValueError("phase qualification cannot have a relegation path")
        else:
            if destination is not None:
                raise ValueError("division retention has no qualification destination")
            if path is not None:
                raise ValueError("division retention cannot have a qualification path")
        if self.objective_type == ObjectiveType.DIVISION_RETENTION:
            if self.relegation_path is not None:
                object.__setattr__(self, "relegation_path", AccessPath(self.relegation_path))
            if self.relegation_path is None and self.status != RuleStatus.PENDING:
                raise ValueError("configured division retention requires relegation_path")
        elif self.relegation_path is not None:
            raise ValueError("qualification cannot have a relegation path")
        if (self.status == RuleStatus.CONFIGURED
                and self.rank_selection.selection_method == SelectionMethod.RANK_RANGE
                and self.rank_selection.rank_start is None):
            raise ValueError("configured rank-range selection requires ranks")


@dataclass(frozen=True, slots=True)
class ScoringRules:
    """Points awarded for each outcome, shared by tables and competitive cost."""

    regulation_win: float
    overtime_win: float
    draw: float = 0.0
    overtime_loss: float = 0.0
    loss: float = 0.0

    @property
    def maximum_per_game(self) -> float:
        return max(self.regulation_win, self.overtime_win, self.draw, self.overtime_loss, self.loss)

    def points(self, stats) -> float:
        overtime_wins = stats.get("ot_so_wins", 0)
        overtime_losses = stats.get("ot_losses", 0)
        return (
            (stats.get("wins", 0) - overtime_wins) * self.regulation_win
            + overtime_wins * self.overtime_win
            + stats.get("draws", 0) * self.draw
            + overtime_losses * self.overtime_loss
            + (stats.get("losses", 0) - overtime_losses) * self.loss
        )


FOOTBALL_SCORING = ScoringRules(3, 3, draw=1)
WINS_SCORING = ScoringRules(1, 1)
NFL_SCORING = ScoringRules(1, 1, draw=0.5)
NHL_SCORING = ScoringRules(2, 2, overtime_loss=1)
HOCKEY_SCORING = ScoringRules(3, 2, overtime_loss=1)
CBA_SCORING = ScoringRules(2, 2, overtime_loss=1, loss=1)

# What a criterion with ``meetings`` does when a required home/away meeting is missing:
# continue with the next step, keep the tie as a shared position, or fall back to the
# in-season sequence (closing projection only).
# Restart conditions for clubs still tied include any split, a pair left by a split,
# or a completed set of home-and-away meetings.


@dataclass(frozen=True, slots=True)
class RankingCriterion:
    """One ordered comparison; a mini-table may contain several metrics.

    Missing required data stops the comparison. It never authorizes using a
    later criterion. ``meetings`` applies per pair, not to the total match count.
    ``only_across_boundaries`` applies the criterion only when the tied places
    cross the title or a configured sporting boundary; elsewhere it is skipped.
    ``pending_across_boundaries`` orders the candidates but leaves their places
    pending when the tie crosses the title or the relegation line, because the
    official resolution decides them. ``complete_block`` compares every metric of
    a mini-table before it is reapplied to the clubs still tied.
    """

    metrics: tuple[RankingMetric | StandingsMetric, ...]
    meetings: int = 0
    only_two: bool = False
    only_multiple: bool = False
    reapply: bool = False
    unavailable: RankingIssue | None = None
    incomplete_meetings_action: IncompleteMeetingsAction = IncompleteMeetingsAction.SKIP
    only_across_boundaries: bool = False
    pending_across_boundaries: bool = False
    complete_block: bool = False


@dataclass(frozen=True, slots=True)
class StandingsRules:
    """Competition-specific ordering, separate from points awarded per game."""

    name: str
    primary_metric: StandingsMetric
    in_season_criteria: tuple[RankingCriterion, ...]
    closing_projection_criteria: tuple[RankingCriterion, ...]
    restart_sequence: RestartSequence | None = None
    percentage_basis: Literal["wins", "points"] | None = None
    regulation_scores_only: bool = False
    verified: bool = True
    note: str = ""
    fair_play_weights: tuple[tuple[FairPlayMetric, int], ...] = ()
    require_complete_fair_play: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "primary_metric", StandingsMetric(self.primary_metric))

    def fair_play_points(self, stats) -> int | None:
        """Disciplinary penalty configured by the profile; fewer points is better."""
        if not self.fair_play_weights:
            return None
        if self.require_complete_fair_play and stats.get("fair_play_games_counted", 0) != stats.get(
            "fair_play_games_expected", stats.get("games_played"),
        ):
            return None
        points = 0
        for stat, weight in self.fair_play_weights:
            count = stats.get(stat)
            if count is None:
                return None
            points += count * weight
        return points


@dataclass(frozen=True, slots=True)
class DisciplineRules:
    personal_foul_limit: int

    def __post_init__(self):
        if self.personal_foul_limit < 1:
            raise ValueError("personal_foul_limit must be positive")


# Standings and scoring dataclasses


@dataclass(frozen=True, slots=True)
class SeasonAggregateSource:
    competition: CompetitionIdentity
    games_per_team: int | None


@dataclass(frozen=True, slots=True)
class SeasonFormat:
    """The tournaments of an earlier season played under another format."""

    season_year: int
    number_of_teams: int
    sources: tuple[SeasonAggregateSource, ...]


@dataclass(frozen=True, slots=True)
class SeasonAggregateProfile:
    number_of_teams: int | None
    sources: tuple[SeasonAggregateSource, ...]
    scoring: ScoringRules
    standings: StandingsRules
    # Multiseason averages read these instead of ``sources`` for the seasons they name.
    earlier_formats: tuple[SeasonFormat, ...] = ()


@dataclass(frozen=True, slots=True)
class KnockoutFormat:
    """How a tournament decides its ties, from ``effective_from`` until its next declaration.

    Every round is single-match unless listed in ``two_leg_rounds``. With a ``seeding_table``,
    a tie before the final that ends level on aggregate goes to the club placed higher in it.
    """

    competition: CompetitionIdentity
    two_leg_rounds: tuple[CompetitionRound, ...]
    effective_from: int = 0
    seeding_table: SeasonAggregateProfile | None = None


@dataclass(frozen=True, slots=True)
class QualificationSources:
    """Where qualification berths come from besides this competition's own table.

    Table berths come from the profile's objectives. This adds the berths won
    in other tournaments and, when clubs are ranked by a table shared with other
    tournaments (Argentina's annual table), that shared table.
    """

    tournament_berths: tuple[TournamentBerthRule, ...] = ()
    destination_season_offset: int = 1
    shared_table: SeasonAggregateProfile | None = None
    early_resolution_tournaments: tuple[CompetitionIdentity, ...] = ()
    knockout_formats: tuple[KnockoutFormat, ...] = ()

    def knockout_formats_in(self, season_year: int) -> dict[CompetitionIdentity, KnockoutFormat]:
        """The declaration in force for each tournament in this edition."""
        return {
            item.competition: item for item in sorted(self.knockout_formats, key=lambda item: item.effective_from)
            if item.effective_from <= season_year
        }

    def __post_init__(self) -> None:
        routes = [(rule.competition, rule.destination.destination_competition_identity, finalist)
                  for rule in self.tournament_berths for finalist in rule.finalists]
        if len(routes) != len(set(routes)):
            raise ValueError("a tournament finalist can grant only one berth per destination")
        if set(self.early_resolution_tournaments) - {
            rule.competition for rule in self.tournament_berths if Finalist.RUNNER_UP in rule.finalists
        }:
            raise ValueError("early resolution requires a tournament whose runner-up can also take a berth")
        if {item.competition for item in self.knockout_formats} - {rule.competition for rule in self.tournament_berths}:
            raise ValueError("a knockout format requires a configured tournament berth")


@dataclass(frozen=True, slots=True)
class CompetitiveValue:
    """What reaching a destination is worth on M5's common scale, from 0 (no berth) to 1.

    A declaration sets either a shared ``category`` or its own ``value``. It
    matches a destination when every field of ``destination`` it sets is equal;
    unset fields match any value, and the declaration that sets more fields wins.
    """

    destination: QualificationDestination
    category: CompetitiveValueCategory | None = None
    value: float | None = None

    def __post_init__(self) -> None:
        if (self.category is None) == (self.value is None):
            raise ValueError("a competitive value sets exactly one of category or value")
        if self.category is not None:
            object.__setattr__(self, "category", CompetitiveValueCategory(self.category))
        if self.value is not None and not (
            isinstance(self.value, (int, float)) and not isinstance(self.value, bool) and 0.0 <= self.value <= 1.0
        ):
            raise ValueError("a competitive value must be a number between 0 and 1")

    def specificity(self, destination: QualificationDestination) -> int | None:
        """How many declared fields match ``destination``, or None when one differs."""
        pairs = (
            (self.destination.destination_competition_identity, destination.destination_competition_identity),
            (self.destination.destination_phase, destination.destination_phase),
            (self.destination.destination_round, destination.destination_round),
            (self.destination.qualification_path, destination.qualification_path),
            (self.destination.play_in_entry, destination.play_in_entry),
        )
        declared = [(mine, theirs) for mine, theirs in pairs if mine is not None]
        return len(declared) if all(mine == theirs for mine, theirs in declared) else None


@dataclass(frozen=True, slots=True)
class EditionStandingsFormat:
    """One phase of a format in force from this season until the next revision."""

    effective_from: int
    phase: str
    number_of_teams: int
    games_per_team: int | None = None

    def __post_init__(self) -> None:
        if not self.phase or self.number_of_teams < 2:
            raise ValueError("edition format requires a phase and a population of at least two")
        if self.games_per_team is not None and self.games_per_team <= 0:
            raise ValueError("edition duration must be positive")


@dataclass(frozen=True, slots=True)
class StandingsFormatResolution:
    """The format of one edition and phase: size and length are None unless a declaration was read."""

    season_year: int | None
    phase: str
    status: str
    number_of_teams: int | None = None
    games_per_team: int | None = None
    reason: str | None = None
    observed_teams: int | None = None


@dataclass(frozen=True, slots=True)
class GroupStructure:
    """Expected parent populations and, when present, uniform or named divisions."""

    group_sizes: tuple[tuple[str, int], ...]
    division_sizes: int | tuple[tuple[str, int], ...] = ()


@dataclass(frozen=True, slots=True)
class CompetitionRules:
    """The single sporting configuration for a canonical competition.

    Every edition's size and length live in ``edition_standings_formats``; missing
    objectives mean they have not been configured.
    """

    scoring: ScoringRules
    standings: StandingsRules
    objectives: tuple[ObjectiveRule, ...] | None
    grouping_method: GroupingMethod = GroupingMethod.LEAGUE_WIDE
    note: str = ""
    discipline: DisciplineRules | None = None
    qualification_sources: QualificationSources | None = None
    fair_play_carryover: CompetitionIdentity | None = None
    group_structure: GroupStructure | None = None
    # The published table of each group lists its division leaders first (e.g. NFL conference seeds).
    division_seeded_table: bool = False
    # (season year, effective ISO 8601 instant, permanently cancelled regular-season games)
    regular_season_cancellations: tuple[tuple[int, str, int], ...] = ()
    # What each reachable destination is worth to M5; separate from the berth allocation priority.
    competitive_values: tuple[CompetitiveValue, ...] = ()
    # Measure losses of a phase place after rerunning the divisional and Wild Card routes.
    protect_wild_card_fallback: bool = False
    # Each revision declares the complete set of phases in force from that season. An evaluation
    # captures the resolution of its own edition (CompetitionContext.current_season_format), not this catalogue.
    edition_standings_formats: tuple[EditionStandingsFormat, ...] = field(default=(), metadata={"captured": False})
    # Every edition is played in the calendar year after its season opened, so a provider
    # year of 2027 means season year 2026. Ingestion applies it to the whole unique tournament.
    played_after_opening_year: bool = field(default=False, metadata={"captured": False})

    def resolve_standings_format(
        self, season_year: int | None, phase: str, *, observed_teams: int | None = None,
    ) -> StandingsFormatResolution:
        # Select the revision before the phase, so removed phases cannot reappear.
        revision = max((item.effective_from for item in self.edition_standings_formats
                        if season_year is not None and item.effective_from <= season_year), default=None)
        edition = next((item for item in self.edition_standings_formats
                        if item.effective_from == revision and item.phase == phase), None)
        if edition is None:
            return StandingsFormatResolution(season_year, phase, "UNKNOWN", reason="EDITION_PHASE_FORMAT_UNCONFIGURED",
                                             observed_teams=observed_teams)
        status, reason = "CONFIRMED", None
        if observed_teams is not None and observed_teams > edition.number_of_teams:
            status, reason = "INCOMPATIBLE", "OBSERVED_TEAMS_EXCEED_EDITION_SIZE"
        return StandingsFormatResolution(season_year, phase, status, edition.number_of_teams, edition.games_per_team,
                                         reason, observed_teams)

    def __post_init__(self) -> None:
        object.__setattr__(self, "grouping_method", GroupingMethod(self.grouping_method))
        declared = [item.destination for item in self.competitive_values]
        if len(declared) != len(set(declared)):
            raise ValueError("a destination can declare only one competitive value")
        formats = {(item.effective_from, item.phase) for item in self.edition_standings_formats}
        if len(formats) != len(self.edition_standings_formats):
            raise ValueError("an edition and phase can declare only one standings format")
        if (self.grouping_method == GroupingMethod.LEAGUE_WIDE) != (self.group_structure is None):
            raise ValueError("only grouped standings require a group_structure")
        needs_divisions = self.grouping_method == GroupingMethod.DIVISION or self.division_seeded_table or any(
            rule.rank_selection.selection_method == SelectionMethod.DIVISION_WINNERS for rule in self.objectives or ()
        )
        if needs_divisions and not self.has_divisions:
            raise ValueError("divisional rankings and seeded tables require divisions")

    @property
    def has_divisions(self) -> bool:
        return self.group_structure is not None and bool(self.group_structure.division_sizes)
