"""Current sporting profiles keyed by provider competition identity.

This catalogue owns current format, scoring and objectives. Reference seasons
document the current configuration; events are not filtered by season labels.
Tracking is configured separately in tracked_competitions.py.
Sporting boundaries distinguish confirmed rules from pending allocations.
"""

from dataclasses import replace
from datetime import datetime, timezone
from types import MappingProxyType
from typing import Mapping

from modules.competition import competition_ids, standings_policies
from .competition_identity import CompetitionIdentity
from modules.competition.berth_allocation_engine.models import QualificationDestination, TournamentBerthRule
from modules.competition.competitive_rules import (
    CompetitionRules, CompetitiveValue, DisciplineRules, EditionStandingsFormat, GroupStructure,
    KnockoutFormat, ObjectiveRule, QualificationSources, RankSelection,
    SeasonAggregateProfile, SeasonAggregateSource, SeasonFormat, FOOTBALL_SCORING, WINS_SCORING,
    NFL_SCORING, NHL_SCORING, HOCKEY_SCORING, CBA_SCORING,
)
from modules.competition.rule_terms import (
    AggregationScope,
    CompetitionRound,
    CompetitiveValueCategory,
    DestinationPhase,
    Finalist,
    GroupingMethod,
    ObjectiveType,
    PlayInEntry,
    AccessPath,
    RankingScope,
    RuleStatus,
    SelectionMethod,
)

# ---------------------------------------------------------------------------
# Annual configuration: UEFA European Performance Spots (EPS).
# Each season UEFA gives two associations one extra Champions League league-phase place. It goes to the
# best-placed club of that association's top division that has not reached the league phase by another route.
# Map each season_year to the top-division profile of each benefited association. The key is the event's
# season_year: the season whose table awards the places (they are played in season_year + 1).
# A season_year that is missing here, or unknown, has no spot. The extra place follows the profile's last direct
# league-phase place; the later UEFA table places, and the cup berths that precede them, move down by one.
# The spot only applies once the season completion ratio reaches the minimum below (inclusive); before that
# the profile keeps its base places.
# ---------------------------------------------------------------------------
UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS: Mapping[int, tuple[CompetitionIdentity, ...]] = {
    2025: (competition_ids.PREMIER_LEAGUE, competition_ids.LALIGA),
    # Projection for 2027/28, pending the final annual association coefficients.
    2026: (competition_ids.PREMIER_LEAGUE, competition_ids.LIGA_PORTUGAL),
}
UEFA_EPS_MIN_SEASON_COMPLETION_RATIO = 0.85


def create_phase_qualification_rule(
    start: int | None = None,
    end: int | None = None,
    *,
    destination_phase: DestinationPhase,
    destination_round: CompetitionRound | None = None,
    destination_competition_identity: CompetitionIdentity | None = None,
    play_in_entry: PlayInEntry | None = None,
    path: AccessPath | None = AccessPath.DIRECT,
    scope: RankingScope = RankingScope.GLOBAL,
    status: RuleStatus = RuleStatus.CONFIGURED,
    group_size: int | None = None,
    ranking_group: str | None = None,
    selection_method: SelectionMethod = SelectionMethod.RANK_RANGE,
    places: int | None = None,
    note: str = "",
) -> ObjectiveRule:
    """Rule for qualification into a phase of the current competition."""
    return ObjectiveRule(
        objective_type=ObjectiveType.PHASE_QUALIFICATION,
        qualification_destination=QualificationDestination(
            destination_competition_identity=destination_competition_identity,
            destination_phase=destination_phase,
            destination_round=destination_round,
            qualification_path=path,
            play_in_entry=play_in_entry,
        ),
        rank_selection=RankSelection(
            rank_start=start, rank_end=end, reference_rank=end,
            selection_method=selection_method, ranking_scope=scope,
            places=places, group_size=group_size, ranking_group=ranking_group,
        ),
        status=status,
        note=note,
    )


def create_division_seeded_playoff_rules(
    *,
    scope: RankingScope,
    division_winners: int,
    wild_cards: int,
    bye_seeds: int,
    bye_round: CompetitionRound,
    first_round: CompetitionRound,
    destination_competition_identity: CompetitionIdentity,
) -> tuple[ObjectiveRule, ...]:
    """Division winners take the first seeds of each ``scope`` group and the best remaining clubs the wild cards.

    Seeds 1..``bye_seeds`` enter ``bye_round``; every other seed enters ``first_round``.
    Division membership is supplied by the edition draw.
    """
    common = dict(
        path=AccessPath.DIRECT, scope=scope, destination_phase=DestinationPhase.PLAYOFFS,
        destination_competition_identity=destination_competition_identity,
    )
    winners = dict(common, selection_method=SelectionMethod.DIVISION_WINNERS, places=division_winners)
    return (
        create_phase_qualification_rule(1, bye_seeds, destination_round=bye_round, **winners),
        create_phase_qualification_rule(bye_seeds + 1, division_winners, destination_round=first_round, **winners),
        create_phase_qualification_rule(
            selection_method=SelectionMethod.BEST_REMAINING, places=wild_cards, destination_round=first_round,
            note="Wild Card places selected from the best remaining eligible teams.", **common,
        ),
    )


def create_division_retention_rule(
    start: int | None = None,
    end: int | None = None,
    *,
    safe_rank: int | None = None,
    relegation_path: AccessPath | None = AccessPath.DIRECT,
    status: RuleStatus = RuleStatus.CONFIGURED,
    aggregation_scope: AggregationScope = AggregationScope.TOURNAMENT,
    selection_method: SelectionMethod = SelectionMethod.RANK_RANGE,
    places: int | None = None,
    seasons: int | None = None,
    note: str = "",
) -> ObjectiveRule:
    """Rule for division retention, direct relegation, or relegation playoff."""
    return ObjectiveRule(
        objective_type=ObjectiveType.DIVISION_RETENTION,
        rank_selection=RankSelection(
            rank_start=start, rank_end=end, reference_rank=safe_rank,
            selection_method=selection_method, aggregation_scope=aggregation_scope,
            places=places, seasons=seasons,
        ),
        relegation_path=relegation_path,
        status=status,
        note=note,
    )


def create_competition_qualification_rule(
    start: int | None = None,
    end: int | None = None,
    *,
    destination_competition_identity: CompetitionIdentity | None,
    destination_phase: DestinationPhase | None,
    destination_round: CompetitionRound | None = None,
    path: AccessPath | None = AccessPath.DIRECT,
    status: RuleStatus = RuleStatus.CONFIGURED,
    scope: RankingScope = RankingScope.GLOBAL,
    aggregation_scope: AggregationScope = AggregationScope.TOURNAMENT,
    selection_method: SelectionMethod = SelectionMethod.RANK_RANGE,
    places: int | None = None,
    note: str = "Standard league table qualification boundary.",
) -> ObjectiveRule:
    """Configured or pending qualification to another competition and its phase."""
    return ObjectiveRule(
        objective_type=ObjectiveType.COMPETITION_QUALIFICATION,
        qualification_destination=QualificationDestination(
            destination_competition_identity=destination_competition_identity,
            destination_phase=destination_phase,
            destination_round=destination_round,
            qualification_path=path,
        ),
        rank_selection=RankSelection(
            rank_start=start, rank_end=end, reference_rank=end,
            selection_method=selection_method, ranking_scope=scope, aggregation_scope=aggregation_scope,
            places=places,
        ),
        status=status,
        note=note,
    )


def create_cup_berth(
    competition: CompetitionIdentity,
    *,
    destination_competition_identity: CompetitionIdentity,
    destination_phase: DestinationPhase,
    destination_round: CompetitionRound | None = None,
    path: AccessPath = AccessPath.DIRECT,
    before_table_slot: int | None,
    finalists: tuple[Finalist, ...] = (Finalist.WINNER,),
    sources: tuple[str, ...] = (),
) -> TournamentBerthRule:
    """Cup berth: try the configured finalists in order, then the best remaining table club."""
    return TournamentBerthRule(
        competition=competition,
        destination=QualificationDestination(
            destination_competition_identity=destination_competition_identity,
            destination_phase=destination_phase,
            destination_round=destination_round,
            qualification_path=path,
        ),
        finalists=finalists,
        reallocate_to_table=True,
        open_to_outsiders=True,
        before_table_slot=before_table_slot,
        sources=sources,
    )


def create_tournament_berth(
    competition: CompetitionIdentity,
    *,
    destination_competition_identity: CompetitionIdentity,
    destination_phase: DestinationPhase,
    destination_round: CompetitionRound | None = None,
    path: AccessPath = AccessPath.DIRECT,
    finalists: tuple[Finalist, ...] = (Finalist.WINNER,),
    replacement_rounds: tuple[tuple[CompetitionRound, int], ...] = (),
    reallocate_to_table: bool = False,
    multi_league: bool = False,
    sources: tuple[str, ...] = (),
) -> TournamentBerthRule:
    """Berth awarded to a title holder, playoff winner or cup finalist."""
    return TournamentBerthRule(
        competition=competition,
        destination=QualificationDestination(
            destination_competition_identity=destination_competition_identity,
            destination_phase=destination_phase,
            destination_round=destination_round,
            qualification_path=path,
        ),
        finalists=finalists,
        replacement_rounds=replacement_rounds,
        reallocate_to_table=reallocate_to_table,
        multi_league=multi_league,
        sources=sources,
    )


def _is_direct_champions_league_place(rule: ObjectiveRule) -> bool:
    destination = rule.qualification_destination
    return (
        rule.objective_type == ObjectiveType.COMPETITION_QUALIFICATION
        and rule.status == RuleStatus.CONFIGURED
        and rule.rank_selection.selection_method == SelectionMethod.RANK_RANGE
        and rule.rank_selection.ranking_scope == RankingScope.GLOBAL
        and destination.destination_competition_identity == competition_ids.UEFA_CHAMPIONS_LEAGUE
        and destination.destination_phase == DestinationPhase.LEAGUE_PHASE
    )


def _with_european_performance_spot(rules: CompetitionRules) -> CompetitionRules:
    """Add one direct Champions League league-phase place after the profile's last one."""
    objectives = rules.objectives or ()
    last = max((i for i, rule in enumerate(objectives) if _is_direct_champions_league_place(rule)), default=None)
    if last is None:
        raise ValueError("a European Performance Spot needs a direct Champions League league-phase objective")
    spot_rank = objectives[last].rank_selection.rank_end + 1
    spot = create_competition_qualification_rule(
        start=spot_rank,
        end=spot_rank,
        path=AccessPath.DIRECT,
        destination_phase=DestinationPhase.LEAGUE_PHASE,
        destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
        note="UEFA European Performance Spot: best-placed club without a league-phase place.",
    )

    def moved_down(rule: ObjectiveRule) -> ObjectiveRule:
        selection = rule.rank_selection
        if rule.objective_type != ObjectiveType.COMPETITION_QUALIFICATION or (selection.rank_start or 0) < spot_rank:
            return rule
        return replace(rule, rank_selection=replace(
            selection,
            rank_start=selection.rank_start + 1,
            rank_end=selection.rank_end + 1,
            reference_rank=None if selection.reference_rank is None else selection.reference_rank + 1,
        ))

    sources = rules.qualification_sources
    if sources is not None:
        sources = replace(sources, tournament_berths=tuple(
            replace(berth, before_table_slot=berth.before_table_slot + 1)
            if berth.before_table_slot is not None and berth.before_table_slot >= spot_rank else berth
            for berth in sources.tournament_berths
        ))
    return replace(
        rules,
        objectives=(*objectives[:last + 1], spot, *map(moved_down, objectives[last + 1:])),
        qualification_sources=sources,
    )


def apply_european_performance_spot(
    identity: CompetitionIdentity,
    rules: CompetitionRules,
    season_year: int | None,
    season_completion_ratio: float | None,
) -> CompetitionRules:
    """The profile with its EPS place, if the federation has one that year and enough of the season is played.

    An unknown season year or ratio (unknown season format) never applies the spot.
    """
    if (
        identity not in UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS.get(season_year, ())
        or season_completion_ratio is None
        or season_completion_ratio < UEFA_EPS_MIN_SEASON_COMPLETION_RATIO
    ):
        return rules
    return _with_european_performance_spot(rules)


# What each reachable destination is worth to M5 (``CompetitiveValue``). Categories are
# shared across sports; M5 fixes their scale. Unset destination fields match any value.
def _value(identity=None, phase=None, round_=None, category=None):
    return CompetitiveValue(QualificationDestination(identity, phase, round_), category=category)


_Category = CompetitiveValueCategory
UEFA_VALUES = (
    _value(competition_ids.UEFA_CHAMPIONS_LEAGUE, DestinationPhase.LEAGUE_PHASE, category=_Category.CONTINENTAL_ELITE),
    _value(competition_ids.UEFA_CHAMPIONS_LEAGUE_QUALIFICATION, category=_Category.CONTINENTAL_ELITE_QUALIFYING),
    _value(competition_ids.UEFA_EUROPA_LEAGUE, DestinationPhase.LEAGUE_PHASE, category=_Category.CONTINENTAL_SECOND),
    _value(competition_ids.UEFA_EUROPA_LEAGUE_QUALIFICATION, category=_Category.CONTINENTAL_SECOND_QUALIFYING),
    _value(competition_ids.UEFA_CONFERENCE_LEAGUE, category=_Category.CONTINENTAL_THIRD),
    _value(competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION, category=_Category.CONTINENTAL_THIRD),
)
CONMEBOL_VALUES = (
    _value(competition_ids.CONMEBOL_LIBERTADORES, category=_Category.CONTINENTAL_ELITE),
    _value(competition_ids.CONMEBOL_LIBERTADORES_QUALIFICATION, category=_Category.CONTINENTAL_ELITE_QUALIFYING),
    _value(competition_ids.CONMEBOL_SUDAMERICANA, category=_Category.CONTINENTAL_SECOND),
)
AFC_VALUES = (
    _value(competition_ids.AFC_CHAMPIONS_LEAGUE_ELITE, category=_Category.CONTINENTAL_ELITE),
    _value(competition_ids.AFC_CHAMPIONS_LEAGUE_ELITE_QUALIFICATION, category=_Category.CONTINENTAL_ELITE_QUALIFYING),
    _value(competition_ids.AFC_CHAMPIONS_LEAGUE_TWO, category=_Category.CONTINENTAL_SECOND),
    _value(competition_ids.AFC_CHAMPIONS_LEAGUE_TWO_QUALIFICATION, category=_Category.CONTINENTAL_SECOND_QUALIFYING),
)
# The round of 16 skips the first round; champions without a declared round enter there.
CONCACAF_VALUES = (
    _value(competition_ids.CONCACAF_CHAMPIONS_CUP, category=_Category.CONTINENTAL_ELITE),
    _value(competition_ids.CONCACAF_CHAMPIONS_CUP, DestinationPhase.PLAYOFFS, CompetitionRound.ROUND_OF_32,
           category=_Category.CONTINENTAL_ELITE_QUALIFYING),
)


def _postseason_values(playoffs, play_in=None, *, bye_round=None):
    """A postseason: its playoffs, an optional play-in and, when the top seeds skip a round, that round."""
    values = [_value(playoffs, DestinationPhase.PLAYOFFS, category=_Category.PLAYOFFS)]
    if bye_round is not None:
        values.append(_value(playoffs, DestinationPhase.PLAYOFFS, bye_round, category=_Category.PLAYOFFS_BYE))
    if play_in is not None:
        values.append(_value(play_in, DestinationPhase.PLAY_IN, category=_Category.PLAY_IN))
    return tuple(values)


# LPF, 29 October 2026. The two tournaments still award separate playoff places.
# https://www.ligaprofesional.ar/notas/institucional/2026/10/29/alternativa-superadora-anual/
ARGENTINA_REFERENCE_SEASON = 2027
_ARGENTINA_ZONE_YEARS = range(2025, ARGENTINA_REFERENCE_SEASON)
_ARGENTINA_ZONE_FORMAT = EditionStandingsFormat(_ARGENTINA_ZONE_YEARS.start, "regular_season", 30, 16)
_ARGENTINA_GROUPS = GroupStructure((("Group A", 15), ("Group B", 15)))
_ARGENTINA_ZONES = {
    # liga_profesional_de_argentina_apertura (Dos grupos de 15; 1-8 de cada grupo a octavos)
    # Annual qualification and relegation are declared by the Clausura: the annual table needs both halves.
    # AFA 2026 Primera División regulations, arts. 24 and 27–28.
    competition_ids.ARGENTINA_APERTURA: CompetitionRules(
        edition_standings_formats=(_ARGENTINA_ZONE_FORMAT,),
        group_structure=_ARGENTINA_GROUPS,
        competitive_values=_postseason_values(competition_ids.ARGENTINA_APERTURA_PLAYOFFS),
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=8,
                scope=RankingScope.GROUP,
                group_size=15,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.ARGENTINA_APERTURA_PLAYOFFS,
            ),
        ),
        standings=standings_policies.ARGENTINA_ZONES,
        grouping_method=GroupingMethod.SEASON_GROUPS,
        note="Two groups of 15; first half of the season. The Clausura declares annual qualification and relegation.",
    ),

    # liga_profesional_de_argentina_clausura
    competition_ids.ARGENTINA_CLAUSURA: CompetitionRules(
        edition_standings_formats=(_ARGENTINA_ZONE_FORMAT,),
        group_structure=_ARGENTINA_GROUPS,
        competitive_values=(*CONMEBOL_VALUES, *_postseason_values(competition_ids.ARGENTINA_CLAUSURA_PLAYOFFS)),
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=8,
                scope=RankingScope.GROUP,
                group_size=15,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.ARGENTINA_CLAUSURA_PLAYOFFS,
            ),
            create_division_retention_rule(
                aggregation_scope=AggregationScope.MULTISEASON_RECORD,
                selection_method=SelectionMethod.LOWEST_POINTS_AVERAGE,
                places=1,
                seasons=3,
            ),
            create_division_retention_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.LOWEST_POINTS,
                places=1,
                note="Exclude the club relegated by average.",
            ),
            create_competition_qualification_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.BEST_REMAINING,
                places=2,
                destination_phase=DestinationPhase.GROUP_STAGE,
                destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
            ),
            create_competition_qualification_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.BEST_REMAINING,
                places=1,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.BEST_REMAINING,
                places=6,
                destination_phase=DestinationPhase.GROUP_STAGE,
                destination_competition_identity=competition_ids.CONMEBOL_SUDAMERICANA,
            ),
        ),
        standings=standings_policies.ARGENTINA_ZONES,
        grouping_method=GroupingMethod.SEASON_GROUPS,
        note="Two groups of 15; annual table has 32 games per team. Relegation uses the annual table and the multiseason average.",
        fair_play_carryover=competition_ids.ARGENTINA_APERTURA,
        # Only the Clausura declares the qualification sources: the annual table needs the complete Apertura.
        qualification_sources=QualificationSources(
            shared_table=SeasonAggregateProfile(
                number_of_teams=30,
                sources=(
                    SeasonAggregateSource(competition=competition_ids.ARGENTINA_APERTURA, games_per_team=16),
                    SeasonAggregateSource(competition=competition_ids.ARGENTINA_CLAUSURA, games_per_team=16),
                ),
                scoring=FOOTBALL_SCORING,
                standings=standings_policies.ARGENTINA_ANNUAL,
                # The 2024 season was a single table of 28 clubs; only its regular season counts for the average.
                earlier_formats=(
                    SeasonFormat(
                        season_year=2024,
                        number_of_teams=28,
                        sources=(SeasonAggregateSource(competition=competition_ids.ARGENTINA_LIGA_PROFESIONAL, games_per_team=27),),
                    ),
                ),
            ),
            # The runner-up takes the berth when the champion already holds another one.
            early_resolution_tournaments=(competition_ids.COPA_ARGENTINA,),
            tournament_berths=(
                create_tournament_berth(
                    competition_ids.CONMEBOL_LIBERTADORES,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    multi_league=True,
                ),
                create_tournament_berth(
                    competition_ids.CONMEBOL_SUDAMERICANA,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    multi_league=True,
                ),
                create_tournament_berth(
                    competition_ids.ARGENTINA_APERTURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    reallocate_to_table=True,
                ),
                create_tournament_berth(
                    competition_ids.ARGENTINA_CLAUSURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    reallocate_to_table=True,
                ),
                create_tournament_berth(
                    competition_ids.COPA_ARGENTINA,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    finalists=(Finalist.WINNER, Finalist.RUNNER_UP),
                    replacement_rounds=(
                        (CompetitionRound.SEMIFINAL, 2), (CompetitionRound.QUARTERFINAL, 4), (CompetitionRound.ROUND_OF_16, 8),
                        (CompetitionRound.ROUND_OF_32, 16), (CompetitionRound.ROUND_OF_64, 32),
                    ),
                ),
            ),
        ),
    ),
}


def _single_table_profile(previous: CompetitionRules) -> CompetitionRules:
    """From 2027 each half starts at zero. The annual table combines both regular halves."""
    sources = previous.qualification_sources
    edition = EditionStandingsFormat(ARGENTINA_REFERENCE_SEASON, "regular_season", 30, 15)
    if sources is not None:
        annual = sources.shared_table
        previous_formats = tuple(
            SeasonFormat(year, _ARGENTINA_ZONE_FORMAT.number_of_teams, annual.sources)
            for year in _ARGENTINA_ZONE_YEARS
        )
        sources = replace(sources, shared_table=replace(
            annual, earlier_formats=(*annual.earlier_formats, *previous_formats),
            sources=tuple(replace(source, games_per_team=edition.games_per_team) for source in annual.sources),
        ))
    return replace(
        previous,
        edition_standings_formats=(*previous.edition_standings_formats, edition),
        grouping_method=GroupingMethod.LEAGUE_WIDE,
        group_structure=None,
        objectives=tuple(
            replace(rule, rank_selection=RankSelection(rank_start=1, rank_end=16, reference_rank=16,
                                                       group_size=edition.number_of_teams))
            if rule.objective_type == ObjectiveType.PHASE_QUALIFICATION else rule
            for rule in previous.objectives
        ),
        standings=replace(previous.standings, name="ARGENTINA_REGULAR"),
        qualification_sources=sources,
        note="One table per tournament, top 16 to the round of 16. The annual table spans 30 rounds.",
    )


def _liguilla_format(playoffs, league, standings) -> KnockoutFormat:
    """Liga MX: a level semifinal goes to the better regular-season club; the final has extra time and penalties."""
    return KnockoutFormat(
        playoffs,
        (CompetitionRound.SEMIFINAL, CompetitionRound.FINAL),
        seeding_table=SeasonAggregateProfile(
            number_of_teams=18,
            sources=(SeasonAggregateSource(competition=league, games_per_team=17),),
            scoring=FOOTBALL_SCORING,
            standings=standings,
        ),
    )


def _ahl_profile(year: int, *, atlantic: int, north: int) -> CompetitionRules:
    divisions = (("Atlantic", atlantic), ("North", north), ("Central", 7), ("Pacific", 10))
    return CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(year, "regular_season", 32, 72),
        ),
        competitive_values=_postseason_values(competition_ids.AHL_PLAYOFFS),
        objectives=tuple(
            create_phase_qualification_rule(
                start=1,
                end=7 if division == "Pacific" else size - 2,
                path=AccessPath.DIRECT,
                note="Calder Cup Playoffs.",
                scope=RankingScope.DIVISION,
                ranking_group=division,
                group_size=size,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_competition_identity=competition_ids.AHL_PLAYOFFS,
            )
            for division, size in divisions
        ),
        standings=standings_policies.AHL,
        scoring=NHL_SCORING,
        grouping_method=GroupingMethod.DIVISION,
        group_structure=GroupStructure((("Eastern", atlantic + north), ("Western", 17)), division_sizes=divisions),
        note="No relegation or table-based international qualification. Division-specific quotas; no NHL wildcard substitution. Internal round byes are outside this objective.",
    )


def _portugal_profile(*, direct: int, qualifier: bool) -> CompetitionRules:
    """Portuguese access list before any annual European Performance Spot."""
    first_europa = direct + int(qualifier) + 1
    qualifying = (create_competition_qualification_rule(
        start=direct + 1,
        end=direct + 1,
        path=AccessPath.DIRECT,
        destination_phase=DestinationPhase.QUALIFICATION_ROUND,
        destination_round=CompetitionRound.THIRD_QUALIFYING_ROUND,
        destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE_QUALIFICATION,
    ),) if qualifier else ()
    return CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 18, 34),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=direct,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            *qualifying,
            create_competition_qualification_rule(
                start=first_europa,
                end=first_europa,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                start=first_europa + 1,
                end=first_europa + 1,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=16, end=16,
                safe_rank=15,
                relegation_path=AccessPath.PLAYOFF,
            ),
            create_division_retention_rule(
                start=17, end=18,
                safe_rank=15,
            ),
        ),
        standings=standings_policies.LIGA_PORTUGAL,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.TACA_DE_PORTUGAL,
                    before_table_slot=first_europa,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://www.ligaportugal.pt/opiniao/1033/o-sexto-lugar-no-ranking-uefa",
                        "https://documents.uefa.com/r/Regulations-of-the-UEFA-Europa-League-2026/27/Article-3-Entries-for-the-competition-Online",
                    ),
                ),
            ),
        ),
    )


HISTORICAL_PROFILES = {
    (identity, year): profile
    for identity, profile in _ARGENTINA_ZONES.items()
    for year in _ARGENTINA_ZONE_YEARS
}
HISTORICAL_PROFILES[competition_ids.LIGA_PORTUGAL, 2025] = _portugal_profile(direct=1, qualifier=True)
# https://theahl.com/news/ahl-90th-season-opens
HISTORICAL_PROFILES[competition_ids.AHL, 2025] = _ahl_profile(2025, atlantic=8, north=7)


# Declare only format changes. Each revision replaces the previous set of phases.
COMPETITION_PROFILES: Mapping[CompetitionIdentity, CompetitionRules] = MappingProxyType({
    # laliga (1-4 Champions League, 5 Europa League, 6 Conference League; 18-20 Descenso directo, seguro 17)
    competition_ids.LALIGA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 20, 38),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=6,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=18, end=20,
                safe_rank=17,
            ),
        ),
        standings=standings_policies.LALIGA,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.COPA_DEL_REY,
                    before_table_slot=5,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://rfef.es/sites/default/files/2026-06/1._CNL_Primera_y_Segunda_Division.pdf#page=5",
                        "https://rfef.es/sites/default/files/2026-07/5._Torneos_Federacion.pdf#page=12",
                        "https://rankinguefa.pl/wp-content/uploads/2026/09/20260909_Circular_2026_54_en_enclosure_2_2027-28-access-list.pdf",
                        "https://documents.uefa.com/r/Regulations-of-the-UEFA-Europa-League-2026/27/Article-3-Entries-for-the-competition-Online",
                    ),
                ),
            ),
        ),
    ),

    # premier league (1-4 Champions League, 5 Europa League; Conference otorgada a campeón de EFL Cup; 18-20 Descenso directo)
    competition_ids.PREMIER_LEAGUE: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 20, 38),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
            ),
            create_division_retention_rule(
                start=18, end=20,
                safe_rank=17,
            ),
        ),
        standings=standings_policies.PREMIER_LEAGUE,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.FA_CUP,
                    before_table_slot=5,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                ),
                create_cup_berth(
                    competition_ids.EFL_CUP,
                    before_table_slot=None,
                    destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
                    destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                    destination_round=CompetitionRound.QUALIFYING_PLAYOFF,
                    sources=(
                        "https://www.premierleague.com/en/news/373663/european-qualification-for-uefa-competitions-explained",
                    ),
                ),
            ),
        ),
    ),

    # serie a (1-4 Champions League, 5 Europa League, 6 Conference League; 18-20 Descenso directo, seguro 17)
    competition_ids.SERIE_A: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 20, 38),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=6,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=18, end=20,
                safe_rank=17,
            ),
        ),
        standings=standings_policies.SERIE_A,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.COPPA_ITALIA,
                    before_table_slot=5,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://documents.uefa.com/r/Regulations-of-the-UEFA-Europa-League-2026/27/Article-3-Entries-for-the-competition-Online",
                    ),
                ),
            ),
        ),
        note="Exceptional tied-position deciders are not a fixed playoff zone.",
    ),

    # bundesliga (1-4 Champions League, 5 Europa League, 6 Conference League; 16 Playoff, 17-18 Descenso directo)
    competition_ids.BUNDESLIGA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 18, 34),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=6,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=16, end=16,
                safe_rank=15,
                relegation_path=AccessPath.PLAYOFF,
            ),
            create_division_retention_rule(
                start=17, end=18,
                safe_rank=15,
            ),
        ),
        standings=standings_policies.BUNDESLIGA,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.DFB_POKAL,
                    before_table_slot=5,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://www.bundesliga.com/en/bundesliga/news/germany-nine-teams-qualify-for-europe-2026-27-bayern-munich-freiburg-36936",
                        "https://documents.uefa.com/r/Regulations-of-the-UEFA-Europa-League-2026/27/Article-3-Entries-for-the-competition-Online",
                    ),
                ),
            ),
        ),
    ),

    # ligue_1 (1-3 Champions directa, 4-5 Europa League, 6 Conference League; 16 Playoff, 17-18 Descenso directo)
    competition_ids.LIGUE_1: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 18, 34),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=3,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=4,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=6,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=16, end=16,
                safe_rank=15,
                relegation_path=AccessPath.PLAYOFF,
            ),
            create_division_retention_rule(
                start=17, end=18,
                safe_rank=15,
            ),
        ),
        standings=standings_policies.LIGUE_1,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.COUPE_DE_FRANCE,
                    before_table_slot=5,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://media.fff.fr/uploads/documents/comex-20260217-annexe-5.-nombre-de-clubs-qualifies-par-ligue-au-terme-du-6e-tour-de-la-cdf-credit-agricole-26-27.pdf",
                        "https://documents.uefa.com/r/Regulations-of-the-UEFA-Europa-League-2026/27/Article-3-Entries-for-the-competition-Online",
                    ),
                ),
            ),
        ),
    ),

    # From 2027/28 the sixth association receives two direct places and one qualifier.
    competition_ids.LIGA_PORTUGAL: _portugal_profile(direct=2, qualifier=True),

    # Eredivisie 2026/27. The domestic playoff decides one Conference League berth.
    competition_ids.EREDIVISIE: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 18, 34),
        ),
        competitive_values=UEFA_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=1,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
            ),
            create_competition_qualification_rule(
                start=2,
                end=2,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.THIRD_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                start=3,
                end=3,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                start=4,
                end=7,
                path=AccessPath.PLAYOFF,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                note="Positions 4-7 enter the domestic playoff for a UEFA Conference League qualifying place.",
                destination_competition_identity=competition_ids.UEFA_CONFERENCE_LEAGUE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=16, end=16,
                safe_rank=15,
                relegation_path=AccessPath.PLAYOFF,
            ),
            create_division_retention_rule(
                start=17, end=18,
                safe_rank=15,
            ),
        ),
        standings=standings_policies.EREDIVISIE,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.KNVB_BEKER,
                    before_table_slot=3,
                    destination_competition_identity=competition_ids.UEFA_EUROPA_LEAGUE,
                    destination_phase=DestinationPhase.LEAGUE_PHASE,
                    sources=(
                        "https://www.knvb.nl/downloads/bestand/30196/reglement-play-off-europees-ticket-seizoen-2026-27",
                    ),
                ),
            ),
        ),
        note=(
            "KNVB articles 1–2. A cup champion outside the top seven takes the cup berth "
            "and the domestic playoff stays at 4–7."
        ),
    ),

    # Saudi Pro League: AFC qualification and domestic relegation.
    competition_ids.SAUDI_PRO_LEAGUE: CompetitionRules(
        # 306 matches over 34 rounds: https://www.arabnews.com/sport/saudi-pro-league-releases-2025-26-season-fixtures-2611677
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 18, 34),
        ),
        competitive_values=AFC_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=3,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.LEAGUE_PHASE,
                destination_competition_identity=competition_ids.AFC_CHAMPIONS_LEAGUE_ELITE,
            ),
            create_competition_qualification_rule(
                start=4,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_competition_identity=competition_ids.AFC_CHAMPIONS_LEAGUE_ELITE_QUALIFICATION,
            ),
            create_division_retention_rule(
                start=16, end=18,
                safe_rank=15,
            ),
        ),
        standings=standings_policies.SAUDI_PRO_LEAGUE,
        qualification_sources=QualificationSources(
            tournament_berths=(
                create_cup_berth(
                    competition_ids.SAUDI_KINGS_CUP,
                    before_table_slot=None,
                    destination_competition_identity=competition_ids.AFC_CHAMPIONS_LEAGUE_TWO,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    sources=(
                        "https://www.saff.com.sa/news.php?id=4184",
                        "https://assets.the-afc.com/downloads/tournament-regulations/AFC-Club-Comps-2027-28-Slot-Allocation.pdf",
                    ),
                ),
            ),
        ),
    ),

    # brasileirao (base: 1-4 Libertadores grupos, 5 previa, 6-11 Sudamericana; 17-20 descenso)
    competition_ids.BRASILEIRAO: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 20, 38),
        ),
        competitive_values=CONMEBOL_VALUES,
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_competition_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.GROUP_STAGE,
                destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
            ),
            create_competition_qualification_rule(
                start=5,
                end=5,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES_QUALIFICATION,
            ),
            create_competition_qualification_rule(
                start=6,
                end=11,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.GROUP_STAGE,
                destination_competition_identity=competition_ids.CONMEBOL_SUDAMERICANA,
            ),
            create_division_retention_rule(start=17, end=20, safe_rank=16),
        ),
        standings=standings_policies.BRASILEIRAO,
        qualification_sources=QualificationSources(
            early_resolution_tournaments=(competition_ids.COPA_DO_BRASIL,),
            # The 2026 edition introduced the single-match final.
            knockout_formats=(
                KnockoutFormat(competition_ids.COPA_DO_BRASIL, (CompetitionRound.SEMIFINAL, CompetitionRound.FINAL)),
                KnockoutFormat(competition_ids.COPA_DO_BRASIL, (CompetitionRound.SEMIFINAL,), effective_from=2026),
            ),
            tournament_berths=(
                create_tournament_berth(
                    competition_ids.CONMEBOL_LIBERTADORES,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    multi_league=True,
                ),
                create_tournament_berth(
                    competition_ids.CONMEBOL_SUDAMERICANA,
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    multi_league=True,
                ),
                create_cup_berth(
                    competition_ids.COPA_DO_BRASIL,
                    before_table_slot=5,
                    finalists=(Finalist.WINNER, Finalist.RUNNER_UP),
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES,
                    destination_phase=DestinationPhase.GROUP_STAGE,
                    sources=(
                        "https://stcbfsiteprdimgbrs.blob.core.windows.net/img-site/cdn/REC_Brasileiro_Serie_A_2026_c984f8cf05.pdf#page=6",
                    ),
                ),
                create_cup_berth(
                    competition_ids.COPA_DO_BRASIL,
                    before_table_slot=6,
                    finalists=(Finalist.RUNNER_UP,),
                    destination_competition_identity=competition_ids.CONMEBOL_LIBERTADORES_QUALIFICATION,
                    destination_phase=DestinationPhase.QUALIFICATION_ROUND,
                    destination_round=CompetitionRound.SECOND_QUALIFYING_ROUND,
                    sources=(
                        "https://stcbfsiteprdimgbrs.blob.core.windows.net/img-site/cdn/REC_Brasileiro_Serie_A_2026_c984f8cf05.pdf#page=6",
                    ),
                ),
            ),
        ),
    ),

    # Liga MX Apertura: top eight to Liguilla; Clausura owns the shared season sources.
    competition_ids.LIGA_MX_APERTURA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 18, 17),
        ),
        competitive_values=_postseason_values(competition_ids.LIGA_MX_APERTURA_PLAYOFFS),
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=8,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.LIGA_MX_APERTURA_PLAYOFFS,
            ),
        ),
        standings=standings_policies.LIGA_MX_APERTURA,
        note="Top eight enter Liguilla. Clausura declares the shared season qualification sources.",
    ),

    # Liga MX Clausura closes the same aggregate as Apertura.
    # Its season year is the opening one: Clausura 2026 belongs to 2025.
    competition_ids.LIGA_MX_CLAUSURA: CompetitionRules(
        played_after_opening_year=True,
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 18, 17),
        ),
        competitive_values=(*CONCACAF_VALUES, *_postseason_values(competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS)),
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=8,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS,
            ),
            create_competition_qualification_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.BEST_REMAINING,
                places=2,
                destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_32,
                note="Two highest eligible non-finalists in the Apertura and Clausura aggregate. The round before the round of 16 has 22 entrants and five byes.",
            ),
            create_competition_qualification_rule(
                aggregation_scope=AggregationScope.SEASON_AGGREGATE,
                selection_method=SelectionMethod.CHAMPION,
                places=1,
                destination_competition_identity=competition_ids.LIGA_MX_CAMPEON_DE_CAMPEONES,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.FINAL,
                note="Each tournament champion qualifies. A double champion plays the Supercopa under FMF Appendix VIII.",
            ),
        ),
        standings=standings_policies.LIGA_MX_CLAUSURA,
        qualification_sources=QualificationSources(
            # Both editions use their opening year in the database.
            destination_season_offset=2,
            shared_table=SeasonAggregateProfile(
                number_of_teams=18,
                sources=(
                    SeasonAggregateSource(competition=competition_ids.LIGA_MX_APERTURA, games_per_team=17),
                    SeasonAggregateSource(competition=competition_ids.LIGA_MX_CLAUSURA, games_per_team=17),
                ),
                scoring=FOOTBALL_SCORING,
                standings=standings_policies.LIGA_MX_ANNUAL,
            ),
            # Concacaf regulations 5.1.5: champion and runner-up of each tournament qualify.
            early_resolution_tournaments=(
                competition_ids.LIGA_MX_APERTURA_PLAYOFFS, competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS,
            ),
            knockout_formats=(
                _liguilla_format(competition_ids.LIGA_MX_APERTURA_PLAYOFFS, competition_ids.LIGA_MX_APERTURA,
                                 standings_policies.LIGA_MX_APERTURA),
                _liguilla_format(competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS, competition_ids.LIGA_MX_CLAUSURA,
                                 standings_policies.LIGA_MX_CLAUSURA),
            ),
            tournament_berths=(
                create_tournament_berth(
                    competition_ids.LIGA_MX_APERTURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    reallocate_to_table=True,
                    sources=(
                        "https://www.concacaf.com/media/mouphckx/26-ccc-regs-spa.pdf",
                        "https://es.concacaf.com/competitions/champions-cup/news/copa-de-campeones-concacaf-2027-clubes-clasificados",
                    ),
                ),
                create_tournament_berth(
                    competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    reallocate_to_table=True,
                    sources=(
                        "https://www.concacaf.com/media/mouphckx/26-ccc-regs-spa.pdf",
                        "https://es.concacaf.com/competitions/champions-cup/news/copa-de-campeones-concacaf-2027-clubes-clasificados",
                    ),
                ),
                create_tournament_berth(
                    competition_ids.LIGA_MX_APERTURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    destination_round=CompetitionRound.ROUND_OF_32,
                    finalists=(Finalist.RUNNER_UP,),
                    reallocate_to_table=True,
                    sources=(
                        "https://www.concacaf.com/media/mouphckx/26-ccc-regs-spa.pdf",
                        "https://es.concacaf.com/competitions/champions-cup/news/copa-de-campeones-concacaf-2027-clubes-clasificados",
                    ),
                ),
                create_tournament_berth(
                    competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS,
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    destination_round=CompetitionRound.ROUND_OF_32,
                    finalists=(Finalist.RUNNER_UP,),
                    reallocate_to_table=True,
                    sources=(
                        "https://www.concacaf.com/media/mouphckx/26-ccc-regs-spa.pdf",
                        "https://es.concacaf.com/competitions/champions-cup/news/copa-de-campeones-concacaf-2027-clubes-clasificados",
                    ),
                ),
            ),
        ),
        note="All 18 clubs enter Leagues Cup 2027. Concacaf 2028 uses the last published Liga MX allocation as the projection basis.",
    ),

    **{identity: _single_table_profile(profile) for identity, profile in _ARGENTINA_ZONES.items()},

    # nba (Conferencia: 1-6 Playoffs, 7-10 Play-In; sin descenso)
    competition_ids.NBA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 30, 82),
        ),
        competitive_values=(
            *_postseason_values(competition_ids.NBA_PLAYOFFS, competition_ids.NBA_PLAY_IN),
            CompetitiveValue(
                destination=QualificationDestination(
                    destination_competition_identity=competition_ids.NBA_PLAY_IN,
                    destination_phase=DestinationPhase.PLAY_IN,
                    play_in_entry=PlayInEntry.TWO_WINS_REQUIRED,
                ),
                value=0.3000,
            ),
        ),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=6,
                path=AccessPath.DIRECT,
                scope=RankingScope.CONFERENCE,
                group_size=15,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_competition_identity=competition_ids.NBA_PLAYOFFS,
            ),
            create_phase_qualification_rule(
                start=7,
                end=8,
                path=AccessPath.DIRECT,
                scope=RankingScope.CONFERENCE,
                group_size=15,
                destination_phase=DestinationPhase.PLAY_IN,
                destination_competition_identity=competition_ids.NBA_PLAY_IN,
                play_in_entry=PlayInEntry.TWO_CHANCES,
            ),
            create_phase_qualification_rule(
                start=9,
                end=10,
                path=AccessPath.DIRECT,
                scope=RankingScope.CONFERENCE,
                group_size=15,
                destination_phase=DestinationPhase.PLAY_IN,
                destination_competition_identity=competition_ids.NBA_PLAY_IN,
                play_in_entry=PlayInEntry.TWO_WINS_REQUIRED,
            ),
        ),
        standings=standings_policies.NBA,
        scoring=WINS_SCORING,
        group_structure=GroupStructure((("Eastern", 15), ("Western", 15)), division_sizes=5),
        grouping_method=GroupingMethod.CONFERENCE,
        discipline=DisciplineRules(personal_foul_limit=6),
    ),

    # euroleague (1-6 Playoffs, 7-10 Play-In; sin descenso)
    competition_ids.EUROLEAGUE: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 20, 38),
        ),
        competitive_values=_postseason_values(competition_ids.EUROLEAGUE_PLAYOFFS, competition_ids.EUROLEAGUE_PLAY_IN),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_competition_identity=competition_ids.EUROLEAGUE_PLAYOFFS,
            ),
            create_phase_qualification_rule(
                start=7,
                end=10,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAY_IN,
                destination_competition_identity=competition_ids.EUROLEAGUE_PLAY_IN,
            ),
        ),
        standings=standings_policies.EUROLEAGUE,
        scoring=WINS_SCORING,
    ),

    # mlb (Por liga: 3 campeones de división, 3 Wild Cards)
    competition_ids.MLB: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 30, 162),
        ),
        protect_wild_card_fallback=True,
        competitive_values=_postseason_values(competition_ids.MLB_POSTSEASON, bye_round=CompetitionRound.QUARTERFINAL),
        # Confirmed by 18:11 EDT: https://www.cbsnews.com/baltimore/news/orioles-yankees-regular-season-finale-canceled-rain/
        regular_season_cancellations=((2026, "2026-09-27T22:11:00+00:00", 1),),
        group_structure=GroupStructure((("AL", 15), ("NL", 15)), division_sizes=5),
        objectives=create_division_seeded_playoff_rules(
            scope=RankingScope.LEAGUE, division_winners=3, wild_cards=3, bye_seeds=2,
            bye_round=CompetitionRound.QUARTERFINAL, first_round=CompetitionRound.WILD_CARD_ROUND,
            destination_competition_identity=competition_ids.MLB_POSTSEASON,
        ),
        standings=standings_policies.MLB,
        scoring=WINS_SCORING,
        grouping_method=GroupingMethod.LEAGUE,
    ),

    # nfl (Por conferencia: 4 campeones de división, 3 Wild Cards)
    competition_ids.NFL: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 32, 17),
        ),
        competitive_values=_postseason_values(competition_ids.NFL_PLAYOFFS, bye_round=CompetitionRound.QUARTERFINAL),
        group_structure=GroupStructure((("AFC", 16), ("NFC", 16)), division_sizes=4),
        division_seeded_table=True,  # NFL.com conference RANK: division leaders 1-4, then the rest.
        objectives=create_division_seeded_playoff_rules(
            scope=RankingScope.CONFERENCE, division_winners=4, wild_cards=3, bye_seeds=1,
            bye_round=CompetitionRound.QUARTERFINAL, first_round=CompetitionRound.WILD_CARD_ROUND,
            destination_competition_identity=competition_ids.NFL_PLAYOFFS,
        ),
        standings=standings_policies.NFL,
        scoring=NFL_SCORING,
        grouping_method=GroupingMethod.CONFERENCE,
    ),

    # shl (1-6 Cuartos, 7-10 Ronda previa; 13-14 Playoff de permanencia)
    competition_ids.SHL: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 14, 52),
        ),
        competitive_values=_postseason_values(competition_ids.SHL_PLAYOFFS, bye_round=CompetitionRound.QUARTERFINAL),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=6,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.SHL_PLAYOFFS,
            ),
            create_phase_qualification_rule(
                start=7,
                end=10,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.SHL_PLAYOFFS,
            ),
            create_division_retention_rule(
                start=13, end=14,
                safe_rank=12,
                relegation_path=AccessPath.PLAYOFF,
            ),
        ),
        standings=standings_policies.SHL,
        scoring=HOCKEY_SCORING,
    ),

    # Liiga (1–12 playoffs; 15–17 descienden, 14 conserva la categoría)
    competition_ids.LIIGA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 17, 64),
        ),
        competitive_values=_postseason_values(competition_ids.LIIGA_PLAYOFFS, bye_round=CompetitionRound.QUARTERFINAL),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=4,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.LIIGA_PLAYOFFS,
            ),
            create_phase_qualification_rule(
                start=5,
                end=12,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.LIIGA_PLAYOFFS,
            ),
            create_division_retention_rule(
                start=15, end=17,
                safe_rank=14,
            ),
        ),
        standings=standings_policies.LIIGA,
        scoring=HOCKEY_SCORING,
        note="2026/27 transition: regular-season top 14 retain the upper tier; 15–17 move to the lower tier without playouts (Liiga decision, 13 March 2026).",
    ),

    # nhl (División: 1-3 Playoffs directos; Conferencia: 2 Wild Cards)
    competition_ids.NHL: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2025, "regular_season", 32, 82),
            # 84 games from 2026/27 (2025 CBA)
            EditionStandingsFormat(2026, "regular_season", 32, 84),
        ),
        protect_wild_card_fallback=True,
        competitive_values=_postseason_values(competition_ids.NHL_PLAYOFFS),
        group_structure=GroupStructure((("Eastern", 16), ("Western", 16)), division_sizes=8),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=3,
                path=AccessPath.DIRECT,
                scope=RankingScope.DIVISION,
                group_size=8,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_competition_identity=competition_ids.NHL_PLAYOFFS,
            ),
            create_phase_qualification_rule(
                path=AccessPath.DIRECT,
                note="Wild Card places selected from the best remaining eligible teams.",
                scope=RankingScope.CONFERENCE,
                selection_method=SelectionMethod.BEST_REMAINING,
                places=2,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_competition_identity=competition_ids.NHL_PLAYOFFS,
            ),
        ),
        standings=standings_policies.NHL,
        scoring=NHL_SCORING,
        grouping_method=GroupingMethod.CONFERENCE,
    ),

    # mls (Conferencia: 1-7 Round One Best-of-3, 8-9 Wild Card match; sin descenso)
    competition_ids.MLS: CompetitionRules(
        group_structure=GroupStructure((("Eastern", 15), ("Western", 15))),
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 30, 34),
        ),
        competitive_values=(*CONCACAF_VALUES, *_postseason_values(competition_ids.MLS_PLAYOFFS, competition_ids.MLS_PLAYOFFS)),
        scoring=FOOTBALL_SCORING,
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=7,
                scope=RankingScope.CONFERENCE,
                group_size=15,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.MLS_PLAYOFFS,
                note='MLS Round One: best-of-three series.',
            ),
            create_phase_qualification_rule(
                start=8,
                end=9,
                path=AccessPath.DIRECT,
                scope=RankingScope.CONFERENCE,
                group_size=15,
                note="MLS Wild Card match: single-game entry to Round One.",
                destination_phase=DestinationPhase.PLAY_IN,
                destination_competition_identity=competition_ids.MLS_PLAYOFFS,
            ),
            create_competition_qualification_rule(
                start=1,
                end=1,
                scope=RankingScope.CONFERENCE,
                places=2,
                destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_32,
                note="Supporters' Shield winner and the other regular-season conference winner. A berth already held by the MLS Cup champion passes to the next eligible Shield club.",
            ),
            create_competition_qualification_rule(
                selection_method=SelectionMethod.BEST_REMAINING,
                places=2,
                destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_32,
                note="Two best remaining clubs in the overall Supporters' Shield standings after the MLS Cup champion and conference winners. The round before the round of 16 has 22 entrants and five byes.",
            ),
        ),
        standings=standings_policies.MLS,
        grouping_method=GroupingMethod.CONFERENCE,
        qualification_sources=QualificationSources(
            # Concacaf regulations 5.1.6: the runner-up takes the berth when the champion already holds another one.
            early_resolution_tournaments=(competition_ids.US_OPEN_CUP,),
            tournament_berths=(
                create_tournament_berth(
                    competition_ids.MLS_PLAYOFFS, # MLS Cup champion
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    destination_round=CompetitionRound.ROUND_OF_16,
                    sources=(
                        "https://www.mlssoccer.com/competitions/concacaf-champions-cup/news/concacaf-champions-cup-2027-tracker-qualified-teams",
                        "https://www.mlssoccer.com/news/audi-2026-mls-cup-playoffs-field-set-and-wild-card-match-schedule-announced",
                    ),
                ),
                create_cup_berth(
                    competition_ids.US_OPEN_CUP,
                    before_table_slot=None,
                    finalists=(Finalist.WINNER, Finalist.RUNNER_UP),
                    destination_competition_identity=competition_ids.CONCACAF_CHAMPIONS_CUP,
                    destination_phase=DestinationPhase.PLAYOFFS,
                    destination_round=CompetitionRound.ROUND_OF_32,
                    sources=(
                        "https://www.concacaf.com/media/jgvd55qf/2026-concacaf-champions-cup-regulations-english.pdf",
                        "https://www.concacaf.com/competitions/champions-cup/news/2027-concacaf-champions-cup-qualified-clubs",
                    ),
                ),
            ),
        ),
        note="2026 format: no relegation. Cancelled games may require official PPG ruling. Update current profile before 2027 Sprint (14 games, top eight per conference); 2028 Leagues Cup is decided by Sprint, not this table.",
    ),

    # https://theahl.com/news/ahl-begins-its-91st-season-tonight
    competition_ids.AHL: _ahl_profile(2026, atlantic=7, north=8),

    # wnba (2026: 15 equipos, 44 partidos; ocho mejores globales a playoffs)
    competition_ids.WNBA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 15, 44),
        ),
        competitive_values=_postseason_values(competition_ids.WNBA_PLAYOFFS),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=8,
                path=AccessPath.DIRECT,
                scope=RankingScope.GLOBAL,
                group_size=15,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.WNBA_PLAYOFFS,
            ),
        ),
        standings=standings_policies.WNBA,
        scoring=WINS_SCORING,
    ),

    # cba chinese basketball association (19-20 Playoff de permanencia)
    competition_ids.CBA: CompetitionRules(
        edition_standings_formats=(
            EditionStandingsFormat(2026, "regular_season", 20, 46),
        ),
        competitive_values=_postseason_values(competition_ids.CBA_PLAYOFFS, bye_round=CompetitionRound.QUARTERFINAL),
        objectives=(
            create_phase_qualification_rule(
                start=1,
                end=4,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.QUARTERFINAL,
                destination_competition_identity=competition_ids.CBA_PLAYOFFS,
                note="Top four advance directly to the quarterfinals.",
            ),
            create_phase_qualification_rule(
                start=5,
                end=12,
                path=AccessPath.DIRECT,
                destination_phase=DestinationPhase.PLAYOFFS,
                destination_round=CompetitionRound.ROUND_OF_16,
                destination_competition_identity=competition_ids.CBA_PLAYOFFS,
                note="Round of 16: best-of-three series; the top four clubs have byes to the quarterfinals.",
            ),
            create_division_retention_rule(
                start=19, end=20,
                safe_rank=18,
                relegation_path=AccessPath.PLAYOFF,
                note="Bottom two meet the top two eligible NBL clubs in the promotion and relegation playoff.",
            ),
        ),
        standings=standings_policies.CBA,
        scoring=CBA_SCORING,
    ),

})


def european_access_at(
    identity: CompetitionIdentity,
    profile: CompetitionRules,
    season_year: int | None,
    completion: float | None,
    cutoff: datetime,
) -> CompetitionRules:
    """Apply dated access adjustments independently of the annual EPS forecast."""
    # Aston Villa qualified domestically, promoting Sporting's existing berth.
    # RTP/Lusa published confirmation on 24 May 2026 at 18:23 Lisbon time.
    # https://www.rtp.pt/noticias/sporting/vitoria-de-aston-villa-garante-acesso-direto-de-sporting-a-liga-dos-campeoes_d1743224
    if (
        identity == competition_ids.LIGA_PORTUGAL
        and season_year == 2025
        and cutoff >= datetime(2026, 5, 24, 17, 23, tzinfo=timezone.utc)
    ):
        return _portugal_profile(direct=2, qualifier=False)
    return apply_european_performance_spot(identity, profile, season_year, completion)


def _validate_eps_federations() -> None:
    """Reject a misconfigured federation at import, not in the middle of a pipeline run."""
    for season_year, federations in UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS.items():
        if isinstance(season_year, bool) or not isinstance(season_year, int):
            raise ValueError(f"UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS keys must be season years, got {season_year!r}")
        for identity in federations:
            rules = COMPETITION_PROFILES.get(identity)
            if rules is None:
                raise ValueError(f"UEFA_EPS_CHAMPIONS_LEAGUE_FEDERATIONS[{season_year}] has no profile for {identity}")
            _with_european_performance_spot(rules)


_validate_eps_federations()


# (source, unique tournament) whose single-year editions belong to the season opened the year before.
TOURNAMENTS_PLAYED_AFTER_OPENING_YEAR = frozenset(
    (identity.source, identity.source_unique_tournament_id)
    for identity, rules in COMPETITION_PROFILES.items() if rules.played_after_opening_year
)


def get_competition_profile(
    identity: CompetitionIdentity | None, season_year: int | None = None,
) -> CompetitionRules | None:
    """Resolve the sporting rules of the requested edition, defaulting to the reference profile."""
    return HISTORICAL_PROFILES.get((identity, season_year), COMPETITION_PROFILES.get(identity))
