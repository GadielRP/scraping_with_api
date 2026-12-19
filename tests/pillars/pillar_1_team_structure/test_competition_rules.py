import json
from dataclasses import FrozenInstanceError, asdict, replace
from types import SimpleNamespace

import pytest

from modules.competition.competition_profiles import COMPETITION_PROFILES
from tests.competition_fixtures import profile as get_competition_profile, IDENTITIES, reference_year, with_identity
from modules.competition import competition_ids
from modules.competition.competitive_rules import (
    EditionStandingsFormat, ObjectiveRule, QualificationDestination, RankSelection,
)
from modules.competition.rule_terms import (
    AggregationScope, DestinationPhase, GroupingMethod, ObjectiveType,
    AccessPath, RankingScope, RuleStatus, SelectionMethod, StandingsMetric,
)
from modules.competition.tracked_competitions import TRACKED_COMPETITION_IDENTITIES
from modules.pillars.pillar_1_team_structure import qualification_preparation
from modules.pillars.pillar_1_team_structure.competition_context_resolver import (
    resolve_p1_competition_context,
)
from modules.sofascore.event_normalizer import normalize_event_payload
from tests.pillars.pillar_1_team_structure.test_module_5_late_season import (
    _calculate_m5, _event, participant,
)


IDS = {
    "laliga": 167, "premier_league": 168, "serie_a": 88, "bundesliga": 171,
    "ligue_1": 172, "liga_portugal": 261, "eredivisie": 317, "saudi_pro_league": 50,
    "brasileirao": 318, "liga_mx_apertura": 328, "liga_mx_clausura": 2192,
    "liga_profesional_de_argentina_apertura": 2476,
    "liga_profesional_de_argentina_clausura": 310,
    "nba": 176, "euroleague": 429, "mlb": 129, "nfl": 5153,
    "shl": 180, "liiga": 525, "nhl": 5196,
}
PROFILES = {code: COMPETITION_PROFILES[IDENTITIES.get(cid, cid)] for code, cid in IDS.items()}


def _configured_event(code, season=None, *, year=None):
    # An event of the profile's reference edition; the season label is never parsed.
    year = year or reference_year(PROFILES[code])
    event = replace(_event(), season_name=season or str(year), season_year=year)
    event.competition = replace(
        with_identity(event.competition, IDS[code]), competitive_rules=None,
    )
    event.competition = resolve_p1_competition_context(event.to_identity(), event.competition)
    return event


def _table(size, played, home_rank, away_rank):
    names = {home_rank: "Valencia", away_rank: "Real Sociedad"}
    return SimpleNamespace(current_standings={
        names.get(rank, f"Team {rank}"): {
            "rank": rank, "points": 100 - 2 * rank, "games_played": played,
            "participant_identity": participant(rank),
        }
        for rank in range(1, size + 1)
    })


def test_sporting_profiles_and_operational_allowlist_remain_independent():
    assert TRACKED_COMPETITION_IDENTITIES <= COMPETITION_PROFILES.keys()
    before = TRACKED_COMPETITION_IDENTITIES
    assert get_competition_profile(525) is COMPETITION_PROFILES[IDENTITIES[525]]
    assert TRACKED_COMPETITION_IDENTITIES == before
    for config in PROFILES.values():
        rules = config
        assert isinstance(rules.grouping_method, GroupingMethod)
        assert isinstance(rules.standings.primary_metric, StandingsMetric)


@pytest.mark.parametrize("field,value", [
    ("objective_type", "STAGE_QUALIFICATON"),
    ("destination_phase", "UNKNOWN_PHASE"),
    ("qualification_path", "UNKNOWN_PATH"),
    ("ranking_scope", "CONFRENCE"),
    ("aggregation_scope", "YEARLY"),
    ("status", "CONFIRMED"),
    ("selection_method", "UNKNOWN_SELECTION"),
])
def test_objective_rejects_unknown_terms(field, value):
    rule = get_competition_profile(176).objectives[0]
    with pytest.raises(ValueError):
        if field in {"destination_phase", "qualification_path"}:
            destination = replace(rule.qualification_destination, **{field: value})
            replace(rule, qualification_destination=destination)
        elif field in {"ranking_scope", "aggregation_scope", "selection_method"}:
            selection = replace(rule.rank_selection, **{field: value})
            replace(rule, rank_selection=selection)
        else:
            replace(rule, **{field: value})


def test_rank_selection_and_destination_validate_their_own_fields():
    with pytest.raises(ValueError, match="specified together"):
        RankSelection(rank_start=2)
    with pytest.raises(ValueError, match="invalid objective rank range"):
        RankSelection(rank_start=4, rank_end=2)
    with pytest.raises(ValueError, match="destination_round requires destination_phase"):
        QualificationDestination(destination_round="round_of_16")
    with pytest.raises(ValueError, match="competition_name must be a non-empty string"):
        replace(competition_ids.LALIGA, competition_name=" ")


def test_canonical_terms_remain_immutable_and_serialize_as_plain_strings():
    # Deserialized JSON is validated back into canonical enum members.
    rule = ObjectiveRule(**json.loads(json.dumps(asdict(get_competition_profile(176).objectives[0]))))
    assert rule.objective_type is ObjectiveType.PHASE_QUALIFICATION
    assert rule.qualification_destination.destination_phase is DestinationPhase.PLAYOFFS
    assert rule.qualification_destination.destination_competition_identity == competition_ids.NBA_PLAYOFFS
    assert rule.qualification_destination.qualification_path is AccessPath.DIRECT
    assert rule.rank_selection.ranking_scope is RankingScope.CONFERENCE
    assert rule.rank_selection.aggregation_scope is AggregationScope.TOURNAMENT
    assert rule.status is RuleStatus.CONFIGURED
    assert rule.rank_selection.selection_method is SelectionMethod.RANK_RANGE
    assert json.loads(json.dumps(asdict(rule)))["qualification_destination"]["destination_phase"] == "PLAYOFFS"
    with pytest.raises(FrozenInstanceError):
        rule.status = RuleStatus.PENDING


def test_unknown_route_is_allowed_only_while_the_objective_is_pending():
    pending = replace(
        next(rule for rule in get_competition_profile(174).objectives
             if rule.objective_type == "PHASE_QUALIFICATION"), status=RuleStatus.PENDING,
        qualification_destination=QualificationDestination(
            destination_competition_identity=competition_ids.CBA_PLAYOFFS,
            destination_phase=DestinationPhase.PLAYOFFS,
        ),
    )
    assert pending.status is RuleStatus.PENDING
    assert pending.qualification_destination.qualification_path is None
    with pytest.raises(ValueError, match="only pending"):
        replace(pending, status=RuleStatus.CONFIGURED)


def test_destination_name_is_stored_and_serialized_independently_of_note():
    rule = get_competition_profile(competition_ids.LALIGA).objectives[0]
    assert rule.qualification_destination.destination_competition_identity == competition_ids.UEFA_CHAMPIONS_LEAGUE
    assert rule.qualification_destination.destination_competition_identity.competition_name == "UEFA Champions League"
    changed_note = replace(rule, note="Human explanation only.")
    assert changed_note.qualification_destination.destination_competition_identity.competition_name == rule.qualification_destination.destination_competition_identity.competition_name
    assert asdict(rule)["qualification_destination"]["destination_competition_identity"]["competition_name"] == "UEFA Champions League"
    renamed = replace(rule, qualification_destination=replace(
        rule.qualification_destination, destination_competition_identity=replace(
            competition_ids.UEFA_CHAMPIONS_LEAGUE, competition_name="Champions League",
        )
    ))
    restored = ObjectiveRule(**json.loads(json.dumps(asdict(renamed))))
    assert restored.qualification_destination.destination_competition_identity.competition_name == "Champions League"
    assert restored.qualification_destination.destination_competition_identity == rule.qualification_destination.destination_competition_identity


def test_catalogue_uses_registered_names_and_marks_missing_general_records_pending():
    assert COMPETITION_PROFILES.keys() <= competition_ids.COMPETITION_NAMES.keys()
    for profile in COMPETITION_PROFILES.values():
        for rule in profile.objectives or ():
            if rule.objective_type == ObjectiveType.COMPETITION_QUALIFICATION:
                assert rule.qualification_destination.destination_phase is not None or rule.status is RuleStatus.PENDING
                assert rule.qualification_destination.destination_competition_identity is not None or rule.status is RuleStatus.PENDING
                if rule.qualification_destination.destination_competition_identity is not None:
                    assert rule.qualification_destination.destination_competition_identity.competition_name == competition_ids.COMPETITION_NAMES[rule.qualification_destination.destination_competition_identity]
            elif rule.objective_type == ObjectiveType.PHASE_QUALIFICATION:
                assert rule.qualification_destination.destination_phase in DestinationPhase
                if rule.qualification_destination.destination_competition_identity is not None:
                    assert rule.qualification_destination.destination_competition_identity.competition_name == competition_ids.COMPETITION_NAMES[rule.qualification_destination.destination_competition_identity]
            else:
                assert rule.qualification_destination is None


def test_tournament_berths_are_unique_per_profile_and_carry_registered_names():
    berths = [
        (profile, rule)
        for profile in COMPETITION_PROFILES.values() if profile.qualification_sources
        for rule in profile.qualification_sources.tournament_berths
    ]
    assert berths
    for profile, rule in berths:
        assert rule.competition.competition_name == competition_ids.COMPETITION_NAMES[rule.competition]
        routes = [(r.competition, r.destination.destination_competition_identity, finalist)
                  for r in profile.qualification_sources.tournament_berths for finalist in r.finalists]
        assert len(routes) == len(set(routes))


@pytest.mark.parametrize("cid,index,changes", [
    (167, 0, {"destination_phase": None}),
    (167, 0, {"destination_competition_identity": None}),
    (167, 0, {"relegation_path": AccessPath.DIRECT}),
    (167, 0, {"rank_start": None, "rank_end": None}),
    (176, 0, {"destination_phase": None}),
    (167, 3, {"destination_competition_identity": competition_ids.UEFA_CHAMPIONS_LEAGUE}),
    (167, 3, {"qualification_path": AccessPath.DIRECT}),
])
def test_objective_fields_must_describe_a_coherent_destination(cid, index, changes):
    with pytest.raises(ValueError):
        rule = get_competition_profile(cid).objectives[index]
        destination_changes = {key: value for key, value in changes.items()
                               if key in {"destination_phase", "destination_competition_identity", "qualification_path"}}
        selection_changes = {key: value for key, value in changes.items()
                             if key in {"rank_start", "rank_end"}}
        direct_changes = {key: value for key, value in changes.items()
                          if key not in destination_changes and key not in selection_changes}
        if destination_changes:
            destination = (
                replace(rule.qualification_destination, **destination_changes)
                if rule.qualification_destination is not None
                else QualificationDestination(**destination_changes)
            )
            rule = replace(rule, qualification_destination=destination)
        if selection_changes:
            rule = replace(rule, rank_selection=replace(rule.rank_selection, **selection_changes))
        replace(rule, **direct_changes)


def test_m5_diagnostic_names_the_destination_at_stake():
    result = _calculate_m5(_table(20, 35, 2, 5), _configured_event("laliga"))
    home = result.raw["home"]
    assert home["outcome"] == "UEFA Champions League · LEAGUE_PHASE"
    assert home["boundary_side"] == "DEFEND"
    assert home["rival"] == "Real Sociedad"


@pytest.mark.parametrize("label", ["Serie A 26/27", "2026/2027", "2025/26", None, "unknown"])
def test_canonical_id_resolves_current_profile_independently_of_season_label(label):
    event = _configured_event("serie_a")
    identity = replace(event.to_identity(), event_id=447123, season_name=label)
    original = replace(event.competition, competitive_rules=None)
    resolved = resolve_p1_competition_context(identity, original)
    assert resolved.competitive_rules is COMPETITION_PROFILES[IDENTITIES[88]]
    assert (resolved.current_season_format.number_of_teams, resolved.current_season_format.games_per_team) == (20, 38)
    assert original.competitive_rules is None


def test_standings_format_uses_the_latest_revision_in_force_at_the_requested_season():
    rules = replace(PROFILES["laliga"], edition_standings_formats=(
        EditionStandingsFormat(2025, "regular_season", 20, 38),
        EditionStandingsFormat(2026, "regular_season", 18, 34),
    ))
    current = rules.resolve_standings_format(2026, "regular_season")
    assert (current.status, current.number_of_teams, current.games_per_team) == ("CONFIRMED", 18, 34)
    assert rules.resolve_standings_format(2025, "regular_season").number_of_teams == 20
    assert rules.resolve_standings_format(2029, "regular_season") == replace(current, season_year=2029)
    assert rules.resolve_standings_format(None, "regular_season").status == "UNKNOWN"
    unknown = rules.resolve_standings_format(2024, "regular_season")
    assert (unknown.status, unknown.reason, unknown.number_of_teams) == ("UNKNOWN", "EDITION_PHASE_FORMAT_UNCONFIGURED", None)
    too_many = rules.resolve_standings_format(2029, "regular_season", observed_teams=19)
    assert (too_many.status, too_many.reason) == ("INCOMPATIBLE", "OBSERVED_TEAMS_EXCEED_EDITION_SIZE")


def test_future_regular_formats_cover_the_catalogue_without_reviving_removed_phases():
    for identity, profile in COMPETITION_PROFILES.items():
        future = get_competition_profile(identity, 2028).resolve_standings_format(2028, "regular_season")
        latest = profile.resolve_standings_format(reference_year(profile), "regular_season")
        assert future.status == "CONFIRMED" and future.games_per_team, identity
        assert future == replace(latest, season_year=2028), identity
    nhl = COMPETITION_PROFILES[competition_ids.NHL]
    assert [nhl.resolve_standings_format(y, "regular_season").games_per_team for y in (2025, 2026, 2028)] == [82, 84, 84]


def test_liga_mx_halves_share_the_opening_year_format():
    # Clausura 2026 and Clausura 2027 are stored as 2025 and 2026.
    for identity in (competition_ids.LIGA_MX_APERTURA, competition_ids.LIGA_MX_CLAUSURA):
        for year in (2025, 2026):
            resolved = get_competition_profile(identity, year).resolve_standings_format(year, "regular_season")
            assert (resolved.status, resolved.number_of_teams, resolved.games_per_team) == ("CONFIRMED", 18, 17)


@pytest.mark.parametrize("identity, provider_year, expected", [
    (competition_ids.LIGA_MX_CLAUSURA, "26/27", 2026),
    (competition_ids.LIGA_MX_CLAUSURA, "2027", 2026),
    (competition_ids.LIGA_MX_CLAUSURA_PLAYOFFS, "2027", 2026),
    (competition_ids.LIGA_MX_APERTURA, "26/27", 2026),
    (competition_ids.LIGA_MX_APERTURA, "2026", 2026),
    (competition_ids.ARGENTINA_CLAUSURA, "2025", 2025),
])
def test_ingested_season_year_is_the_opening_one(identity, provider_year, expected):
    payload = normalize_event_payload({
        "id": 1,
        "tournament": {
            "id": identity.source_tournament_id, "uniqueTournament": {"id": identity.source_unique_tournament_id},
        },
        "season": {"id": 2, "name": "Season", "year": provider_year},
    })
    assert payload["event"]["season_year"] == expected


def test_context_derives_one_name_and_one_provider_identity():
    context = _configured_event("laliga").competition
    assert context.provider_identity == competition_ids.LALIGA
    assert context.name == context.display_name
    assert replace(context, display_name="").name == context.canonical_name
    family = replace(context, source_tournament_id=None).provider_identity
    assert family.source_tournament_id is None and family.source_unique_tournament_id == 8
    assert replace(context, source_unique_tournament_id=None).provider_identity is None


def test_profile_is_the_only_competition_format_source():
    event = _configured_event("nhl", "2025/26")
    assert (event.competition.current_season_format.number_of_teams,
            event.competition.current_season_format.games_per_team) == (32, 84)
    # The 2025 edition is read from its own declaration, never from another season's.
    previous = replace(event, season_year=2025)
    previous.competition = resolve_p1_competition_context(previous.to_identity(), previous.competition)
    assert previous.competition.current_season_format.games_per_team == 82
    assert not hasattr(event.competition, "number_of_teams")
    assert asdict(event.competition)["competitive_rules"]["scoring"]["regulation_win"] == 2
    assert not hasattr(event.competition, "current_standings")


def test_input_capture_serializes_competition_rules_without_mutating_the_snapshot():
    from modules.pillars.mining.serialization import to_json_value

    event = _configured_event("nhl")
    captured = to_json_value({
        "event_identity": event.to_identity(),
        "competition_context": event.competition,
        "streak_analysis": {"current_standings": {"Home": {"rank": 1}}},
    })
    event.competition = replace(event.competition, competitive_rules=None)
    assert captured["competition_context"]["current_season_format"]["games_per_team"] == 84
    # The profile's catalogue of seasons stays in the profile; only the event's own season is captured.
    assert "edition_standings_formats" not in captured["competition_context"]["competitive_rules"]
    assert {"category_name", "updated_at", "source_tournament_name"}.isdisjoint(captured["competition_context"])
    assert "current_standings" not in captured["competition_context"]


def test_provider_identity_distinguishes_variants_even_with_different_local_keys():
    aperture = _configured_event("liga_profesional_de_argentina_apertura")
    context = replace(aperture.competition, competition_id=900001)
    resolved = resolve_p1_competition_context(aperture.to_identity(), context)
    assert resolved.competitive_rules is COMPETITION_PROFILES[IDENTITIES[2476]]
    context = replace(context, source_tournament_id=156467)
    assert resolve_p1_competition_context(aperture.to_identity(), context).competitive_rules is COMPETITION_PROFILES[IDENTITIES[310]]


@pytest.mark.parametrize("competition_id", [None, 999999])
def test_local_id_is_not_required_to_bind_a_known_provider_identity(competition_id):
    event = _configured_event("serie_a")
    context = replace(event.competition, competition_id=competition_id)
    resolved = resolve_p1_competition_context(event.to_identity(), context)
    assert resolved.competitive_rules is PROFILES["serie_a"]


def test_missing_provider_identity_does_not_fall_back_to_local_id():
    event = _configured_event("laliga")
    context = replace(event.competition, source_tournament_id=None)
    resolved = resolve_p1_competition_context(event.to_identity(), context)
    assert resolved.competitive_rules is None


@pytest.mark.parametrize("debug_mode", [False, True])
def test_pipeline_resolves_once_before_history_even_when_metadata_is_complete(monkeypatch, debug_mode):
    from modules.jobs.pre_start_check_job import pillar_pipeline as pipeline

    event = _configured_event("nhl")
    event.competition = replace(event.competition, competitive_rules=None)
    processor = object.__new__(pipeline.EventPillarProcessor)
    processor.debug_mode = debug_mode
    calls = []
    streak = SimpleNamespace(current_standings={})

    def resolve(identity, competition):
        calls.append(identity.event_id)
        return resolve_p1_competition_context(identity, competition)

    def history(context, **kwargs):
        assert kwargs["debug_mode"] is debug_mode
        assert calls == [event.event_id]
        assert context.competition.competitive_rules is PROFILES["nhl"]
        context.streak_analysis = streak
        return streak

    monkeypatch.setattr(pipeline, "resolve_p1_competition_context", resolve)
    monkeypatch.setattr(pipeline, "resolve_matchup_streak_analysis", history)
    assert processor._prepare_p1(event) is None
    assert event.streak_analysis is streak
    assert calls == [event.event_id]


@pytest.mark.parametrize("code,size,played,home,away,cutoff,worse", [
    ("laliga", 20, 35, 18, 19, 66, "DIRECT_RELEGATION"),
    # 16th is as close to safety as to direct relegation; staying up is worth more than keeping the play-off.
    ("bundesliga", 18, 30, 16, 17, 70, "RELEGATION_PLAYOFF"),
    ("shl", 14, 45, 13, 14, 76, "RELEGATION_PLAYOFF"),
])
def test_retention_boundary_follows_each_relegation_zone(code, size, played, home, away, cutoff, worse):
    result = _calculate_m5(_table(size, played, home, away), _configured_event(code))
    assert result.raw["m5_status"] == "ACTIVE"
    retention = max((b for b in result.raw["home"]["boundaries"] if b["objective_type"] == "DIVISION_RETENTION"),
                    key=lambda b: b["final_cost"])
    assert (retention["boundary_side"], retention["better_outcome"], retention["worse_outcome"]) == (
        "CHASE", "DIVISION_RETAINED", worse)
    assert retention["points_cutoff"] == cutoff


@pytest.mark.parametrize("code, unsupported", [
    # The Apertura is the first half of the season: it has no annual boundary.
    ("liga_profesional_de_argentina_apertura", []),
    # The Clausura closes the annual table: without it, its ladders are left out with the reason.
    ("liga_profesional_de_argentina_clausura", [
        "external:season_aggregate:MISSING_ANNUAL_TABLE",
        "retention:LOWEST_POINTS_AVERAGE:MULTISEASON_RECORD:MISSING_ANNUAL_TABLE",
        "retention:LOWEST_POINTS:SEASON_AGGREGATE:MISSING_ANNUAL_TABLE",
    ]),
])
def test_argentina_evaluates_group_playoffs_and_only_the_clausura_has_annual_boundaries(
    code, unsupported, monkeypatch,
):
    # No annual table yet: the Clausura still declares its annual boundaries.
    monkeypatch.setattr(qualification_preparation, "calculate_season_aggregate_standings",
                        lambda *args, **kwargs: SimpleNamespace(standings=()))
    monkeypatch.setattr(qualification_preparation, "_aggregate_inputs",
                        lambda *args: (SimpleNamespace(participants=()), None, False, None))
    analysis = _table(15, 14, 5, 12)
    for row in analysis.current_standings.values():
        row["group"] = "A"
    result = _calculate_m5(analysis, _configured_event(code, year=2026))
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["home"]["objective_type"] == "PHASE_QUALIFICATION"
    assert result.raw["home"]["boundary_side"] == "DEFEND"
    assert result.raw["away"]["boundary_side"] == "CHASE"
    assert result.raw["away"]["unsupported_boundaries"] == unsupported


def test_midtable_team_defends_its_safety():
    # In LaLiga, 19th chases safety and 15th, outside every zone, defends it against 18th.
    result = _calculate_m5(_table(20, 35, 19, 15), _configured_event("laliga"))
    assert result.raw["home"]["objective_type"] == "DIVISION_RETENTION"
    assert result.raw["home"]["boundary_side"] == "CHASE"
    assert result.raw["away"]["objective_type"] == "DIVISION_RETENTION"
    assert result.raw["away"]["boundary_side"] == "DEFEND"
    assert result.raw["away"]["rival"] == "Team 18"
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["m5_pressure_side"] == "HOME"
    assert 0 < result.raw["away"]["final_cost"] < result.raw["home"]["final_cost"]


def test_phase_qualification_and_absent_relegation_use_one_win_unit():
    event = _configured_event("euroleague")
    result = _calculate_m5(_table(20, 35, 10, 19), event)
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["max_points_remaining"] == {"home": 3, "away": 3}
    assert result.raw["home"]["objective_type"] == "PHASE_QUALIFICATION"
    assert result.raw["home"]["value_source"]["better"].startswith("category:PLAY")
    # 19th still chases the play-in, but eighteen wins behind with three games left.
    assert result.raw["away"]["objective_type"] == "PHASE_QUALIFICATION"
    assert result.raw["away"]["boundary_side"] == "CHASE"
    assert result.raw["away"]["final_cost"] == 0


def test_mexico_qualifies_top_eight_without_play_in():
    result = _calculate_m5(_table(18, 15, 7, 8), _configured_event("liga_mx_apertura"))
    assert result.raw["m5_status"] == "ACTIVE"
    for side in ("home", "away"):
        assert result.raw[side]["objective_type"] == "PHASE_QUALIFICATION"
        assert result.raw[side]["outcome"].endswith("quarterfinal")
    # Seventh holds a playoff place; eighth holds the last one too and defends it against ninth.
    assert result.raw["home"]["boundary_side"] == result.raw["away"]["boundary_side"] == "DEFEND"
    assert result.raw["home"]["rival"] == result.raw["away"]["rival"] == "Team 9"


def test_argentina_uses_each_groups_boundary_and_never_group_relegation():
    analysis = _table(15, 14, 7, 8)
    for row in analysis.current_standings.values():
        row["group"] = "A"
    away = analysis.current_standings.pop("Real Sociedad")
    analysis.current_standings["A8"] = dict(away)
    for rank in range(1, 16):
        name = "Real Sociedad" if rank == 8 else f"B{rank}"
        analysis.current_standings[name] = {
            "rank": rank, "points": 70 - 2 * rank, "games_played": 14, "group": "B",
            "participant_identity": participant(100 + rank),
        }
    result = _calculate_m5(analysis, _configured_event("liga_profesional_de_argentina_apertura", year=2026))
    assert result.raw["m5_status"] == "ACTIVE"
    # Each club defends its playoff place against the first club outside its own group's top eight.
    assert result.raw["home"]["points_cutoff"] == 82
    assert result.raw["away"]["points_cutoff"] == 52
    for row in analysis.current_standings.values():
        row.pop("group")
    result = _calculate_m5(analysis, _configured_event("liga_profesional_de_argentina_apertura", year=2026))
    assert result.raw["m5_status"] == "INSUFFICIENT_DATA"
    # Without groups no playoff place is allocated, so there is no allocation at all.
    assert result.raw["m5_status_reason"] == "MISSING_BERTH_ALLOCATION"


def _with_teams(event, home, away):
    return replace(event, home=replace(event.home, name=home), away=replace(event.away, name=away))


def _conference_table(conferences, played, value):
    """Rows ranked inside each conference, from best to worst, with provider identities."""
    rows, number = {}, 0
    for conference, teams in conferences.items():
        for rank, team in enumerate(teams, 1):
            number += 1
            rows[team] = {
                "rank": rank, "games_played": played, "group": conference,
                "participant_identity": participant(number), **value(rank),
            }
    return SimpleNamespace(current_standings=rows)


def test_percentage_tables_measure_the_gap_in_wins():
    east = [f"East {i}" for i in range(15)]
    west = [f"West {i}" for i in range(15)]
    analysis = _conference_table(
        {"Eastern": east, "Western": west}, 75,
        lambda rank: {"wins": 60 - 2 * rank, "losses": 15 + 2 * rank, "points": 60 - 2 * rank,
                      "pct": (60 - 2 * rank) / 75},
    )
    event = _with_teams(_configured_event("nba"), east[5], west[11])
    result = _calculate_m5(analysis, event)
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["max_points_remaining"] == {"home": 7, "away": 7}
    home, away = result.raw["home"], result.raw["away"]
    # Sixth defends the last playoff place against seventh of its own conference.
    assert home["boundary_side"] == "DEFEND" and home["rival"] == east[6]
    assert home["urgency_factor"] == pytest.approx(5 / 7)
    # Twelfth chases the play-in, four wins behind tenth.
    assert away["boundary_side"] == "CHASE" and away["rival"] == west[9]
    assert away["urgency_factor"] == pytest.approx(3 / 7)
    # Each cut is priced with its own urgency and destination value.
    assert home["final_cost"] == pytest.approx((0.7225 - 0.4675) * 5 / 7)
    assert away["final_cost"] == pytest.approx(0.3000 * 3 / 7)
    assert result.bias == "HOME"


def test_wild_card_is_not_a_global_top_eight_cutoff():
    atlantic = [f"Atlantic {i}" for i in range(8)]
    metropolitan = [f"Metropolitan {i}" for i in range(8)]
    # The whole Atlantic is above the Metropolitan: three Metropolitan clubs still win their division.
    order = atlantic + metropolitan
    analysis = _conference_table({"Eastern": order}, 75, lambda rank: {"points": 100 - 2 * rank, "wins": 50 - rank})
    for name in order:
        analysis.current_standings[name]["division"] = "Atlantic" if name in atlantic else "Metropolitan"
    event = _with_teams(_configured_event("nhl"), atlantic[4], atlantic[5])
    result = _calculate_m5(analysis, event)
    assert result.raw["m5_status"] == "ACTIVE"
    assert result.raw["max_points_remaining"] == {"home": 18, "away": 18}
    home, away = result.raw["home"], result.raw["away"]
    # Fifth holds the last wild card: sixth is its closest threat, not a club ranked outside the top eight.
    assert home["boundary_side"] == "DEFEND" and home["rival"] == atlantic[5]
    # Sixth is inside the conference top eight but chases that wild card.
    assert away["boundary_side"] == "CHASE" and away["rival"] == atlantic[4]


def test_missing_rules_cannot_produce_ordinary_zero_pressure():
    event = _configured_event("laliga")
    event.competition = replace(event.competition, competitive_rules=None)
    result = _calculate_m5(_table(20, 35, 18, 19), event)
    assert result.raw["m5_status_reason"] == "MISSING_COMPETITION_RULES"


def test_m5_accepts_current_rules_when_event_has_another_season_label():
    event = _configured_event("laliga", "2025/26")
    result = _calculate_m5(_table(20, 35, 18, 19), event)
    assert result.raw["m5_status"] == "ACTIVE"


@pytest.mark.parametrize("size,expected", [(20, 20), (None, None)])
def test_m4_reads_only_the_edition_size_of_the_context(size, expected):
    from modules.pillars.pillar_1_team_structure.module_4.quality_adjusted_immediate_state_engine import _resolve_n_liga

    event = _configured_event("serie_a")
    context = replace(
        event.competition,
        current_season_format=replace(event.competition.current_season_format, number_of_teams=size),
    )
    assert _resolve_n_liga(context)[0] == expected


def test_m7_does_not_replace_missing_or_invalid_size_with_twenty():
    from modules.pillars.pillar_1_team_structure.module_7.opponent_expectation_engine import (
        _extract_opponent_rank, _calculate_opponent_strength,
    )
    assert _extract_opponent_rank({"opponent_ranking": 10}) == (None, None)
    assert _calculate_opponent_strength(10, 1) is None


def test_unknown_group_from_history_is_not_treated_as_a_real_group():
    analysis = _table(15, 14, 7, 8)
    for row in analysis.current_standings.values():
        row["group"] = "UNKNOWN"
    result = _calculate_m5(analysis, _configured_event("liga_profesional_de_argentina_apertura", year=2026))
    assert result.raw["m5_status_reason"] == "MISSING_BERTH_ALLOCATION"
