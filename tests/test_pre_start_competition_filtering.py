from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

from infrastructure.persistence.repositories import event_repository
from modules.competition.tracked_competitions import (
    tracked_competition_ids,
    is_tracked_competition,
)
from modules.jobs.pre_start_check_job import key_moment_evaluation
from modules.jobs.pre_start_check_job import oddsportal_worker
from modules.jobs.pre_start_check_job import season_eligibility
from modules.competition.competitive_rules import EditionStandingsFormat, StandingsFormatResolution
from modules.standings.season_progress import SeasonProgress
from modules.jobs.pre_start_check_job import (
    run_pre_start_check_job as pre_start_job,
)
from tests.pillars.test_structural_target_selection import _event_context


EXPECTED_TRACKED_COMPETITION_IDS = {
    50, 76, 88, 129, 167, 168, 171, 172, 174, 176,
    261, 310, 317, 318, 328, 429, 2192, 2476, 5153,
}


import pytest


@pytest.fixture(autouse=True)
def local_tracked_ids(monkeypatch):
    from infrastructure.persistence.repositories.competition_repository import CompetitionRepository
    monkeypatch.setattr(CompetitionRepository, "get_local_ids_for_identities",
                        lambda session, identities: tuple(sorted(EXPECTED_TRACKED_COMPETITION_IDS)))



def test_tracked_competitions_are_canonical_and_season_independent():
    assert set(tracked_competition_ids()) == EXPECTED_TRACKED_COMPETITION_IDS
    assert is_tracked_competition(176)
    assert is_tracked_competition("176")
    assert not is_tracked_competition(146)  # NBA playoffs
    assert not is_tracked_competition(None)


def test_event_repository_pushes_competition_filter_into_query(monkeypatch):
    class RecordingQuery:
        def __init__(self):
            self.criteria = []

        def options(self, *_args):
            return self

        def filter(self, *criteria):
            self.criteria.extend(criteria)
            return self

        def all(self):
            return []

    query = RecordingQuery()
    session = SimpleNamespace(query=lambda *_args: query)

    @contextmanager
    def fake_session():
        yield session

    monkeypatch.setattr(
        event_repository.db_manager,
        "get_session",
        fake_session,
    )

    event_repository.EventRepository.get_events_starting_soon(
        competition_ids=[176, 168],
    )

    assert any(
        getattr(getattr(criterion, "left", None), "key", None)
        == "competition_id"
        for criterion in query.criteria
    )


def test_oddsportal_candidate_does_not_depend_on_season_id(monkeypatch):
    monkeypatch.setattr(
        oddsportal_worker.Config,
        "ODDSPORTAL_SCRAPING_ENABLED",
        True,
    )
    events = [
        {
            "id": 1,
            "competition_id": 176,
            "season_id": 999999,
        },
        {
            "id": 2,
            "competition_id": 146,
            "season_id": 80229,
        },
    ]

    candidates = oddsportal_worker.build_oddsportal_scrape_candidates(
        events,
        {1: oddsportal_worker.Config.ODDSPORTAL_OPENING_CAPTURE_MINUTES,
         2: oddsportal_worker.Config.ODDSPORTAL_OPENING_CAPTURE_MINUTES},
    )

    assert [candidate["event_id"] for candidate in candidates] == [1]


def test_pipeline_gate_filters_before_alerts_and_pillars(monkeypatch):
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "FILTER_PIPELINES_BY_TRACKED_COMPETITIONS",
        True,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "ENABLE_LEGACY_ALERT_PIPELINE",
        True,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "ENABLE_PILLAR_PIPELINE",
        True,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "PRE_START_ODDS_MOMENTS",
        [30],
    )
    monkeypatch.setattr(key_moment_evaluation.Config, "PILLAR_PIPELINE_EXECUTION_MOMENTS", [30])
    event_plan = SimpleNamespace(
        candidates=[
            {
                "event_id": 1,
                "minutes_until_start": 30,
                "event_data": {"competition_id": 176},
            },
            {
                "event_id": 2,
                "minutes_until_start": 30,
                "event_data": {"competition_id": 146},
            },
        ],
        by_event_id={},
    )
    calls = []
    catalog_lookups = []
    monkeypatch.setattr(key_moment_evaluation, "tracked_competition_ids",
                        lambda: catalog_lookups.append(True) or EXPECTED_TRACKED_COMPETITION_IDS)
    monkeypatch.setattr(
        key_moment_evaluation,
        "_load_trajectory_payloads",
        lambda event_ids: (
            calls.append(("trajectory", set(event_ids))) or {}
        ),
    )
    monkeypatch.setattr(
        key_moment_evaluation,
        "_build_evaluation_payloads",
        lambda _scheduler, candidates: [
            replace(_event_context(), event_id=candidate["event_id"], minutes_until_start=30)
            for candidate in candidates
        ],
    )
    monkeypatch.setattr(
        key_moment_evaluation,
        "evaluate_and_dispatch_alerts_batch",
        lambda payloads, *_args, **_kwargs: calls.append(
            ("alerts", [payload.event_id for payload in payloads])
        ),
    )
    monkeypatch.setattr(
        key_moment_evaluation,
        "evaluate_and_calculate_pillars_batch",
        lambda events_for_pillars, *_args, **_kwargs: calls.append(
            (
                "pillars",
                [payload.event_id for payload in events_for_pillars],
            )
        ),
    )

    key_moment_evaluation.evaluate_pre_start_key_moments(
        SimpleNamespace(event_repo=SimpleNamespace()),
        event_plan,
        SimpleNamespace(event_states={}, event_ids=set()),
    )

    assert calls == [
        ("alerts", [1]),
        ("trajectory", {1}),
        ("pillars", [1]),
    ]
    assert catalog_lookups == [True]


def test_legacy_alert_pipeline_does_not_load_pillar_trajectory(monkeypatch):
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "FILTER_PIPELINES_BY_TRACKED_COMPETITIONS",
        True,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "ENABLE_LEGACY_ALERT_PIPELINE",
        True,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "ENABLE_PILLAR_PIPELINE",
        False,
    )
    monkeypatch.setattr(
        key_moment_evaluation.Config,
        "PRE_START_ODDS_MOMENTS",
        [30],
    )

    event_plan = SimpleNamespace(
        candidates=[
            {
                "event_id": 1,
                "minutes_until_start": 30,
                "event_data": {"competition_id": 176},
            }
        ],
        by_event_id={},
    )
    calls = []
    monkeypatch.setattr(
        key_moment_evaluation,
        "_load_trajectory_payloads",
        lambda *_args: calls.append("trajectory") or {},
    )
    monkeypatch.setattr(
        key_moment_evaluation,
        "_build_evaluation_payloads",
        lambda _scheduler, candidates: [
            replace(_event_context(), event_id=candidate["event_id"]) for candidate in candidates
        ],
    )
    monkeypatch.setattr(
        key_moment_evaluation,
        "evaluate_and_dispatch_alerts_batch",
        lambda *_args, **_kwargs: calls.append("alerts"),
    )

    key_moment_evaluation.evaluate_pre_start_key_moments(
        SimpleNamespace(event_repo=SimpleNamespace()),
        event_plan,
        SimpleNamespace(event_states={}, event_ids=set()),
    )

    assert calls == ["alerts"]


@pytest.mark.parametrize("enabled, expected_ids", [(True, [2, 3]), (False, [1, 2, 3])])
def test_season_gate_shares_one_decision_with_alerts_and_pillars(monkeypatch, enabled, expected_ids):
    config = key_moment_evaluation.Config
    monkeypatch.setattr(config, "ENABLE_PRE_START_SEASON_COMPLETION_GATE", enabled)
    monkeypatch.setattr(config, "PRE_START_ODDS_MOMENTS", [5])
    monkeypatch.setattr(config, "PILLAR_PIPELINE_EXECUTION_MOMENTS", [5])
    monkeypatch.setattr(config, "FILTER_PIPELINES_BY_TRACKED_COMPETITIONS", False)
    as_of = datetime(2025, 3, 30, 18, 5, tzinfo=timezone.utc)
    monkeypatch.setattr(key_moment_evaluation, "utc_now", lambda: as_of)
    contexts = []
    profiles = {}
    for event_id in (1, 2, 3, 4):
        context = _event_context()
        context.event_id = event_id
        context.season_year = 2025
        context.starts_at = as_of.replace(minute=10)
        context.minutes_until_start = 5
        competition_id = 2 if event_id == 4 else event_id
        context.competition.competition_id = competition_id
        if competition_id not in profiles:
            profiles[competition_id] = SimpleNamespace()
        context.competition.competitive_rules = profiles[competition_id]
        contexts.append(context)

    monkeypatch.setattr(key_moment_evaluation, "build_event_context", lambda event_obj, **_: contexts[event_obj.id - 1])
    calls = []

    confirmed = StandingsFormatResolution(2025, "regular_season", "CONFIRMED",
                                          edition=EditionStandingsFormat(2025, "regular_season", 30, 162))
    unknown = StandingsFormatResolution(2025, "regular_season", "UNKNOWN", reason="EDITION_PHASE_FORMAT_UNCONFIGURED")

    def read(*, profile, competition_id, season_year, cutoff):
        assert profile is profiles[competition_id]
        assert season_year == 2025 and cutoff == as_of
        calls.append(competition_id)
        return {1: SeasonProgress(0.099, None, confirmed), 2: SeasonProgress(0.10, None, confirmed),
                3: SeasonProgress(None, unknown.reason, unknown)}[competition_id]

    monkeypatch.setattr(season_eligibility, "read_season_progress", read)
    outputs = {}
    monkeypatch.setattr(key_moment_evaluation, "evaluate_and_dispatch_alerts_batch",
                        lambda events, *_args, **_kwargs: outputs.update(alerts=[ctx.event_id for ctx in events]))
    monkeypatch.setattr(key_moment_evaluation, "_load_trajectory_payloads", lambda _ids: {})
    monkeypatch.setattr(key_moment_evaluation, "evaluate_and_calculate_pillars_batch",
                        lambda events_for_pillars, **_: outputs.update(pillars=[ctx.event_id for ctx in events_for_pillars]))

    plan = SimpleNamespace(candidates=[{"event_id": ctx.event_id, "minutes_until_start": 5} for ctx in contexts])
    event_repo = SimpleNamespace(get_event_by_id=lambda event_id: SimpleNamespace(
        id=event_id, sport="Baseball", round="regular_season",
    ))
    runtime = SimpleNamespace(event_repo=event_repo, recently_rescheduled=set())
    key_moment_evaluation.evaluate_pre_start_key_moments(
        runtime, plan, SimpleNamespace(event_states={}, event_ids=set()),
        enable_alert_pipeline=True, enable_pillar_pipeline=True,
    )

    assert calls == ([1, 2, 3] if enabled else [])
    assert outputs == {"alerts": [*expected_ids, 4], "pillars": [*expected_ids, 4]}
