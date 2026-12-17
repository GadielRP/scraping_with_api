from datetime import datetime
from types import SimpleNamespace

import pytest

from app.runtime import ApplicationRuntime
from infrastructure.persistence.models import Event, Result
from infrastructure.persistence.repositories import EventRepository
from infrastructure.settings import Config
from infrastructure.settings import discovery as settings
from infrastructure.settings.job_execution import JobExecutionSettings
from modules.competition import competition_ids
from modules.jobs.results_collection_job import batch_processor
from modules.jobs.tracked_recovery import run_tracked_recovery as job
from modules.sofascore.event_normalizer import normalize_event_payload
from shared.execution_context import Priority, WorkDeferred
from shared.temporal import UTC
from tests.tracked_jobs_fixtures import FINISHED, Provider, raw_event, track, use_database


@pytest.fixture
def database(tmp_path, monkeypatch):
    db = use_database(tmp_path, monkeypatch)
    track(monkeypatch, competition_ids.LIGA_PORTUGAL)
    monkeypatch.setattr(job, "build_post_results_collector", lambda **_: None)
    yield db
    db.engine.dispose()


def run(monkeypatch, events):
    provider = Provider()
    provider.seasons(238, (97436, "26/27"))
    provider.page(238, 97436, "last", 0, events)
    for event in events:
        provider.detail(event)
    monkeypatch.setattr(batch_processor, "api_client", provider)
    return job.run_tracked_recovery_job(client=provider), provider


def scores(db):
    with db.get_session() as session:
        return {event.slug: (event.result.home_score, event.result.away_score) if event.result else None
                for event in session.query(Event)}


def test_missing_played_event_is_inserted_with_its_result_once(database, monkeypatch):
    events = [raw_event(16450921, -39, status=FINISHED, score=(1, 0))]
    summary, _ = run(monkeypatch, events)
    assert (summary["missing"], summary["inserted"], summary["results_updated"]) == (1, 1, 1)
    assert scores(database) == {"match-16450921": (1, 0)}

    summary, provider = run(monkeypatch, events)
    assert "inserted" not in summary and "results_updated" not in summary
    assert "/event/16450921" not in provider.calls
    with database.get_session() as session:
        assert session.query(Event).count() == session.query(Result).count() == 1


def test_stored_event_without_result_is_completed_and_stale_status_is_skipped(database, monkeypatch):
    EventRepository.upsert_event(normalize_event_payload(raw_event(1, -2)))
    summary, _ = run(monkeypatch, [
        raw_event(1, -2, status=FINISHED, score=(2, 2)),
        raw_event(2, -1),  # Played, but the provider still says "Not started".
    ])
    assert summary["skipped_not_started"] == 1 and "missing" not in summary
    assert scores(database) == {"match-1": (2, 2)}


@pytest.mark.parametrize("configured, expected", [
    ({}, ["midnight", "tracked_recovery"] * 2),
    (dict(interval_days=2), ["midnight", "midnight", "tracked_recovery"]),
    (dict(enabled=False), ["midnight"] * 2),
])
def test_recovery_follows_the_midnight_sync(monkeypatch, configured, expected):
    monkeypatch.setattr(settings, "TRACKED_RECOVERY", settings.TrackedRecoverySettings(**configured))
    monkeypatch.setattr(Config, "ODDSPAPI_HISTORY_RECOVERY_FROM_UTC", None)
    ran = []
    runtime = ApplicationRuntime.__new__(ApplicationRuntime)
    runtime.settings = JobExecutionSettings()
    # Run each admitted request at once; the real worker is serial.
    runtime.scheduler = SimpleNamespace(dispatch=lambda request: request.action())
    runtime.jobs = {"midnight": lambda target_date: ran.append("midnight"),
                    "tracked_recovery": lambda: ran.append("tracked_recovery")}
    for day in (17, 18):
        runtime.dispatch_scheduled("midnight", datetime(2026, 12, day, 10, tzinfo=UTC), Priority.MAINTENANCE)
    assert ran == expected


def test_recovery_waits_for_a_deferred_midnight(monkeypatch):
    monkeypatch.setattr(settings, "TRACKED_RECOVERY", settings.TrackedRecoverySettings())
    monkeypatch.setattr(Config, "ODDSPAPI_HISTORY_RECOVERY_FROM_UTC", None)
    requests = []

    def deferred(target_date):
        raise WorkDeferred("no memory")

    runtime = ApplicationRuntime.__new__(ApplicationRuntime)
    runtime.settings = JobExecutionSettings()
    runtime.scheduler = SimpleNamespace(dispatch=requests.append)
    runtime.jobs = {"midnight": deferred, "tracked_recovery": None}
    runtime.dispatch_scheduled("midnight", datetime(2026, 12, 17, 10, tzinfo=UTC), Priority.MAINTENANCE)
    with pytest.raises(WorkDeferred):
        requests[0].action()
    assert [request.key for request in requests] == ["midnight:2026-12-16"]
